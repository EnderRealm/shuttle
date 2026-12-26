package weftremote

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os/user"
	"regexp"
	"slices"
	"strings"
	"time"

	"shuttle/internal/ledger"
	"shuttle/internal/observer"
	"shuttle/internal/runner"
)

const (
	notebookCapability = "notebook"
	// notebookUnheld is why notebook is not served on a host holding none.
	notebookUnheld = "this host holds no observer's notebook: no observer registration sets held_notebook"
)

// An observer and an entry name are each ASCII letters, digits, - and _, at
// most 64 (§5.7), so they travel as path segments as they stand.
var (
	notebookEntries = regexp.MustCompile(`^/v2/observers/([A-Za-z0-9_-]{1,64})/([A-Za-z0-9_-]{1,64})/entries$`)
	notebookEntry   = regexp.MustCompile(`^/v2/observers/([A-Za-z0-9_-]{1,64})/([A-Za-z0-9_-]{1,64})/entries/([A-Za-z0-9_-]{1,64})$`)
	notebookCommand = regexp.MustCompile(`^/v2/observers/([A-Za-z0-9_-]{1,64})/([A-Za-z0-9_-]{1,64})/entries/([A-Za-z0-9_-]{1,64})/(revise|retire|observations|corrections)$`)
)

// notebookOutcomes is observer/v1's three outcomes, as a refusal names them.
var notebookOutcomes = []string{observer.OutcomeEffectObserved, observer.OutcomeEffectAbsent, observer.OutcomeInsufficient}

// holdsNotebook reports whether any observer registration names a notebook
// the host holds, which is what serves notebook.
func (s *Service) holdsNotebook() bool {
	for _, registration := range s.cfg.Observers {
		if registration.HeldNotebook {
			return true
		}
	}
	return false
}

// heldObservers is every notebook the host holds, by observer id, with the
// registration it is held under: the first by name where two name one
// observer. A registration whose definition cannot be read is left out; the
// watch of tk logs it (readNotebooks).
func (s *Service) heldObservers() map[string]heldObserver {
	out := map[string]heldObserver{}
	for _, name := range slices.Sorted(maps.Keys(s.cfg.Observers)) {
		if !s.cfg.Observers[name].HeldNotebook {
			continue
		}
		held, err := runner.HeldObserver(s.home, s.cfg, name)
		if err != nil {
			continue
		}
		id := observerID(held.Identity)
		if _, ok := out[id]; !ok {
			out[id] = heldObserver{name: name, held: held}
		}
	}
	return out
}

type heldObserver struct {
	name string
	held observer.Held
}

func observerID(identity observer.Identity) string {
	return identity.Domain + "/" + identity.Observer
}

// asOf is the state-stream seq a read reflects, taken before the notebook is
// read so the read shows at least what that seq announced.
func (s *Service) asOf() (int64, error) {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	return s.store.WeftAsOf()
}

// handleObservers is every observer whose notebook the host holds (§5.7).
func (s *Service) handleObservers(w http.ResponseWriter) {
	asOf, err := s.asOf()
	if err != nil {
		s.v2Internal(w, err)
		return
	}
	now := time.Now()
	held := s.heldObservers()
	listed := []map[string]any{}
	for _, id := range slices.Sorted(maps.Keys(held)) {
		o := held[id]
		m, err := o.held.Read(context.Background())
		if err != nil {
			s.v2Internal(w, fmt.Errorf("observer %s notebook: %w", id, err))
			return
		}
		row := map[string]any{
			"id": id, "domain": o.held.Identity.Domain, "observer": o.held.Identity.Observer,
			"questions": len(notebookList(m, o.held.Identity)), "next_run": nil,
		}
		if next := s.nextLook(o.name, now); !next.IsZero() {
			row["next_run"] = formatTime(next)
		}
		listed = append(listed, row)
	}
	s.read(w, asOf, map[string]any{"observers": listed})
}

// handleNotebookEntries is an observer's notebook: its revision and every
// entry, each with its latest observation (§5.7).
func (s *Service) handleNotebookEntries(w http.ResponseWriter, domain, name string) {
	asOf, err := s.asOf()
	if err != nil {
		s.v2Internal(w, err)
		return
	}
	o, ok := s.heldObservers()[domain+"/"+name]
	if !ok {
		s.v2Error(w, http.StatusNotFound, "observer_not_found", observerNotFound(domain, name))
		return
	}
	m, err := o.held.Read(context.Background())
	if err != nil {
		s.v2Internal(w, err)
		return
	}
	entries := []map[string]any{}
	for _, e := range notebookList(m, o.held.Identity) {
		entries = append(entries, map[string]any{
			"id": e.ID, "kind": entryKind(e), "question": entryQuestion(e), "state": e.State,
			"author": entryAuthor(e), "ticket": optionalString(entryTicket(e)), "latest": latestObservation(e),
		})
	}
	s.read(w, asOf, map[string]any{"observer": domain + "/" + name, "revision": m.Revision(), "entries": entries})
}

// handleNotebookEntry is one entry with every observation and action (§5.7).
func (s *Service) handleNotebookEntry(w http.ResponseWriter, domain, name, entry string) {
	asOf, err := s.asOf()
	if err != nil {
		s.v2Internal(w, err)
		return
	}
	o, ok := s.heldObservers()[domain+"/"+name]
	if !ok {
		s.v2Error(w, http.StatusNotFound, "observer_not_found", observerNotFound(domain, name))
		return
	}
	m, err := o.held.Read(context.Background())
	if err != nil {
		s.v2Internal(w, err)
		return
	}
	id := o.held.Identity.Qualify(entry)
	e, err := m.Entry(id)
	if errors.Is(err, observer.ErrNoEntry) {
		s.v2Error(w, http.StatusNotFound, "notebook_entry_not_found", entryNotFound(id, o.held.Identity))
		return
	}
	if err != nil {
		s.v2Internal(w, err)
		return
	}
	s.read(w, asOf, map[string]any{"revision": m.Revision(), "entry": entryView(m, e)})
}

func observerNotFound(domain, name string) string {
	return fmt.Sprintf("observer %s/%s has no notebook on this host", domain, name)
}

func entryNotFound(id string, identity observer.Identity) string {
	return fmt.Sprintf("%s is not in the notebook of %s", id, observerID(identity))
}

// notebookList is the notebook's entries of identity, by id.
func notebookList(m *observer.Memory, identity observer.Identity) []*observer.Entry {
	var out []*observer.Entry
	for _, e := range m.List() {
		if e.Identity == identity {
			out = append(out, e)
		}
	}
	return out
}

func entryKind(e *observer.Entry) string {
	if e.Question != nil {
		return "question"
	}
	return "finding"
}

// authorView is an author as served: always written, the observer's own
// where observer/v1 leaves it out, and a ref of null where none is given.
func authorView(a *observer.Author, identity observer.Identity) map[string]any {
	if a == nil {
		return map[string]any{"kind": observer.AuthorObserver, "ref": identity.Observer}
	}
	return map[string]any{"kind": a.Kind, "ref": optionalString(a.Ref)}
}

// entryAuthor is who asked: the question's author, or for a finding the
// observer that opened it.
func entryAuthor(e *observer.Entry) map[string]any {
	if e.Question != nil {
		return authorView(&e.Question.Author, e.Identity)
	}
	return authorView(nil, e.Identity)
}

func optionalString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// latestObservation is the newest row's outcome, time, author and facts, or
// nil where nothing has been observed.
func latestObservation(e *observer.Entry) any {
	n := len(e.Observations)
	if n == 0 {
		return nil
	}
	a := e.Observations[n-1]
	return map[string]any{
		"outcome": a.Outcome, "at": notebookTime(a.At), "author": authorView(a.Author, e.Identity), "facts": notebookFacts(a),
	}
}

// notebookFacts is what a row read, one line each: a person's facts as
// stated, and each reading the observer's bundle took.
func notebookFacts(a *observer.Assessment) []string {
	facts := []string{}
	for _, fact := range a.Facts {
		facts = append(facts, oneLine(fact))
	}
	if a.Evidence != nil {
		for _, r := range a.Evidence.Readings {
			if r.Value != nil {
				facts = append(facts, readingLine(r))
			}
		}
	}
	return facts
}

// notebookUnread is each source and reading the bundle could not read, with
// its reason, one line each.
func notebookUnread(a *observer.Assessment) []string {
	unread := []string{}
	if a.Evidence == nil {
		return unread
	}
	for _, u := range a.Evidence.Unavailable {
		unread = append(unread, oneLine(u.Kind+" "+u.Ref+": "+u.Reason))
	}
	for _, r := range a.Evidence.Readings {
		if r.Value == nil {
			unread = append(unread, oneLine(r.Name+": "+r.Unavailable))
		}
	}
	return unread
}

// entryView is an entry as GET reads it from m (§5.7).
func entryView(m *observer.Memory, e *observer.Entry) map[string]any {
	view := map[string]any{
		"id": e.ID, "kind": entryKind(e), "question": entryQuestion(e), "reading": nil, "speed": nil, "asked": nil,
		"author": entryAuthor(e), "ticket": optionalString(entryTicket(e)), "state": e.State,
		"experiment_status": optionalString(e.ExperimentStatus), "retirement": nil,
	}
	subject := e.Finding
	if q := e.Question; q != nil {
		view["reading"], view["changes"], view["speed"], view["asked"] = q.Reading, q.Changes, q.Speed, notebookTime(q.Asked)
		view["subject"] = map[string]any{"kind": q.Subject.Kind, "instance": q.Subject.Instance}
	} else {
		view["changes"] = subject.Changes
		view["subject"] = map[string]any{"kind": subject.Subject.Kind, "instance": subject.Subject.Instance}
	}
	if r := e.Retirement; r != nil {
		view["retirement"] = map[string]any{"reason": r.Reason, "at": notebookTime(r.At), "in_flight": append([]string{}, r.InFlight...)}
	}
	observations := []map[string]any{}
	for i := len(e.Observations) - 1; i >= 0; i-- {
		a := e.Observations[i]
		row := map[string]any{
			"position": i + 1, "author": authorView(a.Author, e.Identity), "outcome": a.Outcome, "at": notebookTime(a.At),
			"facts": notebookFacts(a), "unread": notebookUnread(a), "interpretation": optionalString(a.Interpretation),
			"corrects": nil, "carried_over": nil, "corrected": slices.Contains(e.Corrected, i+1),
		}
		if a.Corrects != nil {
			row["corrects"] = map[string]any{"observation": a.Corrects.Observation, "wrong": a.Corrects.Wrong}
		}
		if a.CarriedOver != nil {
			row["carried_over"] = map[string]any{"source": a.CarriedOver.Source}
		}
		observations = append(observations, row)
	}
	view["observations"] = observations
	actions := []map[string]any{}
	for _, c := range m.Actions(e.ID) {
		status, reference, ticket := "in_flight", any(nil), c.Action.Ticket
		if c.Receipt.Status == observer.ReceiptSettled {
			status = c.Receipt.Outcome
		}
		if status == observer.ReceiptApplied {
			reference, ticket = c.Receipt.Reference, appliedTicket(c)
		}
		actions = append(actions, map[string]any{
			"id": c.Action.ID, "kind": c.Action.Kind, "ticket": optionalString(ticket), "status": status,
			"reference": reference, "at": notebookTime(c.Receipt.At),
		})
	}
	// In the order they were claimed or settled, each time as served.
	slices.SortStableFunc(actions, func(a, b map[string]any) int { return cmp.Compare(a["at"].(string), b["at"].(string)) })
	view["actions"] = actions
	return view
}

func retirementView(r *observer.Retirement) map[string]any {
	return map[string]any{"entry_id": r.EntryID, "reason": r.Reason, "at": notebookTime(r.At), "in_flight": append([]string{}, r.InFlight...)}
}

// notebookQuestion is the six fields of a question a client writes (§5.7).
type notebookQuestion struct {
	Question *string           `json:"question"`
	Reading  *string           `json:"reading"`
	Changes  *string           `json:"changes"`
	Subject  *observer.Subject `json:"subject"`
	Speed    *string           `json:"speed"`
	Ticket   *string           `json:"ticket"`
}

type notebookQuestionRequest struct {
	ContractVersion string `json:"contract_version"`
	Revision        *int64 `json:"revision"`
	notebookQuestion
}

type notebookReviseRequest struct {
	ContractVersion string  `json:"contract_version"`
	Revision        *int64  `json:"revision"`
	Reason          *string `json:"reason"`
	notebookQuestion
}

type notebookRetireRequest struct {
	ContractVersion string  `json:"contract_version"`
	Revision        *int64  `json:"revision"`
	Reason          *string `json:"reason"`
}

type notebookObservationRequest struct {
	ContractVersion string   `json:"contract_version"`
	Revision        *int64   `json:"revision"`
	Outcome         *string  `json:"outcome"`
	Facts           []string `json:"facts"`
}

type notebookCorrectionRequest struct {
	ContractVersion string   `json:"contract_version"`
	Revision        *int64   `json:"revision"`
	Corrects        *int     `json:"corrects"`
	Wrong           *string  `json:"wrong"`
	Outcome         *string  `json:"outcome"`
	Facts           []string `json:"facts"`
}

func blank(s *string) bool { return s == nil || strings.TrimSpace(*s) == "" }

// check refuses a question the body states incompletely (§5.7 Refusals 2):
// observer/v1 infers and defaults nothing, so neither does the host.
func (q notebookQuestion) check() error {
	for _, field := range []struct {
		name  string
		value *string
	}{{"question", q.Question}, {"reading", q.Reading}, {"changes", q.Changes}} {
		if blank(field.value) {
			return &ledger.WeftRefusal{Code: "malformed", Message: "a question writes its wording, what would answer it and what the answer changes: " + field.name + " is blank"}
		}
	}
	missing := func(what string) error {
		return &ledger.WeftRefusal{Code: "malformed", Message: "a question names its subject and its speed: " + what}
	}
	switch {
	case q.Subject == nil:
		return missing("subject is missing")
	case strings.TrimSpace(q.Subject.Kind) == "":
		return missing("subject kind is blank")
	case strings.TrimSpace(q.Subject.Instance) == "":
		return missing("subject instance is blank")
	case q.Speed == nil || *q.Speed == "":
		return missing("speed is missing")
	case *q.Speed != observer.SpeedFast && *q.Speed != observer.SpeedSlow:
		return &ledger.WeftRefusal{Code: "malformed", Message: fmt.Sprintf("speed '%s' is not one of %s, %s", *q.Speed, observer.SpeedFast, observer.SpeedSlow)}
	}
	return nil
}

// question is the question to register for identity, asked by the operator
// now under a name the host mints (§4.1).
func (q notebookQuestion) question(identity observer.Identity, operator string, now time.Time) (*observer.Question, error) {
	name, err := ledger.NewRemoteID("nq", now)
	if err != nil {
		return nil, err
	}
	ticket := ""
	if q.Ticket != nil {
		ticket = *q.Ticket
	}
	return &observer.Question{
		Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: identity, ID: identity.Qualify(name),
		Subject: *q.Subject, Question: *q.Question, Reading: *q.Reading, Changes: *q.Changes, Speed: *q.Speed,
		Asked: now.UTC().Format(time.RFC3339), Author: observer.Author{Kind: observer.AuthorHuman, Ref: operator}, Ticket: ticket,
	}, nil
}

// checkObservation refuses facts and an outcome a person's observation could
// not record (§5.7 Refusals 2).
func checkObservation(outcome *string, facts []string) error {
	if len(facts) == 0 {
		return &ledger.WeftRefusal{Code: "malformed", Message: "an observation states at least one fact"}
	}
	for i, fact := range facts {
		if strings.TrimSpace(fact) == "" {
			return &ledger.WeftRefusal{Code: "malformed", Message: fmt.Sprintf("fact %d is blank", i+1)}
		}
		if strings.ContainsAny(fact, "\r\n") {
			return &ledger.WeftRefusal{Code: "malformed", Message: fmt.Sprintf("fact %d is not one line", i+1)}
		}
	}
	if outcome == nil || !slices.Contains(notebookOutcomes, *outcome) {
		stated := ""
		if outcome != nil {
			stated = *outcome
		}
		return &ledger.WeftRefusal{Code: "malformed", Message: fmt.Sprintf("outcome '%s' is not one of %s", stated, strings.Join(notebookOutcomes, ", "))}
	}
	return nil
}

func reasonRefusal() error {
	return &ledger.WeftRefusal{Code: "malformed", Message: "a retirement carries a reason"}
}

func revisionNull() error {
	return &ledger.WeftRefusal{Code: "malformed", Message: "revision is null"}
}

// operator is the ref a person's write is recorded under: the user the host
// runs as, which is the operator (§5.7 Writes).
func operator() (string, error) {
	u, err := user.Current()
	if err != nil {
		return "", fmt.Errorf("the operator's user name: %w", err)
	}
	return u.Username, nil
}

// handleNotebookQuestion adds a question (§5.7).
func (s *Service) handleNotebookQuestion(w http.ResponseWriter, r *http.Request, domain, name string) {
	var on commitCatalog
	s.mutateV2Current(w, r, &on, func(body []byte, key string) (v2Commit, error) {
		var req notebookQuestionRequest
		if err := decodeV2(body, &req, "revision"); err != nil {
			return refusedBy(err), nil
		}
		if err := req.check(); err != nil {
			return refusedBy(err), nil
		}
		if req.Revision == nil {
			return refusedBy(revisionNull()), nil
		}
		return s.writeNotebook(&on, domain, name, "", *req.Revision, key, func(w notebookWriter) (int, map[string]any, error) {
			q, err := req.question(w.held.Identity, w.operator, time.Now())
			if err != nil {
				return 0, nil, err
			}
			e, err := w.held.Register(context.Background(), w.req, q)
			if err != nil {
				return 0, nil, err
			}
			return http.StatusCreated, map[string]any{"entry": e.ID}, nil
		}), nil
	})
}

// handleNotebookCommand is a revision, a retirement, an observation or a
// correction of one entry (§5.7).
func (s *Service) handleNotebookCommand(w http.ResponseWriter, r *http.Request, domain, name, entry, command string) {
	var on commitCatalog
	s.mutateV2Current(w, r, &on, func(body []byte, key string) (v2Commit, error) {
		var write func(notebookWriter) (int, map[string]any, error)
		var revision *int64
		switch command {
		case "revise":
			var req notebookReviseRequest
			if err := decodeV2(body, &req, "revision"); err != nil {
				return refusedBy(err), nil
			}
			if blank(req.Reason) {
				return refusedBy(reasonRefusal()), nil
			}
			if err := req.check(); err != nil {
				return refusedBy(err), nil
			}
			revision = req.Revision
			write = func(w notebookWriter) (int, map[string]any, error) {
				q, err := req.question(w.held.Identity, w.operator, time.Now())
				if err != nil {
					return 0, nil, err
				}
				ret, e, err := w.held.Revise(context.Background(), w.req, w.entry.ID, *req.Reason, q)
				if err != nil {
					return 0, nil, err
				}
				return http.StatusOK, map[string]any{"entry": e.ID, "retirement": retirementView(ret)}, nil
			}
		case "retire":
			var req notebookRetireRequest
			if err := decodeV2(body, &req, "revision"); err != nil {
				return refusedBy(err), nil
			}
			if blank(req.Reason) {
				return refusedBy(reasonRefusal()), nil
			}
			revision = req.Revision
			write = func(w notebookWriter) (int, map[string]any, error) {
				ret, err := w.held.Retire(context.Background(), w.req, w.entry.ID, *req.Reason)
				if err != nil {
					return 0, nil, err
				}
				return http.StatusOK, map[string]any{"entry": w.entry.ID, "retirement": retirementView(ret)}, nil
			}
		case "observations":
			var req notebookObservationRequest
			if err := decodeV2(body, &req, "revision"); err != nil {
				return refusedBy(err), nil
			}
			if err := checkObservation(req.Outcome, req.Facts); err != nil {
				return refusedBy(err), nil
			}
			revision = req.Revision
			write = func(w notebookWriter) (int, map[string]any, error) {
				a := w.observation(*req.Outcome, req.Facts, nil)
				e, err := w.held.Record(context.Background(), w.req, a)
				if err != nil {
					return 0, nil, err
				}
				return http.StatusCreated, map[string]any{"entry": e.ID, "release": s.release(w, e, a)}, nil
			}
		default: // corrections
			var req notebookCorrectionRequest
			if err := decodeV2(body, &req, "revision"); err != nil {
				return refusedBy(err), nil
			}
			if blank(req.Wrong) {
				return refused("malformed", "a correction says what was wrong with the observation it corrects"), nil
			}
			if err := checkObservation(req.Outcome, req.Facts); err != nil {
				return refusedBy(err), nil
			}
			if req.Corrects == nil {
				return refused("malformed", "corrects is null"), nil
			}
			if *req.Corrects < 1 {
				return refused("malformed", "corrects %d is not a 1-based position", *req.Corrects), nil
			}
			revision = req.Revision
			write = func(w notebookWriter) (int, map[string]any, error) {
				n, rows := *req.Corrects, w.entry.Observations
				if n > len(rows) {
					return 0, nil, &ledger.WeftRefusal{Code: "malformed", Message: fmt.Sprintf(
						"%s has %d observations, and the correction names observation %d", w.entry.ID, len(rows), n)}
				}
				if rows[n-1].Corrects != nil {
					return 0, nil, &ledger.WeftRefusal{Code: "malformed", Message: fmt.Sprintf(
						"observation %d of %s is a correction: correct the observation it corrects", n, w.entry.ID)}
				}
				a := w.observation(*req.Outcome, req.Facts, &observer.Correction{Observation: n, Wrong: *req.Wrong})
				e, err := w.held.Record(context.Background(), w.req, a)
				if err != nil {
					return 0, nil, err
				}
				return http.StatusCreated, map[string]any{"entry": e.ID}, nil
			}
		}
		if revision == nil {
			return refusedBy(revisionNull()), nil
		}
		return s.writeNotebook(&on, domain, name, entry, *revision, key, write), nil
	})
}

// notebookWriter is what a write is applied with: the notebook and the entry
// it names, already held to the contract's refusals, the request it is
// recorded under and the operator it is recorded for.
type notebookWriter struct {
	held     observer.Held
	entry    *observer.Entry
	req      observer.Request
	operator string
}

// observation is the operator's observation of the entry now, a correction
// where corrects names the row it corrects.
func (w notebookWriter) observation(outcome string, facts []string, corrects *observer.Correction) *observer.Assessment {
	return &observer.Assessment{
		Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: w.held.Identity, QuestionID: w.entry.ID,
		Author: &observer.Author{Kind: observer.AuthorHuman, Ref: w.operator}, Outcome: outcome, Facts: facts,
		Corrects: corrects, At: time.Now().UTC().Format(time.RFC3339),
	}
}

// release is what became of the release a person's observation may authorize
// (§5.7, observer-contract §11): only effect-observed can authorize one, and
// a failure's detail stays in the log.
func (s *Service) release(w notebookWriter, e *observer.Entry, a *observer.Assessment) map[string]any {
	if a.Outcome != observer.OutcomeEffectObserved {
		return map[string]any{"status": observer.DoorReleaseNone, "ticket": nil, "reason": nil}
	}
	apply := s.releaseObserved
	if apply == nil {
		ctx, cancel := context.WithTimeout(context.Background(), lockedReadTimeout)
		defer cancel()
		apply = func(entry *observer.Entry, observation *observer.Assessment, requestID string) observer.DoorRelease {
			return runner.ReleaseObserved(ctx, s.cfg, entry, observation, requestID)
		}
	}
	release := apply(e, a, w.req.RequestID)
	s.log.Printf("weft notebook host=%s key=%s entry=%s: release=%s ticket=%q reason=%q",
		s.hostID, ledger.BodySHA([]byte(w.req.RequestID)), e.ID, release.Status, release.Ticket, release.Reason)
	if release.Status == observer.ReceiptFailed {
		release.Reason = ""
	}
	return map[string]any{"status": release.Status, "ticket": optionalString(release.Ticket), "reason": optionalString(release.Reason)}
}

// notebookWritten is a notebook write as made: its answer, and the revision
// the notebook is at after it.
type notebookWritten struct {
	identity observer.Identity
	entry    string
	revision int64
	status   int
	fields   map[string]any
}

// writeNotebook is the commit of a notebook write (§5.7). The write is on's to
// make, under the state lock and before the ledger transaction opens, since
// the release it may apply can wait on a tk server; the transaction records
// what it came to, with the one notebook event at the revision after it. The
// notebook is pushed once the answer is written.
func (s *Service) writeNotebook(on *commitCatalog, domain, name, entry string, revision int64, key string,
	write func(notebookWriter) (int, map[string]any, error)) v2Commit {
	var written notebookWritten
	var refusal *ledger.WeftRefusal
	on.write = func() error {
		var err error
		written, err = s.applyNotebook(domain, name, entry, revision, key, write)
		if errors.As(err, &refusal) {
			return nil
		}
		return err
	}
	return func(tx *ledger.WeftTx) (v2Outcome, error) {
		if refusal != nil {
			return v2Outcome{}, refusal
		}
		if err := tx.NotebookEvent(observerID(written.identity), written.revision); err != nil {
			return v2Outcome{}, err
		}
		s.notebooks.revisions[written.identity] = written.revision
		s.log.Printf("weft notebook host=%s key=%s observer=%s entry=%s: revision %d -> %d",
			s.hostID, ledger.BodySHA([]byte(key)), observerID(written.identity), written.entry, revision, written.revision)
		return v2Outcome{status: written.status, fields: written.fields, after: func() { go s.pushNotebook(written.identity, key) }}, nil
	}
}

// applyNotebook refuses, in the contract's order, an observer the host holds
// no notebook for, an entry the notebook does not hold, a revision that is not
// the notebook's and a retired entry; then applies write at the client's
// revision under the Idempotency-Key as the request id, and answers the entry
// as GET reads it then. write answers its status and fields, "entry" naming
// the entry the response carries.
func (s *Service) applyNotebook(domain, name, entry string, revision int64, key string,
	write func(notebookWriter) (int, map[string]any, error)) (notebookWritten, error) {
	o, ok := s.heldObservers()[domain+"/"+name]
	if !ok {
		return notebookWritten{}, &ledger.WeftRefusal{Code: "observer_not_found", Message: observerNotFound(domain, name)}
	}
	held := o.held
	ctx := context.Background()
	m, err := held.Read(ctx)
	if err != nil {
		return notebookWritten{}, err
	}
	w := notebookWriter{held: held, req: observer.Request{Identity: held.Identity, Revision: revision, RequestID: key}}
	if entry != "" {
		id := held.Identity.Qualify(entry)
		if w.entry, err = m.Entry(id); errors.Is(err, observer.ErrNoEntry) {
			return notebookWritten{}, &ledger.WeftRefusal{Code: "notebook_entry_not_found", Message: entryNotFound(id, held.Identity)}
		} else if err != nil {
			return notebookWritten{}, err
		}
	}
	if current := m.Revision(); current != revision {
		return notebookWritten{}, staleNotebook(held.Identity, current, revision)
	}
	if w.entry != nil && w.entry.State == observer.StateRetired {
		return notebookWritten{}, retiredEntry(w.entry.ID)
	}
	if w.operator, err = operator(); err != nil {
		return notebookWritten{}, err
	}
	status, fields, err := write(w)
	if err != nil {
		return notebookWritten{}, s.notebookRefusal(ctx, held, w.entry, revision, err)
	}
	after, err := held.Read(ctx)
	if err != nil {
		return notebookWritten{}, err
	}
	e, err := after.Entry(fields["entry"].(string))
	if err != nil {
		return notebookWritten{}, err
	}
	fields["entry"], fields["revision"] = entryView(after, e), after.Revision()
	return notebookWritten{identity: held.Identity, entry: e.ID, revision: after.Revision(), status: status, fields: fields}, nil
}

func staleNotebook(identity observer.Identity, current, read int64) error {
	return &ledger.WeftRefusal{Code: "revision_conflict", Message: fmt.Sprintf(
		"the notebook of %s is at revision %d and the write read revision %d: read it again and decide again",
		observerID(identity), current, read)}
}

func retiredEntry(id string) error {
	return &ledger.WeftRefusal{Code: "notebook_entry_retired", Message: fmt.Sprintf(
		"%s is retired, and a retired question does not come back: add a new question instead", id)}
}

// notebookRefusal is the contract's refusal for what the notebook refused
// when a run or the observer door wrote between the checks and the write;
// anything else is the error itself.
func (s *Service) notebookRefusal(ctx context.Context, held observer.Held, e *observer.Entry, read int64, err error) error {
	switch {
	case errors.Is(err, observer.ErrStaleRevision):
		current, rerr := held.Revision(ctx)
		if rerr != nil {
			return errors.Join(err, rerr)
		}
		return staleNotebook(held.Identity, current, read)
	case errors.Is(err, observer.ErrRetired) && e != nil:
		return retiredEntry(e.ID)
	}
	return err
}

// pushNotebook sends a notebook off the machine after a write, as the
// observer door does; its outcome is logged and never answered.
func (s *Service) pushNotebook(identity observer.Identity, key string) {
	push := s.pushHeld
	if push == nil {
		push = func(ctx context.Context, identity observer.Identity) (string, error) {
			return runner.PushHeldNotebook(ctx, s.home, s.cfg, identity)
		}
	}
	status, err := push(context.Background(), identity)
	if err != nil {
		s.log.Printf("weft notebook host=%s key=%s observer=%s: push=%s error=%q",
			s.hostID, ledger.BodySHA([]byte(key)), observerID(identity), observer.HeldPushFailed, err.Error())
		return
	}
	s.log.Printf("weft notebook host=%s key=%s observer=%s: push=%s", s.hostID, ledger.BodySHA([]byte(key)), observerID(identity), status)
}
