package weftremote

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/agentdef"
	"shuttle/internal/ledger"
	"shuttle/internal/observer"
	"shuttle/internal/runner"
	"shuttle/internal/schedule"
)

// bookNotebooks is every entry of the notebooks Shuttle holds, as the watch
// of tk last read them, and the reason last logged for each held_notebook
// registration that could not be read. revisions is each notebook's revision
// its last notebook event carried, or the watch first read, guarded by the
// service's stateMu rather than mu: the event and the record of it are
// written under that lock together.
type bookNotebooks struct {
	mu        sync.Mutex
	entries   []*heldEntry
	logged    map[string]string
	revisions map[observer.Identity]int64
}

// heldEntry is a held notebook's entry, every action claimed against it with
// its receipt, and when the observer holding it next looks: the zero time
// where no agent schedules it.
type heldEntry struct {
	*observer.Entry
	actions []observer.ClaimedAction
	next    time.Time
}

func newBookNotebooks() *bookNotebooks {
	return &bookNotebooks{logged: map[string]string{}, revisions: map[observer.Identity]int64{}}
}

// SetAgents is the agent definitions the daemon's scheduler fires, which say
// when each observer next looks (§5.9). It is set before Serve.
func (s *Service) SetAgents(defs []*agentdef.Definition) {
	s.agents = defs
}

// read is the entries as last read; nothing here touches a notebook, so a
// catalog record inside a transaction can make it.
func (b *bookNotebooks) read() []*heldEntry {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.entries
}

// readNotebooks reads every notebook Shuttle holds, outside any lock or
// transaction, names in the host's log each registration whose notebook no
// book is joined with, once for each reason, and records the notebook event
// of each whose revision moved.
func (s *Service) readNotebooks(now time.Time) {
	var entries []*heldEntry
	revisions := map[observer.Identity]int64{}
	for _, name := range slices.Sorted(maps.Keys(s.cfg.Observers)) {
		if !s.cfg.Observers[name].HeldNotebook {
			continue
		}
		held, err := runner.HeldObserver(s.home, s.cfg, name)
		var m *observer.Memory
		if err == nil {
			if m, err = held.Read(context.Background()); err != nil {
				err = fmt.Errorf("observer %q notebook: %w", name, err)
			}
		}
		reason := ""
		if err != nil {
			reason = err.Error()
		}
		s.notebooks.mu.Lock()
		changed := s.notebooks.logged[name] != reason
		s.notebooks.logged[name] = reason
		s.notebooks.mu.Unlock()
		if err != nil {
			if changed {
				s.log.Printf("weft book host=%s: observer %q's notebook is joined into no book: %s", s.hostID, name, reason)
			}
			continue
		}
		next := s.nextLook(name, now)
		for _, e := range notebookList(m, held.Identity) {
			entries = append(entries, &heldEntry{Entry: e, actions: m.Actions(e.ID), next: next})
		}
		revisions[held.Identity] = m.Revision()
	}
	s.notebooks.mu.Lock()
	s.notebooks.entries = entries
	s.notebooks.mu.Unlock()
	s.recordNotebooks(revisions)
}

// recordNotebooks writes the notebook event of each notebook whose revision
// moved past the one last recorded: a change a run, the observer door or a
// reconciliation made (§5.7). A write through this host recorded its own. The
// first read of a notebook since the host started records its revision and
// writes no event, so a change made while the host was down is read by the
// client's rebuild rather than announced.
func (s *Service) recordNotebooks(revisions map[observer.Identity]int64) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	var moved []observer.Identity
	for identity, revision := range revisions {
		last, seen := s.notebooks.revisions[identity]
		if !seen {
			s.notebooks.revisions[identity] = revision
		} else if revision > last {
			moved = append(moved, identity)
		}
	}
	if len(moved) == 0 {
		return
	}
	slices.SortFunc(moved, func(a, b observer.Identity) int { return strings.Compare(observerID(a), observerID(b)) })
	err := s.store.WeftTx(func(t *ledger.WeftTx) error {
		for _, identity := range moved {
			if err := t.NotebookEvent(observerID(identity), revisions[identity]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		s.log.Printf("weft notebook host=%s: the next read retries the notebook events it could not write: %v", s.hostID, err)
		return
	}
	for _, identity := range moved {
		s.notebooks.revisions[identity] = revisions[identity]
	}
}

// nextLook is the next slot of any agent whose observer is the registration
// named, or the zero time where none schedules it.
func (s *Service) nextLook(name string, now time.Time) time.Time {
	var next time.Time
	for _, def := range s.agents {
		if def.Manifest.Observer == nil || def.Manifest.Observer.Config != name {
			continue
		}
		if at, err := schedule.Next(def, now); err == nil && !at.IsZero() && (next.IsZero() || at.Before(next)) {
			next = at
		}
	}
	return next
}

// entryTicket is the ticket an entry's actions name: the experiment's where
// one is registered, else the question's (observer-contract §11).
func entryTicket(e *observer.Entry) string {
	if e.Experiment != nil && e.Experiment.Ticket != "" {
		return e.Experiment.Ticket
	}
	if e.Question != nil {
		return e.Question.Ticket
	}
	return ""
}

// entryQuestion is the entry's question in the observer's words.
func entryQuestion(e *observer.Entry) string {
	if e.Question != nil {
		return e.Question.Question
	}
	return e.Finding.Question
}

// prefer is whether e is taken over held for one place in a book: the first
// in id order, unless it is retired and e is not.
func prefer(held, e *heldEntry) bool {
	return held == nil || held.State == observer.StateRetired && e.State != observer.StateRetired
}

// latest is the entry's newest observation, or nil where nothing was read.
func latest(e *heldEntry) *observer.Assessment {
	if n := len(e.Observations); n > 0 {
		return e.Observations[n-1]
	}
	return nil
}

// notebookTime is an observation's time as the host serves one: an instant,
// or the calendar date a carried-over reading was written on, as it stands.
func notebookTime(at string) string {
	if t, err := time.Parse(time.RFC3339, at); err == nil {
		return formatTime(t)
	}
	return at
}

// oneLine is s with its whitespace runs, line breaks included, as one space.
func oneLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// observationFacts is what an observation read, one line each: a person's
// facts as stated, and each reading of the observer's bundle as
// `name: value unit`, or `name: unavailable (reason)` where it could not be
// taken, since the row has no other place to say so.
func observationFacts(a *observer.Assessment) []string {
	facts := []string{}
	for _, fact := range a.Facts {
		facts = append(facts, oneLine(fact))
	}
	if a.Evidence == nil {
		return facts
	}
	for _, r := range a.Evidence.Readings {
		if r.Value == nil {
			facts = append(facts, oneLine(r.Name+": unavailable ("+r.Unavailable+")"))
			continue
		}
		facts = append(facts, readingLine(r))
	}
	return facts
}

// readingLine is a reading taken, as `name: value unit`.
func readingLine(r observer.Reading) string {
	return oneLine(r.Name + ": " + strconv.FormatFloat(*r.Value, 'f', -1, 64) + " " + r.Unit)
}

// observedGroup is the Observed group a step's entry is served under, or ""
// for a step none holds, which then carries no entry.
func observedGroup(x *bookStep) string {
	switch {
	case x.kind == kindEvent && x.state != stepDone:
		return "on_event"
	case x.kind == kindEvent:
		return "finished"
	case x.kind == kindCode && (x.state == stepDone || x.state == stepReopened):
		return "effect"
	}
	return ""
}

// bookObserved is the notebook narrowed to the book (§5.9): the entry each
// step is watched under, by step id; the Observed groups; each exit criterion
// with the entry asking it verbatim of the epic; and the reading, the newest
// assessment of the epic's other questions, its standing question, or nil.
func bookObserved(epic string, steps []*bookStep, criteria []string, entries []*heldEntry) (
	stepEntry map[string]string, observed map[string]any, exitCriteria []map[string]any, reading any) {
	byTicket := map[string]*heldEntry{}
	asked := map[string]*heldEntry{}
	for _, e := range entries {
		ticket := entryTicket(e.Entry)
		if ticket == "" {
			continue
		}
		if prefer(byTicket[ticket], e) {
			byTicket[ticket] = e
		}
		if ticket == epic && e.Question != nil && slices.Contains(criteria, e.Question.Question) && prefer(asked[e.Question.Question], e) {
			asked[e.Question.Question] = e
		}
	}

	stepEntry = map[string]string{}
	groups := map[string][]map[string]any{"on_event": {}, "finished": {}, "effect": {}}
	for _, x := range steps {
		e, group := byTicket[x.t.ID], observedGroup(x)
		if e == nil || group == "" {
			continue
		}
		stepEntry[x.id] = e.ID
		row := map[string]any{
			"step": x.id, "entry": e.ID, "question": entryQuestion(e.Entry), "outcome": nil, "read_at": nil, "next_at": nil,
			"facts": []string{},
		}
		if last := latest(e); last != nil {
			row["outcome"], row["read_at"], row["facts"] = last.Outcome, notebookTime(last.At), observationFacts(last)
		}
		if e.State == observer.StateObserving && !e.next.IsZero() {
			row["next_at"] = formatTime(e.next)
		}
		groups[group] = append(groups[group], row)
	}
	observed = map[string]any{"on_event": groups["on_event"], "finished": groups["finished"], "effect": groups["effect"]}

	exitCriteria = []map[string]any{}
	for _, criterion := range criteria {
		row := map[string]any{"criterion": criterion, "entry": nil, "outcome": nil, "read": nil}
		if e := asked[criterion]; e != nil {
			row["entry"] = e.ID
			if last := latest(e); last != nil {
				read := strings.Join(observationFacts(last), "; ")
				if read == "" {
					read = oneLine(last.Interpretation)
				}
				row["outcome"], row["read"] = last.Outcome, read
			}
		}
		exitCriteria = append(exitCriteria, row)
	}

	exit := map[*heldEntry]bool{}
	for _, e := range asked {
		exit[e] = true
	}
	var newest *observer.Assessment
	var newestAt time.Time
	for _, e := range entries {
		if e.Question == nil || entryTicket(e.Entry) != epic || exit[e] {
			continue
		}
		for _, a := range e.Observations {
			at, err := time.Parse(time.RFC3339, a.At)
			if a.Kind() == observer.ObservationAssessment && err == nil && (newest == nil || at.After(newestAt)) {
				newest, newestAt = a, at
			}
		}
	}
	if newest != nil {
		reading = map[string]any{"text": newest.Interpretation, "at": formatTime(newestAt)}
	}
	return stepEntry, observed, exitCriteria, reading
}

// appliedTicket is the ticket an applied action wrote: the one it names, or
// for a ticket-open the one its reference names, as <ticket>@<receipt time>.
func appliedTicket(c observer.ClaimedAction) string {
	if c.Action.Ticket != "" {
		return c.Action.Ticket
	}
	if i := strings.LastIndex(c.Receipt.Reference, "@"); i > 0 {
		return c.Receipt.Reference[:i]
	}
	return ""
}

// observerAction is the held entry, and its action of the kind applied to the
// ticket id, that the notebooks Shuttle holds record; entry narrows it to that
// entry where it is not "". Both are nil where none does.
func observerAction(entries []*heldEntry, kind, id, entry string) (*heldEntry, *observer.ClaimedAction) {
	for _, e := range entries {
		if entry != "" && e.ID != entry {
			continue
		}
		for i, c := range e.actions {
			if c.Action.Kind == kind && c.Receipt != nil && c.Receipt.Status == observer.ReceiptSettled &&
				c.Receipt.Outcome == observer.ReceiptApplied && appliedTicket(c) == id {
				return e, &e.actions[i]
			}
		}
	}
	return nil, nil
}

// observerRow is what an observer's action put on t for a person to decide
// (§5.9): its reopen, or its opening of t as a finding, each with the
// observation that authorized it — the newest absence the observer read, or
// the reading that carried the finding. It is nil for any other ticket, and
// for one whose entry, action or observation no notebook Shuttle holds
// records: the evidence is never served empty.
func (c *catalog) observerRow(t *ticket.Ticket) any {
	if r, ok := hasReceipt(t, observer.ReopenActionID); ok {
		e, action := observerAction(c.held, observer.ActionTicketReopen, t.ID, "")
		if e == nil {
			return nil
		}
		var absence *observer.Assessment
		for _, a := range e.Observations {
			if a.Kind() == observer.ObservationAssessment && a.Outcome == observer.OutcomeEffectAbsent {
				absence = a
			}
		}
		if absence == nil || len(observationFacts(absence)) == 0 {
			return nil
		}
		var decided any
		if move := t.Extra[reopenDecidedField]; move != "" {
			decided = map[string]any{"move": move, "at": t.Extra[reopenDecidedAtField]}
		}
		return map[string]any{
			"kind": "reopened", "entry": e.ID, "action": action.Action.ID, "at": receiptTime(r, t.Updated),
			"facts": observationFacts(absence), "reading": absence.Interpretation, "decided": decided,
		}
	}
	r, ok := observerFinding(t)
	if !ok {
		return nil
	}
	e, action := observerAction(c.held, observer.ActionTicketOpen, t.ID, r.ID)
	if e == nil {
		return nil
	}
	i := slices.IndexFunc(e.Observations, func(a *observer.Assessment) bool { return a.Finding != nil })
	if i < 0 || len(observationFacts(e.Observations[i])) == 0 {
		return nil
	}
	opened := receiptTime(r, t.Created)
	groomedAt, reworkAt, decided, book := c.reportMoves(t)
	if groomedAt == nil {
		groomedAt = opened
	}
	return map[string]any{
		"kind": "finding", "entry": e.ID, "action": action.Action.ID, "at": opened,
		"facts": observationFacts(e.Observations[i]), "reading": e.Observations[i].Interpretation,
		"state": cmp.Or(t.Extra[reportStateField], reportStateGroomed), "groomed_at": groomedAt, "rework_at": reworkAt,
		"decided": decided, "book": book,
	}
}
