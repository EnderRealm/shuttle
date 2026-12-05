package weftremote

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/config"
	"shuttle/internal/ledger"
	"shuttle/internal/observer"
)

const (
	// bookRevisionField is the extra field naming the Folio revision of the
	// book's document, beside bookArtifactField.
	bookRevisionField = "book_revision"
	// bookSchema is the document a book's revision publishes.
	bookSchema = "book/v1"
	// machineField is where the tk this host builds against keeps a generic
	// ticket's machine: among its extra fields.
	machineField = "machine"
	// folioReadBound bounds one read of a book's document from Folio.
	folioReadBound = 10 * time.Second
	// rootNamespace is tk's Root, which names no project.
	rootNamespace = "_root"
)

// The step states and kinds of §5.9's table.
const (
	stepForYou     = "for_you"
	stepNeedsInput = "needs_input"
	stepFailed     = "failed"
	stepTesting    = "testing"
	stepReopened   = "reopened"
	stepRunning    = "running"
	stepReady      = "ready"
	stepWaiting    = "waiting"
	stepBacklog    = "backlog"
	stepOnEvent    = "on_event"
	stepDone       = "done"

	kindCode   = "code"
	kindByHand = "by_hand"
	kindEvent  = "event"
)

// progressGroup is the progress group each state counts in.
var progressGroup = map[string]string{
	stepDone: "done", stepTesting: "testing", stepRunning: "running", stepReady: "ready",
	stepForYou: "needs_you", stepNeedsInput: "needs_you", stepFailed: "needs_you", stepReopened: "needs_you",
	stepWaiting: "waiting", stepBacklog: "waiting", stepOnEvent: "waiting",
}

// inboxStates are the states of a ticket the Inbox holds: waiting on a person.
var inboxStates = []string{stepForYou, stepNeedsInput, stepFailed, stepTesting, stepReopened}

// startedStates are the states a step has started in, which make its phase
// active.
var startedStates = []string{stepDone, stepTesting, stepRunning, stepNeedsInput, stepFailed, stepReopened}

var (
	stepIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)
	bookRoute     = regexp.MustCompile(`^/v2/books/([^/]+)/([^/]+)$`)
)

// bookDocument is a book/v1 document: what a book's page holds that tk and
// the run ledger do not — its phases, their steps in order, and its exit
// criteria. It holds no status.
type bookDocument struct {
	Schema string `json:"schema"`
	Epic   string `json:"epic"`
	Name   string `json:"name"`
	Title  string `json:"title"`
	Blurb  string `json:"blurb"`
	Phases []struct {
		ID    string `json:"id"`
		Name  string `json:"name"`
		Goal  string `json:"goal"`
		Steps []struct {
			ID     string `json:"id"`
			Ticket string `json:"ticket"`
		} `json:"steps"`
	} `json:"phases"`
	ExitCriteria []string        `json:"exit_criteria"`
	Reading      json.RawMessage `json:"reading"`
	ObservedNote json.RawMessage `json:"observed_note"`
}

// parseBookDocument reads a book/v1 document, refusing any field the schema
// does not define and any step the page could not place once.
func parseBookDocument(data []byte) (*bookDocument, error) {
	var doc bookDocument
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	switch {
	case doc.Schema != bookSchema:
		return nil, fmt.Errorf("schema is %q, not %s", doc.Schema, bookSchema)
	case strings.TrimSpace(doc.Epic) == "":
		return nil, errors.New("it names no epic")
	case strings.TrimSpace(doc.Blurb) == "":
		return nil, errors.New("it has no blurb")
	case len(doc.Phases) == 0:
		return nil, errors.New("it has no phase")
	}
	ids, tickets := map[string]bool{}, map[string]bool{}
	for i, phase := range doc.Phases {
		if strings.TrimSpace(phase.Name) == "" || strings.TrimSpace(phase.Goal) == "" || len(phase.Steps) == 0 {
			return nil, fmt.Errorf("phases[%d] needs a name, a goal and at least one step", i)
		}
		for _, step := range phase.Steps {
			switch {
			case !stepIDPattern.MatchString(step.ID):
				return nil, fmt.Errorf("phases[%d]: step id %q is not lowercase letters, digits and -, at most 64", i, step.ID)
			case ids[step.ID]:
				return nil, fmt.Errorf("step id %s is used twice", step.ID)
			case tickets[step.Ticket]:
				return nil, fmt.Errorf("%s is placed twice", step.Ticket)
			}
			ids[step.ID], tickets[step.Ticket] = true, true
		}
	}
	for i, criterion := range doc.ExitCriteria {
		if strings.TrimSpace(criterion) == "" {
			return nil, fmt.Errorf("exit_criteria[%d] is blank", i)
		}
	}
	return &doc, nil
}

// bookDocuments holds each document read from Folio by its artifact and
// revision: a Folio revision never changes, so one read serves for good.
// logged is the reason last logged for each epic served with no document.
type bookDocuments struct {
	mu     sync.Mutex
	read   map[string]*bookDocument
	logged map[string]string
}

func newBookDocuments() *bookDocuments {
	return &bookDocuments{read: map[string]*bookDocument{}, logged: map[string]string{}}
}

// bookSource is the Folio artifact and revision an epic names for its
// document.
func bookSource(epic *ticket.Ticket) (artifact, revision string) {
	return strings.TrimSpace(epic.Extra[bookArtifactField]), strings.TrimSpace(epic.Extra[bookRevisionField])
}

// document is the epic's book/v1 document as already read, or nil: no read
// here touches the network, so a catalog record inside a transaction can
// make it.
func (b *bookDocuments) document(epic *ticket.Ticket) *bookDocument {
	artifact, revision := bookSource(epic)
	b.mu.Lock()
	defer b.mu.Unlock()
	if doc := b.read[artifact+"/"+revision]; doc != nil && doc.Epic == epic.ID {
		return doc
	}
	return nil
}

// fetchBookDocuments reads from Folio the document of each open book the
// host does not hold yet, outside any lock or transaction, and names in the
// host's log each book served with no document, once for each reason.
func (s *Service) fetchBookDocuments(c *catalog) {
	for _, epic := range c.snap.Tickets {
		if bookIssue(epic) != "" {
			continue
		}
		artifact, revision := bookSource(epic)
		reason := s.fetchBookDocument(epic, artifact, revision)
		s.books.mu.Lock()
		changed := s.books.logged[epic.ID] != reason
		s.books.logged[epic.ID] = reason
		s.books.mu.Unlock()
		if changed && reason != "" {
			s.log.Printf("weft book host=%s: %s (Folio artifact %s, revision %s) is served with no document, its tickets not yet placed: %s",
				s.hostID, epic.ID, artifact, revision, reason)
		}
	}
}

// fetchBookDocument reads the epic's document unless the host holds it, and
// is why the book has none, or "".
func (s *Service) fetchBookDocument(epic *ticket.Ticket, artifact, revision string) string {
	folio := s.cfg.Weft.Folio
	switch {
	case revision == "":
		return "its epic carries no " + bookRevisionField
	case folio == (config.Folio{}):
		return "weft.folio is not set, so no book document is read"
	}
	key := artifact + "/" + revision
	s.books.mu.Lock()
	held := s.books.read[key]
	s.books.mu.Unlock()
	if held != nil {
		if held.Epic != epic.ID {
			return "the document is the book of " + held.Epic
		}
		return ""
	}
	token, err := s.keychainToken("weft.folio.keychain_item", folio.KeychainItem)
	if err != nil {
		return err.Error()
	}
	target := folio.Origin + "/api/artifacts/" + url.PathEscape(artifact) + "/revisions/" + url.PathEscape(revision) + "/book"
	req, err := http.NewRequest(http.MethodGet, target, nil)
	if err != nil {
		return err.Error()
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := s.folioClient
	if client == nil {
		client = &http.Client{Timeout: folioReadBound}
	}
	resp, err := client.Do(req)
	if err != nil {
		return err.Error()
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "GET " + target + " answered " + resp.Status
	}
	var body bytes.Buffer
	if _, err := body.ReadFrom(resp.Body); err != nil {
		return "GET " + target + ": " + err.Error()
	}
	doc, err := parseBookDocument(body.Bytes())
	if err != nil {
		return "not a " + bookSchema + " document: " + err.Error()
	}
	s.books.mu.Lock()
	s.books.read[key] = doc
	s.books.mu.Unlock()
	s.log.Printf("weft book host=%s: read the document of %s from Folio artifact %s, revision %s", s.hostID, epic.ID, artifact, revision)
	if doc.Epic != epic.ID {
		return "the document is the book of " + doc.Epic
	}
	return ""
}

// bookStep is one ticket of the epic as the book reads it, placed by the
// document or not.
type bookStep struct {
	id    string
	t     *ticket.Ticket
	kind  string
	state string
	since string
	run   *ledger.WeftRun
	// open is each dependency not yet resolved, as tk resolves it.
	open []string
}

// hasReceipt is whether tk holds an applied action of that id on the ticket.
func hasReceipt(t *ticket.Ticket, id string) (ticket.ActionReceipt, bool) {
	for _, r := range t.Actions {
		if r.Kind == ticket.ReceiptApply && r.ID == id {
			return r, true
		}
	}
	return ticket.ActionReceipt{}, false
}

// observerFinding is the receipt of the observer's opening of the ticket as
// a finding, keyed by the finding's entry id, where it was opened as one and
// came from no report: a ticket is one or the other (§5.9).
func observerFinding(t *ticket.Ticket) (ticket.ActionReceipt, bool) {
	if t.Extra[reportField] != "" {
		return ticket.ActionReceipt{}, false
	}
	for _, r := range t.Actions {
		if r.Kind == ticket.ReceiptDiscover {
			return r, true
		}
	}
	return ticket.ActionReceipt{}, false
}

// stepKind is how the ticket is worked (§5.9): a coding ticket is code; a
// generic one is an event while it is parked on waiting_on, or once the
// observer finished it, and by hand otherwise.
func stepKind(t *ticket.Ticket) string {
	if ticket.WorkflowKindOf(t) != ticket.WorkflowGeneric {
		return kindCode
	}
	if _, finished := hasReceipt(t, observer.FinishActionID); finished || ticket.WaitingOn(t) != "" {
		return kindEvent
	}
	return kindByHand
}

// stepState is §5.9's state of a ticket: tk's status first, then, for a
// coding ticket, its latest run, the observer's reopen and tk's frontier.
func stepState(t *ticket.Ticket, kind string, run *ledger.WeftRun, onFrontier, waits bool) string {
	if t.Status == ticket.StatusDone || t.Status == ticket.StatusClosed {
		return stepDone
	}
	switch kind {
	case kindEvent:
		if waits {
			return stepWaiting
		}
		return stepOnEvent
	case kindByHand:
		switch {
		case t.Status == ticket.StatusBacklog:
			return stepBacklog
		case waits:
			return stepWaiting
		}
		return stepForYou
	}
	if t.Status == ticket.StatusTesting {
		return stepTesting
	}
	if run != nil {
		switch {
		case run.Phase == ledger.WeftPhaseParked:
			return stepNeedsInput
		case run.Phase != ledger.WeftPhaseEnded:
			return stepRunning
		case runFailed(run):
			return stepFailed
		}
	}
	// The observer's reopen leaves the ticket open, and a person's decision
	// moves it out of open.
	if _, reopened := hasReceipt(t, observer.ReopenActionID); reopened && t.Status == ticket.StatusOpen && t.Extra[reopenDecidedField] == "" {
		return stepReopened
	}
	switch {
	case t.Status == ticket.StatusBacklog:
		return stepBacklog
	case onFrontier:
		return stepReady
	}
	return stepWaiting
}

// settledAt is when the ticket's work came to rest: when it was completed,
// else when it was last written.
func settledAt(t *ticket.Ticket) time.Time {
	if !t.Completed.IsZero() {
		return t.Completed
	}
	return t.Updated
}

// receiptTime is a receipt's instant as the host serves one.
func receiptTime(r ticket.ActionReceipt, otherwise time.Time) string {
	at, err := time.Parse(time.RFC3339, r.At)
	if err != nil {
		return formatTime(otherwise)
	}
	return formatTime(at)
}

// stepSince is when the step entered its state, as tk and the run ledger
// date it: a run's state from the run's last transition, a step that became
// able to start from the latest of its own write and its waits resolving, and
// any other from its ticket's last write.
func (c *catalog) stepSince(x *bookStep) string {
	switch x.state {
	case stepDone:
		return formatTime(settledAt(x.t))
	case stepNeedsInput, stepFailed, stepRunning:
		return x.run.UpdatedAt
	case stepReopened:
		r, _ := hasReceipt(x.t, observer.ReopenActionID)
		return receiptTime(r, x.t.Updated)
	case stepReady, stepForYou:
		since := x.t.Updated
		for _, dep := range qualifiedDeps(x.t) {
			if d, ok := c.snap.Get(dep); ok && settledAt(d).After(since) {
				since = settledAt(d)
			}
		}
		return formatTime(since)
	}
	return formatTime(x.t.Updated)
}

// finishedBy is who finished a done step: a run for a coding ticket that
// landed or whose run finished it, the observer for an event it finished, and
// a person otherwise.
func finishedBy(x *bookStep) any {
	if x.state != stepDone {
		return nil
	}
	switch x.kind {
	case kindCode:
		landed := slices.ContainsFunc(x.t.Actions, func(r ticket.ActionReceipt) bool { return r.Commit != "" })
		if landed || (x.run != nil && x.run.Phase == ledger.WeftPhaseEnded && x.run.Outcome.String == "finished") {
			return "run"
		}
	case kindEvent:
		if _, ok := hasReceipt(x.t, observer.FinishActionID); ok {
			return "observer"
		}
	}
	return "person"
}

// inboxSince is when the ticket started waiting on a person, and whether the
// Inbox holds it: a finding the observer opened waits on the terms a report
// does (§5.8), groomed, undecided and in backlog, from when it last became
// groomed, its opening or a return; any other ticket while its state waits on
// a person, from when it entered that state.
func inboxSince(x *bookStep) (string, bool) {
	if r, ok := observerFinding(x.t); ok && x.t.Status == ticket.StatusBacklog &&
		x.t.Extra[reportStateField] != reportStateRework && x.t.Extra[reportDecidedField] == "" {
		return cmp.Or(x.t.Extra[reportGroomedAtField], receiptTime(r, x.t.Created)), true
	}
	return x.since, slices.Contains(inboxStates, x.state)
}

// runningRow is a running step as the Running card shows it: the stage its
// run is in — its latest stage, or its phase before it reports one — and its
// last event.
func runningRow(id string, run *ledger.WeftRun) map[string]any {
	stage, last := ledger.WeftV2Phase(run.Phase), run.UpdatedAt
	if n := len(run.Stages); n > 0 {
		stage, last = run.Stages[n-1].Stage, run.Stages[n-1].At
	}
	var liveness ledger.WeftLiveness
	if len(run.Liveness) > 0 && json.Unmarshal(run.Liveness, &liveness) == nil && liveness.LastEventAt != "" {
		last = liveness.LastEventAt
	}
	if at, err := time.Parse(time.RFC3339Nano, last); err == nil {
		last = formatTime(at)
	}
	return map[string]any{"step": id, "stage": stage, "last_event_at": last}
}

// bookPage is the book of the epic as §5.9 serves it, joined from this read
// of tk, the runs of the epic's tickets, the book's document, nil where the
// host holds none, and the entries of the notebooks it holds. It carries
// neither revision, read_at nor waits_on, which the record sets; outside is
// every unresolved ticket outside the book that a step waits on.
func (c *catalog) bookPage(epic *ticket.Ticket, doc *bookDocument, entries []*heldEntry, frontier []*ticket.Ticket,
	runs map[string][]*ledger.WeftRun) (page map[string]any, outside []string) {
	children := c.snap.Children(epic.ID)
	member := map[string]*ticket.Ticket{}
	for _, t := range children {
		member[t.ID] = t
	}
	onFrontier := map[string]bool{}
	for _, t := range frontier {
		onFrontier[t.ID] = true
	}
	read := func(id string, t *ticket.Ticket) *bookStep {
		x := &bookStep{id: id, t: t, kind: stepKind(t)}
		if r := runs[t.ID]; len(r) > 0 {
			x.run = r[0]
		}
		for _, dep := range qualifiedDeps(t) {
			if d, ok := c.snap.Get(dep); !ok || !resolved(d) {
				x.open = append(x.open, dep)
			}
		}
		x.state = stepState(t, x.kind, x.run, onFrontier[t.ID], len(x.open) > 0)
		x.since = c.stepSince(x)
		return x
	}

	name, blurb := epic.Title, epic.Title
	var steps []*bookStep
	stepOf := map[string]*bookStep{}
	phases := []map[string]any{}
	var criteria []string
	if doc != nil {
		name, blurb = cmp.Or(doc.Name, doc.Title), doc.Blurb
		for _, phase := range doc.Phases {
			var ids []string
			done, started := 0, false
			for _, s := range phase.Steps {
				t := member[s.Ticket]
				if t == nil {
					continue
				}
				x := read(s.ID, t)
				steps, stepOf[t.ID] = append(steps, x), x
				ids = append(ids, x.id)
				if x.state == stepDone {
					done++
				}
				started = started || slices.Contains(startedStates, x.state)
			}
			if len(ids) == 0 {
				continue
			}
			state := "waiting"
			switch {
			case done == len(ids):
				state = "done"
			case started:
				state = "active"
			}
			phases = append(phases, map[string]any{
				"name": phase.Name, "goal": phase.Goal, "state": state, "done": done, "total": len(ids), "steps": ids,
			})
		}
		criteria = doc.ExitCriteria
	}
	stepEntry, observed, exitCriteria, reading := bookObserved(epic.ID, steps, criteria, entries)

	progress := map[string]int{"done": 0, "testing": 0, "running": 0, "needs_you": 0, "ready": 0, "waiting": 0, "total": len(steps)}
	projects := []string{}
	served := make([]map[string]any, 0, len(steps))
	running := []map[string]any{}
	for _, x := range steps {
		progress[progressGroup[x.state]]++
		ns, _ := ticket.ParseNamespacedID(x.t.ID)
		if ns != rootNamespace && !slices.Contains(projects, ns) {
			projects = append(projects, ns)
		}
		waits, waitsOutside := []map[string]any{}, []map[string]any{}
		for i, dep := range qualifiedDeps(x.t) {
			var brings any
			if cargo := ticket.CargoFor(x.t, x.t.Deps[i]); cargo != "" {
				brings = cargo
			}
			if y := stepOf[dep]; y != nil {
				waits = append(waits, map[string]any{"step": y.id, "brings": brings})
				continue
			}
			d, ok := c.snap.Get(dep)
			if !ok {
				continue
			}
			dns, _ := ticket.ParseNamespacedID(d.ID)
			waitsOutside = append(waitsOutside, map[string]any{
				"id": d.ID, "title": d.Title, "project": dns, "status": string(d.Status), "brings": brings,
			})
			if !resolved(d) && !slices.Contains(outside, d.ID) {
				outside = append(outside, d.ID)
			}
		}
		unblocks := []string{}
		for _, y := range steps {
			if slices.Contains(qualifiedDeps(y.t), x.t.ID) {
				unblocks = append(unblocks, y.id)
			}
		}
		var run, machine, entry any
		how, commands := []string{}, []string{}
		if x.kind == kindCode {
			if x.run != nil {
				run = x.run.ID
			}
		} else {
			how, commands = append(how, x.t.How...), append(commands, x.t.Commands...)
			if m := strings.TrimSpace(x.t.Extra[machineField]); m != "" {
				machine = m
			}
		}
		if id, ok := stepEntry[x.id]; ok {
			entry = id
		}
		if x.state == stepRunning {
			running = append(running, runningRow(x.id, x.run))
		}
		served = append(served, map[string]any{
			"id": x.id, "ticket": x.t.ID, "project": ns, "title": x.t.Title, "kind": x.kind, "state": x.state,
			"since": x.since, "updated": formatTime(x.t.Updated), "run": run, "waits": waits,
			"waits_outside": waitsOutside, "unblocks": unblocks, "entry": entry, "finished_by": finishedBy(x),
			"how": how, "commands": commands, "machine": machine,
		})
	}

	// The Frontier card is tk's frontier for the epic narrowed to the book's
	// ready steps, in tk's order: one whose run is in flight or failed is not
	// ready. Finishing one lets start each step it is the last open wait of.
	cards := []map[string]any{}
	for _, t := range frontier {
		x := stepOf[t.ID]
		if x == nil || x.state != stepReady {
			continue
		}
		lets := 0
		for _, y := range steps {
			if len(y.open) == 1 && y.open[0] == x.t.ID {
				lets++
			}
		}
		cards = append(cards, map[string]any{"step": x.id, "unblocks": lets})
	}

	// What needs you is what the Inbox holds of the epic's tickets, placed or
	// not: each waiting on a person, needs input and failed first, then
	// newest first by when it started waiting, ties in the book's order.
	type inboxItem struct {
		id, since string
		rank      int
	}
	var waiting []inboxItem
	hold := func(x *bookStep) {
		since, ok := inboxSince(x)
		if !ok {
			return
		}
		rank := 2
		switch x.state {
		case stepNeedsInput:
			rank = 0
		case stepFailed:
			rank = 1
		}
		waiting = append(waiting, inboxItem{id: x.t.ID, since: since, rank: rank})
	}
	for _, x := range steps {
		hold(x)
	}
	var notPlaced []map[string]any
	for _, t := range children {
		if stepOf[t.ID] != nil {
			continue
		}
		ns, _ := ticket.ParseNamespacedID(t.ID)
		notPlaced = append(notPlaced, map[string]any{"id": t.ID, "title": t.Title, "project": ns, "status": string(t.Status)})
		hold(read("", t))
	}
	slices.SortStableFunc(waiting, func(a, b inboxItem) int {
		if a.rank != b.rank {
			return a.rank - b.rank
		}
		return strings.Compare(b.since, a.since)
	})
	needsYou := []string{}
	for _, x := range waiting {
		needsYou = append(needsYou, x.id)
	}
	if notPlaced == nil {
		notPlaced = []map[string]any{}
	}

	return map[string]any{
		"epic": epic.ID, "name": name, "blurb": blurb, "projects": projects, "progress": progress,
		"needs_you": needsYou, "reading": reading, "phases": phases, "steps": served, "running": running,
		"frontier": cards, "not_placed": notPlaced, "observed": observed, "exit_criteria": exitCriteria,
	}, outside
}

// waitsOn is, for each open book, the other open books owning an unfinished
// ticket one of its steps waits on, by epic.
func waitsOn(c *catalog, books map[string]*openBook) {
	owner := map[string]string{}
	for epic := range books {
		for _, t := range c.snap.Children(epic) {
			owner[t.ID] = epic
		}
	}
	for epic, b := range books {
		on := []string{}
		for _, id := range b.outside {
			if o := owner[id]; o != "" && o != epic && !slices.Contains(on, o) {
				on = append(on, o)
			}
		}
		slices.Sort(on)
		b.page["waits_on"] = on
	}
}

// pageDigest is the page as joined, before its revision and read_at are set,
// less when each running step's run last reported, which moves with no change
// in what the book is joined from.
func pageDigest(page map[string]any) map[string]any {
	digest := maps.Clone(page)
	running := []map[string]any{}
	for _, r := range page["running"].([]map[string]any) {
		running = append(running, map[string]any{"step": r["step"], "stage": r["stage"]})
	}
	digest["running"] = running
	return digest
}

// handleBooks lists every open book by epic (§5.9).
func (s *Service) handleBooks(w http.ResponseWriter) {
	v, err := s.readCatalogView()
	if err != nil {
		s.catalogError(w, err)
		return
	}
	books := []map[string]any{}
	for _, epic := range slices.Sorted(maps.Keys(v.books)) {
		b := v.books[epic]
		books = append(books, map[string]any{
			"epic": epic, "name": b.page["name"], "revision": b.revision, "progress": b.page["progress"],
			"needs_you": len(b.page["needs_you"].([]string)), "waits_on": b.page["waits_on"],
		})
	}
	s.read(w, v.asOf, map[string]any{"books": books})
}

// handleBook is one open book (§5.9), its epic in any namespace, Root's
// included.
func (s *Service) handleBook(w http.ResponseWriter, project, slug string) {
	epic := project + "/" + slug
	v, err := s.readCatalogView()
	if err != nil {
		s.catalogError(w, err)
		return
	}
	b := v.books[epic]
	if b == nil {
		s.v2Error(w, http.StatusNotFound, "book_not_found", s.noBook(v.catalog, epic))
		return
	}
	s.read(w, v.asOf, map[string]any{"book": b.page})
}
