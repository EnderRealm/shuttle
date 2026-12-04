package weftremote

import (
	"bufio"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/config"
	"shuttle/internal/ledger"
	"shuttle/internal/observer"
	"shuttle/internal/weftfixtures"
)

const (
	folioItem  = "folio-agent-token"
	folioToken = "folio-agent-0123456789"
	// bookRevision is the Folio revision every published test book is at.
	bookRevision = "4012649b585b1410"
)

// bookHost is a newBookHost whose Folio is a stub serving each document
// published to it to the agent bearer and taking each live state pushed to
// it, with tk's lock and mutation log under the test's root.
type bookHost struct {
	*queueHost
	mu        sync.Mutex
	documents map[string][]byte
	// pushes are the live states PUT to Folio, in order, each with what the
	// stub answered: 200, or what answer returns where it is set.
	pushes []livePush
	answer func() int
}

// livePush is one PUT to an artifact's live state.
type livePush struct {
	path string
	book map[string]any
	code int
}

func newBookStudio(t *testing.T) *bookHost {
	t.Helper()
	h := newBookHost(t)
	t.Setenv("HOME", h.root)
	b := &bookHost{queueHost: h, documents: map[string][]byte{}}
	folio := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+folioToken {
			http.Error(w, `{"error":{"code":"unauthorized"}}`, http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/live") {
			var state struct {
				Book map[string]any `json:"book"`
			}
			if r.Header.Get("Content-Type") != "application/json" || json.NewDecoder(r.Body).Decode(&state) != nil || state.Book == nil {
				http.Error(w, `{"error":{"code":"invalid_request"}}`, http.StatusBadRequest)
				return
			}
			b.mu.Lock()
			answer := b.answer
			b.mu.Unlock()
			code := http.StatusOK
			if answer != nil {
				code = answer()
			}
			b.mu.Lock()
			b.pushes = append(b.pushes, livePush{path: r.URL.Path, book: state.Book, code: code})
			b.mu.Unlock()
			w.WriteHeader(code)
			return
		}
		b.mu.Lock()
		doc, ok := b.documents[r.URL.Path]
		b.mu.Unlock()
		if !ok {
			http.Error(w, `{"error":{"code":"not_found"}}`, http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Write(doc)
	}))
	t.Cleanup(folio.Close)
	h.cfg.Weft.Folio = config.Folio{Origin: folio.URL, KeychainItem: folioItem}
	h.service.folioClient = folio.Client()
	h.service.printPassword = func(item string) ([]byte, error) {
		if item != folioItem {
			return nil, fmt.Errorf("keychain item %q: not found", item)
		}
		return []byte(`password: "` + folioToken + `"` + "\n"), nil
	}
	return b
}

// publish writes the epic as a book at Folio's artifact and bookRevision, its
// document served there.
func (b *bookHost) publish(epic, artifact, title string, doc []byte) {
	b.t.Helper()
	project, slug, _ := strings.Cut(epic, "/")
	created := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	writeTicketIn(b.t, b.central, project, &ticket.Ticket{
		ID: slug, Status: ticket.StatusOpen, Type: ticket.TypeEpic, Priority: 1, Title: title,
		Extra:   map[string]string{bookArtifactField: artifact, bookRevisionField: bookRevision},
		Created: created, Updated: created,
	})
	b.mu.Lock()
	b.documents["/api/artifacts/"+artifact+"/revisions/"+bookRevision+"/book"] = doc
	b.mu.Unlock()
}

// bookDoc is a book/v1 document of the epic: a phase per list of tickets, its
// steps s1, s2, … in order across the phases.
func bookDoc(epic string, phases ...[]string) []byte {
	var served []map[string]any
	n := 0
	for i, tickets := range phases {
		var steps []map[string]any
		for _, id := range tickets {
			n++
			steps = append(steps, map[string]any{"id": fmt.Sprintf("s%d", n), "ticket": id})
		}
		served = append(served, map[string]any{"id": fmt.Sprintf("p%d", i+1), "name": fmt.Sprintf("Phase %d", i+1),
			"goal": fmt.Sprintf("Goal %d", i+1), "steps": steps})
	}
	doc, _ := json.Marshal(map[string]any{
		"schema": "book/v1", "epic": epic, "name": "Book", "title": "Book: " + epic, "blurb": "What the book is for.",
		"phases": served, "exit_criteria": []string{"Every step lands."},
	})
	return doc
}

// tick is one pass of the host watching tk.
func (b *bookHost) tick() {
	b.t.Helper()
	if _, err := b.service.syncCatalog(); err != nil {
		b.t.Fatal(err)
	}
}

// book is GET /v2/books/{epic}, held to book.json's shape.
func (b *bookHost) book(epic string) map[string]any {
	b.t.Helper()
	r := b.send(http.MethodGet, "/v2/books/"+epic, "", "")
	r.expect(b.t, http.StatusOK, "book.json")
	return r.body["book"].(map[string]any)
}

// books is GET /v2/books, held to books.json's shape.
func (b *bookHost) books() []any {
	b.t.Helper()
	r := b.send(http.MethodGet, "/v2/books", "", "")
	r.expect(b.t, http.StatusOK, "books.json")
	return r.body["books"].([]any)
}

// apply applies an action to the ticket through tk.
func (b *bookHost) apply(id string, transition ticket.Transition, edit ...func(*ticket.ActionRequest)) {
	b.t.Helper()
	req := ticket.ActionRequest{ID: id, ActionID: "test-" + string(transition), Note: "By the test.", Transition: transition}
	for _, e := range edit {
		e(&req)
	}
	if _, err := ticket.ApplyAction(ticket.NewMultiStore(filepath.Join(b.central, "tickets")), req); err != nil {
		b.t.Fatalf("%s %s: %v", transition, id, err)
	}
}

// land lands the ticket as a run's commit does.
func (b *bookHost) land(id string) {
	b.apply(id, ticket.TransitionLand, func(r *ticket.ActionRequest) { r.Commit = strings.Repeat("a1", 20) })
}

// runTo launches the ticket in mode and waits for its run to reach what the
// mode leaves it in.
func (b *bookHost) runTo(id, mode string) string {
	b.t.Helper()
	b.mode(id, mode)
	run := entryOf(b.launch(id, "launch-"+id))["run_id"].(string)
	switch mode {
	case "hold":
		b.waitPhase(run, ledger.WeftPhaseRunning)
	case "park":
		b.waitPhase(run, ledger.WeftPhaseParked)
	default:
		b.waitReaped(run)
	}
	return run
}

func stepsOf(book map[string]any) map[string]map[string]any {
	steps := map[string]map[string]any{}
	for _, s := range book["steps"].([]any) {
		steps[s.(map[string]any)["ticket"].(string)] = s.(map[string]any)
	}
	return steps
}

func generic(c *ticket.Ticket) { c.WorkflowKind = ticket.WorkflowGeneric }

func waitingOn(event string) func(*ticket.Ticket) {
	return func(c *ticket.Ticket) {
		c.WorkflowKind = ticket.WorkflowGeneric
		c.Extra = map[string]string{ticket.WaitingOnField: event}
	}
}

func dependsOn(dep, brings string) func(*ticket.Ticket) {
	return func(c *ticket.Ticket) {
		c.Deps = append(c.Deps, dep)
		if brings != "" {
			c.DepCargo = map[string]string{dep: brings}
		}
	}
}

// Every state of §5.9's table is the one tk's rows and the run ledger's give
// a step: a run parked, in flight or failed, a status, the observer's reopen
// and finish, a person's mark, tk's frontier and an open dependency.
func TestBookProjectionStepStates(t *testing.T) {
	b := newBookStudio(t)
	type want struct{ kind, state, finishedBy string }
	cases := map[string]want{
		"weft/landed-0002":   {kindCode, stepDone, "run"},
		"warp/dies-0003":     {kindCode, stepFailed, ""},
		"ticket/parks-0004":  {kindCode, stepNeedsInput, ""},
		"loom/holds-0005":    {kindCode, stepRunning, ""},
		"weft/testing-0006":  {kindCode, stepTesting, ""},
		"weft/reopened-0007": {kindCode, stepReopened, ""},
		"weft/ready-0008":    {kindCode, stepReady, ""},
		"weft/waits-0009":    {kindCode, stepWaiting, ""},
		"weft/groomed-0010":  {kindCode, stepBacklog, ""},
		"weft/by-hand-0011":  {kindByHand, stepForYou, ""},
		"weft/event-0012":    {kindEvent, stepOnEvent, ""},
		"weft/observed-0013": {kindEvent, stepDone, "observer"},
		"weft/marked-0014":   {kindByHand, stepDone, "person"},
	}
	order := slices.Sorted(maps.Keys(cases))
	for _, id := range order {
		b.child(id, ticket.StatusReady, 2)
	}
	b.child("weft/testing-0006", ticket.StatusTesting, 2)
	b.child("weft/waits-0009", ticket.StatusReady, 2, dependsOn("weft/ready-0008", "the ready step's output"))
	b.child("weft/groomed-0010", ticket.StatusBacklog, 2)
	b.child("weft/by-hand-0011", ticket.StatusReady, 2, generic, func(c *ticket.Ticket) {
		c.How, c.Commands, c.Extra = []string{"Restart it."}, []string{"launchctl kickstart -k gui/501/x"}, map[string]string{machineField: "MacBook"}
	})
	b.child("weft/event-0012", ticket.StatusBacklog, 2, waitingOn("harness/shuttle/build-everywhere"))
	b.child("weft/observed-0013", ticket.StatusBacklog, 2, waitingOn("harness/shuttle/installed"))
	b.child("weft/marked-0014", ticket.StatusReady, 2, generic)
	b.publish(bookEpic, "839fa46734d042f9", "Book", bookDoc(bookEpic, order[:7], order[7:]))

	b.land("weft/landed-0002")
	b.land("weft/reopened-0007")
	b.apply("weft/reopened-0007", ticket.TransitionReopen, func(r *ticket.ActionRequest) { r.ActionID = observer.ReopenActionID })
	b.apply("weft/observed-0013", ticket.TransitionFinish, func(r *ticket.ActionRequest) { r.ActionID = observer.FinishActionID })
	b.apply("weft/marked-0014", ticket.TransitionMark, func(r *ticket.ActionRequest) { r.Mark = ticket.MarkDone })
	runs := map[string]string{
		"warp/dies-0003": b.runTo("warp/dies-0003", "die"), "ticket/parks-0004": b.runTo("ticket/parks-0004", "park"),
		"loom/holds-0005": b.runTo("loom/holds-0005", "hold"),
	}
	b.tick()

	book := b.book(bookEpic)
	steps := stepsOf(book)
	progress := map[string]float64{"done": 0, "testing": 0, "running": 0, "needs_you": 0, "ready": 0, "waiting": 0, "total": 0}
	for id, w := range cases {
		s := steps[id]
		var finishedBy any
		if w.finishedBy != "" {
			finishedBy = w.finishedBy
		}
		if s["kind"] != w.kind || s["state"] != w.state || s["finished_by"] != finishedBy {
			t.Errorf("%s: kind %v state %v finished_by %v, want %+v", id, s["kind"], s["state"], s["finished_by"], w)
		}
		if run, ok := runs[id]; ok && s["run"] != run {
			t.Errorf("%s: run %v, want %s", id, s["run"], run)
		}
		progress[progressGroup[w.state]]++
		progress["total"]++
	}
	if got := book["progress"]; !reflect.DeepEqual(got, toJSON(t, progress)) {
		t.Errorf("progress = %v, want %v", got, progress)
	}
	waits := steps["weft/waits-0009"]["waits"]
	if want := []any{map[string]any{"step": steps["weft/ready-0008"]["id"], "brings": "the ready step's output"}}; !reflect.DeepEqual(waits, want) {
		t.Errorf("waits = %v, want %v", waits, want)
	}
	byHand := steps["weft/by-hand-0011"]
	if !reflect.DeepEqual(byHand["how"], []any{"Restart it."}) || !reflect.DeepEqual(byHand["commands"], []any{"launchctl kickstart -k gui/501/x"}) ||
		byHand["machine"] != "MacBook" {
		t.Errorf("by hand = %v, want its how, commands and machine", byHand)
	}
	running := book["running"].([]any)
	if len(running) != 1 || running[0].(map[string]any)["step"] != steps["loom/holds-0005"]["id"] {
		t.Errorf("running = %v, want loom/holds-0005's step alone", running)
	}
	if frontier := book["frontier"].([]any); len(frontier) != 1 || frontier[0].(map[string]any)["step"] != steps["weft/ready-0008"]["id"] {
		t.Errorf("frontier = %v, want weft/ready-0008's step alone", frontier)
	}
	phases := book["phases"].([]any)
	if first := phases[0].(map[string]any); first["state"] != "active" || first["done"] != float64(1) || first["total"] != float64(7) {
		t.Errorf("first phase = %v, want 1 of 7 done and active", first)
	}

	// The running run reporting is its last event, which moves no revision.
	seq, err := b.store.WeftAsOf()
	if err != nil {
		t.Fatal(err)
	}
	if err := b.store.RecordWeftLiveness(runs["loom/holds-0005"], ledger.WeftLiveness{
		WeftAttempt: ledger.WeftAttempt{Segment: 1, Stage: "work", Occurrence: 1, Attempt: 1},
		LastEventAt: "2026-10-11T12:05:00.000Z", ObservedAt: "2026-10-11T12:05:01.000Z",
	}); err != nil {
		t.Fatal(err)
	}
	b.tick()
	if events := b.bookEvents(seq); len(events) != 0 {
		t.Errorf("a liveness report wrote %v", events)
	}
	running = b.book(bookEpic)["running"].([]any)
	if last := running[0].(map[string]any)["last_event_at"]; last != "2026-10-11T12:05:00.000Z" {
		t.Errorf("running last_event_at = %v, want the liveness report's", last)
	}
}

func toJSON(t *testing.T, v any) any {
	t.Helper()
	doc, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return decode(t, doc)
}

// warpBook is the book of warp's book/v1 fixture: its document published,
// its tk rows written with the waits, cargo, kinds and the observer's reopen
// and finish that weft's book.json shows of them, and that book.json, which
// warp's state.json copies.
func (b *bookHost) warpBook() map[string]any {
	b.t.Helper()
	dir := weftfixtures.BookDir(b.t, ".")
	document, err := os.ReadFile(filepath.Join(dir, "book.json"))
	if err != nil {
		b.t.Fatal(err)
	}
	var expected struct {
		Book map[string]any `json:"book"`
	}
	fixtureJSON(b.t, "book.json", &expected)
	book := expected.Book
	stepTicket := map[string]string{}
	shown := map[string]map[string]any{}
	for _, s := range book["steps"].([]any) {
		s := s.(map[string]any)
		stepTicket[s["id"].(string)] = s["ticket"].(string)
		shown[s["ticket"].(string)] = s
	}
	rows, err := os.Open(filepath.Join(dir, "tickets.jsonl"))
	if err != nil {
		b.t.Fatal(err)
	}
	defer rows.Close()
	epic := book["epic"].(string)
	var finish, reopen []string
	scanner := bufio.NewScanner(rows)
	for scanner.Scan() {
		var row struct {
			ID, Type, Status, Parent, Title string
			WorkflowKind                    ticket.WorkflowKind `json:"workflow_kind"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &row); err != nil {
			b.t.Fatal(err)
		}
		if row.ID == epic {
			b.publish(epic, "9b2e4c1a7d3f5e60", row.Title, document)
			continue
		}
		project, slug, _ := strings.Cut(row.ID, "/")
		created := time.Date(2026, 10, 2, 8, 0, 0, 0, time.UTC)
		tk := &ticket.Ticket{ID: slug, Status: ticket.Status(row.Status), Type: ticket.TicketType(row.Type), Priority: 2,
			Parent: row.Parent, Title: row.Title, WorkflowKind: row.WorkflowKind, Created: created, Updated: created}
		if row.WorkflowKind != ticket.WorkflowGeneric {
			tk.Body = criterionBody
		}
		if s := shown[row.ID]; s != nil {
			cargo := func(dep string, brings any) {
				tk.Deps = append(tk.Deps, dep)
				if brings != nil {
					if tk.DepCargo == nil {
						tk.DepCargo = map[string]string{}
					}
					tk.DepCargo[dep] = brings.(string)
				}
			}
			for _, w := range s["waits"].([]any) {
				w := w.(map[string]any)
				cargo(stepTicket[w["step"].(string)], w["brings"])
			}
			for _, o := range s["waits_outside"].([]any) {
				o := o.(map[string]any)
				cargo(o["id"].(string), o["brings"])
			}
			for _, line := range s["how"].([]any) {
				tk.How = append(tk.How, line.(string))
			}
			for _, line := range s["commands"].([]any) {
				tk.Commands = append(tk.Commands, line.(string))
			}
			if machine, ok := s["machine"].(string); ok {
				tk.Extra = map[string]string{machineField: machine}
			}
			if s["kind"] == kindEvent {
				tk.Extra = map[string]string{ticket.WaitingOnField: s["entry"].(string)}
				if s["state"] == stepDone {
					tk.Status = ticket.StatusReady
					finish = append(finish, row.ID)
				}
			}
			if s["state"] == stepReopened {
				tk.Status = ticket.StatusDone
				reopen = append(reopen, row.ID)
			}
		}
		writeTicketIn(b.t, b.central, project, tk)
	}
	if err := scanner.Err(); err != nil {
		b.t.Fatal(err)
	}
	for _, id := range finish {
		b.apply(id, ticket.TransitionFinish, func(r *ticket.ActionRequest) { r.ActionID = observer.FinishActionID })
	}
	for _, id := range reopen {
		b.apply(id, ticket.TransitionReopen, func(r *ticket.ActionRequest) { r.ActionID = observer.ReopenActionID })
	}
	b.tick()
	return book
}

// A book's steps are its epic's children in every project, served in the
// document's phases and order, each with its project, title, kind, waits and
// what it unblocks, as weft's book.json reads them for warp's document and tk
// rows; each step whose state no run gives has the state book.json shows.
func TestBookProjectionSpansRepositories(t *testing.T) {
	b := newBookStudio(t)
	expected := b.warpBook()
	got := b.book(expected["epic"].(string))
	if !reflect.DeepEqual(got["projects"], expected["projects"]) {
		t.Errorf("projects = %v, want %v", got["projects"], expected["projects"])
	}
	for _, key := range []string{"name", "blurb", "epic"} {
		if got[key] != expected[key] {
			t.Errorf("%s = %v, want %v", key, got[key], expected[key])
		}
	}
	phases, want := got["phases"].([]any), expected["phases"].([]any)
	if len(phases) != len(want) {
		t.Fatalf("phases = %v, want %v", phases, want)
	}
	for i := range want {
		p, w := phases[i].(map[string]any), want[i].(map[string]any)
		if p["name"] != w["name"] || p["goal"] != w["goal"] || p["total"] != w["total"] || !reflect.DeepEqual(p["steps"], w["steps"]) {
			t.Errorf("phase %d = %v, want %v", i, p, w)
		}
	}
	steps, wantSteps := got["steps"].([]any), expected["steps"].([]any)
	if len(steps) != len(wantSteps) {
		t.Fatalf("%d steps, want %d", len(steps), len(wantSteps))
	}
	byRun := []string{stepRunning, stepNeedsInput, stepFailed}
	for i := range wantSteps {
		s, w := steps[i].(map[string]any), wantSteps[i].(map[string]any)
		for _, key := range []string{"id", "ticket", "project", "title", "kind", "waits", "waits_outside", "unblocks", "how", "commands", "machine"} {
			if !reflect.DeepEqual(s[key], w[key]) {
				t.Errorf("%s %s = %v, want %v", w["id"], key, s[key], w[key])
			}
		}
		if !slices.Contains(byRun, w["state"].(string)) && s["state"] != w["state"] {
			t.Errorf("%s state = %v, want %v", w["id"], s["state"], w["state"])
		}
	}
}

// A child of the epic the document does not place is served as not yet
// placed, as is every child of a book whose document the host cannot read,
// with the reason named once in the host's log.
func TestBookNotYetPlaced(t *testing.T) {
	b := newBookStudio(t)
	expected := b.warpBook()
	epic := expected["epic"].(string)
	byID := func(rows any) []any {
		sorted := slices.Clone(rows.([]any))
		slices.SortFunc(sorted, func(a, b any) int {
			return strings.Compare(a.(map[string]any)["id"].(string), b.(map[string]any)["id"].(string))
		})
		return sorted
	}
	if got := b.book(epic)["not_placed"]; !reflect.DeepEqual(byID(got), byID(expected["not_placed"])) {
		t.Fatalf("not_placed = %v, want %v", got, expected["not_placed"])
	}

	// A ticket joining the epic after the book was written.
	b.child("weft/joined-0020", ticket.StatusBacklog, 2, func(c *ticket.Ticket) { c.Parent = epic })
	b.tick()
	joined := map[string]any{"id": "weft/joined-0020", "title": "Step joined-0020", "project": "weft", "status": "backlog"}
	if notPlaced := b.book(epic)["not_placed"].([]any); !slices.ContainsFunc(notPlaced, func(row any) bool { return reflect.DeepEqual(row, joined) }) {
		t.Fatalf("not_placed = %v, want weft/joined-0020 among them", notPlaced)
	}

	// A book whose document Folio does not hold.
	b.child("loom/unread-0021", ticket.StatusReady, 2)
	b.publish(bookEpic, "0000000000000404", "Unread", nil)
	b.mu.Lock()
	b.documents = map[string][]byte{}
	b.mu.Unlock()
	b.tick()
	b.tick()
	unread := b.book(bookEpic)
	if len(unread["steps"].([]any)) != 0 || len(unread["phases"].([]any)) != 0 ||
		!reflect.DeepEqual(unread["not_placed"], []any{map[string]any{"id": "loom/unread-0021", "title": "Step unread-0021", "project": "loom", "status": "ready"}}) {
		t.Fatalf("book with no document = %v", unread)
	}
	notFound := fmt.Sprintf("%s (Folio artifact 0000000000000404, revision %s) is served with no document, its tickets not yet placed: GET ", bookEpic, bookRevision)
	if n := strings.Count(b.logs.String(), notFound); n != 1 {
		t.Fatalf("logged the unread document %d times, want once:\n%s", n, b.logs.String())
	}

	// A host that reads no document at all.
	u := newBookStudio(t)
	u.cfg.Weft.Folio = config.Folio{}
	expected = u.warpBook()
	u.tick()
	book := u.book(epic)
	if len(book["steps"].([]any)) != 0 || len(book["phases"].([]any)) != 0 || len(book["not_placed"].([]any)) != 20 {
		t.Fatalf("book with weft.folio unset = %v, want its 20 children not placed", book)
	}
	unset := epic + " (Folio artifact 9b2e4c1a7d3f5e60, revision " + bookRevision +
		") is served with no document, its tickets not yet placed: weft.folio is not set, so no book document is read"
	if n := strings.Count(u.logs.String(), unset); n != 1 {
		t.Fatalf("logged weft.folio unset %d times, want once:\n%s", n, u.logs.String())
	}
}

// The book's frontier is tk's frontier with the epic as parent, in tk's
// order — the epic preview's — narrowed to its ready steps, each with how
// many steps finishing it lets start.
func TestBookFrontierInTkOrderWithUnblocks(t *testing.T) {
	b := newBookStudio(t)
	b.child("weft/first-0002", ticket.StatusReady, 1)
	b.child("loom/second-0003", ticket.StatusReady, 2)
	b.child("ticket/third-0004", ticket.StatusReady, 3)
	b.child("warp/after-first-0005", ticket.StatusReady, 2, dependsOn("weft/first-0002", ""))
	b.child("warp/after-both-0006", ticket.StatusReady, 2, dependsOn("weft/first-0002", ""), dependsOn("loom/second-0003", ""))
	b.child("weft/by-hand-0007", ticket.StatusReady, 1, generic, dependsOn("loom/second-0003", ""))
	b.child("loom/unplaced-0008", ticket.StatusReady, 1)
	b.publish(bookEpic, "839fa46734d042f9", "Book", bookDoc(bookEpic,
		[]string{"ticket/third-0004", "warp/after-both-0006", "loom/second-0003"},
		[]string{"warp/after-first-0005", "weft/by-hand-0007", "weft/first-0002"}))
	b.tick()

	book := b.book(bookEpic)
	steps := stepsOf(book)
	var order []any
	for _, id := range frontierIDs(b.bookFrontier(bookEpic)) {
		if s := steps[id.(string)]; s != nil {
			order = append(order, s["id"])
		}
	}
	var cards, unblocks []any
	for _, f := range book["frontier"].([]any) {
		cards = append(cards, f.(map[string]any)["step"])
		unblocks = append(unblocks, f.(map[string]any)["unblocks"])
	}
	first, second, third := steps["weft/first-0002"]["id"], steps["loom/second-0003"]["id"], steps["ticket/third-0004"]["id"]
	if want := []any{first, second, third}; !reflect.DeepEqual(cards, want) || !reflect.DeepEqual(cards, order) {
		t.Fatalf("frontier = %v, want %v, the preview's order %v", cards, want, order)
	}
	// first is after-first's last open wait; second is by-hand's; after-both
	// waits on both.
	if want := []any{float64(1), float64(1), float64(0)}; !reflect.DeepEqual(unblocks, want) {
		t.Fatalf("unblocks = %v, want %v", unblocks, want)
	}
	if got := steps["weft/first-0002"]["unblocks"]; !reflect.DeepEqual(got, []any{steps["warp/after-both-0006"]["id"], steps["warp/after-first-0005"]["id"]}) {
		t.Fatalf("first unblocks %v, want after-both then after-first, the book's order", got)
	}
}

// What needs you is exactly what the Inbox holds of the epic's tickets: each
// step for you, needing input, failed, in testing or reopened, and each
// ticket not yet placed that waits on a person; needs input and failed
// first, then newest first by when each started waiting.
func TestBookNeedsYouMatchesInbox(t *testing.T) {
	b := newBookStudio(t)
	older := func(hours int) func(*ticket.Ticket) {
		return func(c *ticket.Ticket) { c.Updated = time.Date(2026, 10, 2, hours, 0, 0, 0, time.UTC) }
	}
	b.child("ticket/parks-0002", ticket.StatusReady, 2)
	b.child("warp/dies-0003", ticket.StatusReady, 2)
	b.child("weft/testing-0004", ticket.StatusTesting, 2, older(9))
	b.child("weft/reopened-0005", ticket.StatusReady, 2)
	b.child("weft/by-hand-0006", ticket.StatusReady, 2, generic, older(11))
	b.child("weft/ready-0007", ticket.StatusReady, 2)
	b.child("weft/groomed-0008", ticket.StatusBacklog, 2)
	b.child("weft/event-0009", ticket.StatusBacklog, 2, waitingOn("harness/shuttle/build-everywhere"))
	b.child("weft/waits-0010", ticket.StatusReady, 2, generic, dependsOn("weft/ready-0007", ""))
	b.child("loom/unplaced-testing-0011", ticket.StatusTesting, 2, older(10))
	b.child("loom/unplaced-backlog-0012", ticket.StatusBacklog, 2)
	finding, err := ticket.CreateDiscovery(ticket.NewMultiStore(filepath.Join(b.central, "tickets")), ticket.DiscoveryRequest{
		FindingKey: "finding-1",
		Ticket: &ticket.Ticket{ID: "weft/finding-0013", Title: "A finding", Status: ticket.StatusBacklog, Type: ticket.TypeBug, Priority: 2,
			Parent: bookEpic, Body: criterionBody},
	})
	if err != nil {
		t.Fatal(err)
	}
	// A finding a later revision of the document placed is still the Inbox's.
	placedFinding, err := ticket.CreateDiscovery(ticket.NewMultiStore(filepath.Join(b.central, "tickets")), ticket.DiscoveryRequest{
		FindingKey: "finding-2",
		Ticket: &ticket.Ticket{ID: "weft/placed-finding-0014", Title: "A placed finding", Status: ticket.StatusBacklog, Type: ticket.TypeBug,
			Priority: 2, Parent: bookEpic, Body: criterionBody},
	})
	if err != nil {
		t.Fatal(err)
	}
	b.publish(bookEpic, "839fa46734d042f9", "Book", bookDoc(bookEpic, []string{
		"ticket/parks-0002", "warp/dies-0003", "weft/testing-0004", "weft/reopened-0005", "weft/by-hand-0006",
		"weft/ready-0007", "weft/groomed-0008", "weft/event-0009", "weft/waits-0010", placedFinding.Ticket.ID}))
	b.land("weft/reopened-0005")
	b.apply("weft/reopened-0005", ticket.TransitionReopen, func(r *ticket.ActionRequest) { r.ActionID = observer.ReopenActionID })
	b.runTo("warp/dies-0003", "die")
	b.runTo("ticket/parks-0002", "park")
	b.tick()

	book := b.book(bookEpic)
	needsYou := book["needs_you"].([]any)
	if len(needsYou) < 2 || needsYou[0] != "ticket/parks-0002" || needsYou[1] != "warp/dies-0003" {
		t.Fatalf("needs_you = %v, want the parked and the failed first", needsYou)
	}
	rest := slices.Sorted(func(yield func(string) bool) {
		for _, id := range needsYou[2:] {
			if !yield(id.(string)) {
				return
			}
		}
	})
	if want := []string{"loom/unplaced-testing-0011", finding.Ticket.ID, placedFinding.Ticket.ID, "weft/by-hand-0006", "weft/reopened-0005",
		"weft/testing-0004"}; !slices.Equal(rest,
		slices.Sorted(slices.Values(want))) {
		t.Fatalf("needs_you after the blocked = %v, want %v", needsYou[2:], want)
	}
	// Newest first by when each started waiting: the reopen and the findings
	// are today's, then by-hand at 11, the unplaced test at 10, the test at 9.
	if tail := needsYou[len(needsYou)-3:]; !reflect.DeepEqual(tail, []any{"weft/by-hand-0006", "loom/unplaced-testing-0011", "weft/testing-0004"}) {
		t.Fatalf("needs_you = %v, want by-hand, the unplaced test, then the test last", needsYou)
	}
	if p := book["progress"].(map[string]any); p["needs_you"] != float64(4) || p["testing"] != float64(1) {
		t.Fatalf("progress = %v, want 4 steps needing you beside 1 in testing", p)
	}
	listed := b.books()
	if len(listed) != 1 || listed[0].(map[string]any)["needs_you"] != float64(len(needsYou)) {
		t.Fatalf("books = %v, want needs_you %d", listed, len(needsYou))
	}
}

// bookEvents are the book events written after seq.
func (b *bookHost) bookEvents(seq int64) []map[string]any {
	b.t.Helper()
	events, err := b.store.WeftEventsAfter(seq)
	if err != nil {
		b.t.Fatal(err)
	}
	var books []map[string]any
	for _, e := range events {
		if e.Type == "book" {
			books = append(books, decode(b.t, []byte(e.Payload)).(map[string]any))
		}
	}
	return books
}

// A change to a step's state appends one book event at the book's new
// revision — a person's mark through the host, or an edit in tk the watch
// reads — and a tick with no change appends none.
func TestBookEventOnStepChange(t *testing.T) {
	b := newBookStudio(t)
	b.child("weft/by-hand-0002", ticket.StatusReady, 2, generic)
	b.child("loom/coding-0003", ticket.StatusReady, 2)
	b.publish(bookEpic, "839fa46734d042f9", "Book", bookDoc(bookEpic, []string{"weft/by-hand-0002", "loom/coding-0003"}))
	b.tick()
	shape := learn(fixtureEvents(t, "events-book.sse")["book"]...)

	seq, err := b.store.WeftAsOf()
	if err != nil {
		t.Fatal(err)
	}
	b.tick()
	if events := b.bookEvents(seq); len(events) != 0 {
		t.Fatalf("a tick with no change wrote %v", events)
	}

	updated := b.catalogRow("weft/by-hand-0002")["updated"]
	marked := b.send(http.MethodPost, "/v2/tickets/weft/by-hand-0002/mark", "mark-done", markBody("done", "Restarted.", updated))
	marked.expect(t, http.StatusOK, "")
	events := b.bookEvents(seq)
	book := b.book(bookEpic)
	if len(events) != 1 || events[0]["epic"] != bookEpic || events[0]["revision"] != book["revision"] {
		t.Fatalf("after the mark: %v, want one book event at revision %v", events, book["revision"])
	}
	shape.check(t, "book", events[0])
	if stepsOf(book)["weft/by-hand-0002"]["state"] != stepDone {
		t.Fatalf("marked step = %v", stepsOf(book)["weft/by-hand-0002"])
	}

	seq = int64(events[0]["seq"].(float64))
	b.tick()
	if events := b.bookEvents(seq); len(events) != 0 {
		t.Fatalf("a tick after the mark wrote %v", events)
	}
	b.child("loom/coding-0003", ticket.StatusBacklog, 2)
	b.tick()
	b.tick()
	events = b.bookEvents(seq)
	if len(events) != 1 || events[0]["revision"] != book["revision"].(float64)+1 {
		t.Fatalf("after tk's edit: %v, want one book event at revision %v", events, book["revision"].(float64)+1)
	}
	if got := stepsOf(b.book(bookEpic))["loom/coding-0003"]["state"]; got != stepBacklog {
		t.Fatalf("edited step state = %v", got)
	}
}

// A step waiting on a ticket of another epic carries that ticket's id,
// title, project, status and what it brings, outside the book, as weft's
// book.json shows s9's for warp's document and tk rows.
func TestBookStepOutsideDependency(t *testing.T) {
	b := newBookStudio(t)
	expected := b.warpBook()
	shown := stepsOf(expected)
	steps := stepsOf(b.book(expected["epic"].(string)))
	outside := 0
	for id, w := range shown {
		if got := steps[id]["waits_outside"]; !reflect.DeepEqual(got, w["waits_outside"]) {
			t.Errorf("%s waits_outside = %v, want %v", id, got, w["waits_outside"])
		}
		outside += len(w["waits_outside"].([]any))
	}
	if outside == 0 {
		t.Fatal("book.json shows no step waiting outside its book")
	}

	// The outside ticket moving moves the step that waits on it.
	b.ticket("ticket/release-tk-8-14-0f1e", ticket.StatusDone, 2)
	b.tick()
	o := stepsOf(b.book(expected["epic"].(string)))["warp/work-lands-tk-f7a7"]["waits_outside"].([]any)[0].(map[string]any)
	if o["status"] != "done" || o["id"] != "ticket/release-tk-8-14-0f1e" || o["project"] != "ticket" {
		t.Fatalf("outside wait after its ticket finished = %v", o)
	}
}

// The open books are listed by epic, each naming the other open books that
// own an unfinished ticket one of its steps waits on; a finished one, one
// outside any book and the book's own, placed or not, are not named. An epic that is no open
// book is book_not_found.
func TestBookListWaitsOnOtherBooks(t *testing.T) {
	b := newBookStudio(t)
	other, third := "loom/other-0010", "ticket/third-0020"
	b.child("weft/waits-0002", ticket.StatusReady, 2, dependsOn("loom/other-step-0011", ""),
		dependsOn("warp/third-done-0021", ""), dependsOn("weft/no-book-0030", ""), dependsOn("weft/sibling-0003", ""),
		dependsOn("weft/unplaced-0004", ""))
	b.child("weft/sibling-0003", ticket.StatusReady, 2)
	b.child("weft/unplaced-0004", ticket.StatusReady, 2)
	b.child("loom/other-step-0011", ticket.StatusReady, 2, func(c *ticket.Ticket) { c.Parent = other },
		dependsOn("weft/sibling-0003", ""))
	b.child("warp/third-done-0021", ticket.StatusDone, 2, func(c *ticket.Ticket) { c.Parent = third })
	b.child("warp/third-open-0022", ticket.StatusReady, 2, func(c *ticket.Ticket) { c.Parent = third })
	b.ticket("weft/no-book-0030", ticket.StatusReady, 2)
	b.publish(bookEpic, "839fa46734d042f9", "Book", bookDoc(bookEpic, []string{"weft/waits-0002", "weft/sibling-0003"}))
	b.publish(other, "1111111111111111", "Other", bookDoc(other, []string{"loom/other-step-0011"}))
	b.publish(third, "2222222222222222", "Third", bookDoc(third, []string{"warp/third-done-0021", "warp/third-open-0022"}))
	b.tick()

	listed := b.books()
	var epics []any
	waits := map[any]any{}
	for _, l := range listed {
		l := l.(map[string]any)
		epics = append(epics, l["epic"])
		waits[l["epic"]] = l["waits_on"]
	}
	if want := []any{other, third, bookEpic}; !reflect.DeepEqual(epics, want) {
		t.Fatalf("books = %v, want %v by epic", epics, want)
	}
	for epic, want := range map[string][]any{bookEpic: {other}, other: {bookEpic}, third: {}} {
		if !reflect.DeepEqual(waits[epic], want) {
			t.Errorf("%s waits_on = %v, want %v", epic, waits[epic], want)
		}
		if got := b.book(epic)["waits_on"]; !reflect.DeepEqual(got, want) {
			t.Errorf("GET %s waits_on = %v, want %v", epic, got, want)
		}
	}

	b.child("loom/other-step-0011", ticket.StatusDone, 2, func(c *ticket.Ticket) { c.Parent = other })
	b.tick()
	if got := b.book(bookEpic)["waits_on"]; !reflect.DeepEqual(got, []any{}) {
		t.Fatalf("waits_on once the other book's step is done = %v", got)
	}

	var notFound struct {
		Error struct{ Message string } `json:"error"`
	}
	fixtureJSON(t, "error-book-not-found.json", &notFound)
	b.epic("weft/example-done-epic-4b1a", "839fa46734d042f9")
	b.child("loom/done-0040", ticket.StatusDone, 2, func(c *ticket.Ticket) { c.Parent = "weft/example-done-epic-4b1a" })
	if message := b.send(http.MethodGet, "/v2/books/weft/example-done-epic-4b1a", "", "").
		refused(t, http.StatusNotFound, "book_not_found"); message != notFound.Error.Message {
		t.Fatalf("book_not_found = %q, want %q", message, notFound.Error.Message)
	}
}

// summaries is the ticket's summary as the project's listing serves it and as
// its detail does.
func (s *studio) summaries(id string) map[string]map[string]any {
	s.t.Helper()
	project, _, _ := strings.Cut(id, "/")
	served := map[string]map[string]any{"detail": s.get("/v2/tickets/" + id)["ticket"].(map[string]any)}
	for _, row := range s.get("/v2/tickets?project=" + project)["tickets"].([]any) {
		if row.(map[string]any)["id"] == id {
			served["listing"] = row.(map[string]any)
		}
	}
	if served["listing"] == nil {
		s.t.Fatalf("%s is not in the listing", id)
	}
	return served
}

// writeKind writes a ticket of the kind and type under weft, with the how,
// commands and machine given as tk holds them.
func (s *studio) writeKind(slug string, status ticket.Status, typ ticket.TicketType, kind ticket.WorkflowKind, how, commands []string, machine string) string {
	s.t.Helper()
	created := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	tk := &ticket.Ticket{
		ID: slug, Status: status, Type: typ, Priority: 2, Title: slug, Body: criterionBody,
		WorkflowKind: kind, How: how, Commands: commands, Created: created, Updated: created,
	}
	if machine != "" {
		tk.Extra = map[string]string{machineField: machine}
	}
	writeTicketIn(s.t, s.central, "weft", tk)
	return "weft/" + slug
}

func TestTicketSummaryCarriesGenericFields(t *testing.T) {
	s := newStudio(t)
	how := []string{"Quit every Claude Code session on the MacBook.", "Check that both report 8.13.0."}
	commands := []string{
		`launchctl kickstart -k "gui/$(id -u)/com.ticket.watch"`,
		`pkill -f "tk serve --mcp" || true`,
		`tk version && launchctl print "gui/$(id -u)/com.ticket.watch" | grep -E "state|program" > /dev/null; echo 'done'`,
	}
	full := s.writeKind("restart-watcher-0001", ticket.StatusReady, ticket.TypeFeature, ticket.WorkflowGeneric, how, commands, "MacBook")
	bare := s.writeKind("install-tk-0002", ticket.StatusReady, ticket.TypeFeature, ticket.WorkflowGeneric, nil, nil, "")

	for id, want := range map[string]map[string]any{
		full: {"workflow_kind": "generic", "how": []any{how[0], how[1]}, "commands": []any{commands[0], commands[1], commands[2]}, "machine": "MacBook", "observer": nil},
		bare: {"workflow_kind": "generic", "how": []any{}, "commands": []any{}, "machine": nil, "observer": nil},
	} {
		for where, summary := range s.summaries(id) {
			for key, value := range want {
				if got, ok := summary[key]; !ok || !reflect.DeepEqual(got, value) {
					t.Errorf("%s %s.%s = %#v (present %v), want %#v", where, id, key, got, ok, value)
				}
			}
		}
	}
}

func TestCodingTicketSummaryCarriesEmptyGenericFields(t *testing.T) {
	s := newStudio(t)
	ids := []string{
		// Absent reads as coding; one written coding reads the same.
		s.writeKind("unset-kind-0001", ticket.StatusReady, ticket.TypeFeature, "", nil, nil, ""),
		s.writeKind("coding-kind-0002", ticket.StatusDone, ticket.TypeBug, ticket.WorkflowCoding, nil, nil, ""),
		// An epic is a coding ticket whatever tk holds on it.
		s.writeKind("epic-0003", ticket.StatusOpen, ticket.TypeEpic, "", nil, nil, ""),
		s.writeKind("generic-epic-0004", ticket.StatusOpen, ticket.TypeEpic, ticket.WorkflowGeneric,
			[]string{"Do it by hand."}, []string{"echo held"}, "Studio"),
	}
	want := map[string]any{"workflow_kind": "coding", "how": []any{}, "commands": []any{}, "machine": nil, "observer": nil}
	for _, id := range ids {
		for where, summary := range s.summaries(id) {
			for key, value := range want {
				if got, ok := summary[key]; !ok || !reflect.DeepEqual(got, value) {
					t.Errorf("%s %s.%s = %#v (present %v), want %#v", where, id, key, got, ok, value)
				}
			}
		}
	}
	// Every summary carries observer, null until an observer's action fills it.
	for _, row := range s.get("/v2/tickets?project=weft")["tickets"].([]any) {
		if got, ok := row.(map[string]any)["observer"]; !ok || got != nil {
			t.Errorf("%s observer = %v (present %v), want null", row.(map[string]any)["id"], got, ok)
		}
	}
}

func TestGenericTicketIneligibleWithGenericReason(t *testing.T) {
	s := newStudio(t)
	generic := map[string]any{"code": "generic", "detail": "a generic ticket is worked by a person or an event, not by a run"}
	ready := s.writeKind("ready-generic-0001", ticket.StatusReady, ticket.TypeFeature, ticket.WorkflowGeneric, []string{"Restart it."}, nil, "")
	done := s.writeKind("done-generic-0002", ticket.StatusDone, ticket.TypeFeature, ticket.WorkflowGeneric, nil, nil, "")
	for id, want := range map[string][]any{
		ready: {generic},
		done:  {map[string]any{"code": "status", "detail": "done"}, generic},
	} {
		for where, summary := range s.summaries(id) {
			e := summary["eligibility"].(map[string]any)
			if e["state"] != "ineligible" || !reflect.DeepEqual(e["reasons"], want) {
				t.Errorf("%s %s eligibility = %v, want ineligible %v", where, id, e, want)
			}
		}
	}

	coding := []string{
		s.writeKind("ready-coding-0003", ticket.StatusReady, ticket.TypeFeature, ticket.WorkflowCoding, nil, nil, ""),
		s.writeKind("done-coding-0004", ticket.StatusDone, ticket.TypeFeature, "", nil, nil, ""),
		s.writeKind("generic-epic-0005", ticket.StatusOpen, ticket.TypeEpic, ticket.WorkflowGeneric, nil, nil, ""),
	}
	if e := s.summaries(coding[0])["listing"]["eligibility"].(map[string]any); e["state"] != "eligible" {
		t.Errorf("%s eligibility = %v, want eligible", coding[0], e)
	}
	for _, id := range coding {
		for where, summary := range s.summaries(id) {
			for _, r := range summary["eligibility"].(map[string]any)["reasons"].([]any) {
				if r.(map[string]any)["code"] == "generic" {
					t.Errorf("%s %s carries the generic reason: %v", where, id, summary["eligibility"])
				}
			}
		}
	}
}
