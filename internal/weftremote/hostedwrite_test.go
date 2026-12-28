package weftremote

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/ledger"
	"shuttle/internal/observer"
	"shuttle/internal/tkclient"
	"shuttle/internal/tkclient/tkservertest"
)

// writeHost is a host an operator writes tickets through, and where its tk
// store and config are.
type writeHost struct {
	*serviceFixture
	t                 *testing.T
	central, tkConfig string
}

func (h *writeHost) send(method, path, key, body string) response {
	h.t.Helper()
	rec := h.request(h.t, method, path, key, body)
	doc, _ := decode(h.t, rec.Body.Bytes()).(map[string]any)
	return response{code: rec.Code, replayed: rec.Header().Get("Idempotent-Replayed") == "true", body: doc, raw: rec.Body.String()}
}

func (h *writeHost) read(id string) map[string]any {
	h.t.Helper()
	r := h.send(http.MethodGet, "/v2/tickets/"+id, "", "")
	r.expect(h.t, http.StatusOK)
	return r.body["ticket"].(map[string]any)
}

func (h *writeHost) stored(id string) *ticket.Ticket {
	h.t.Helper()
	t, err := ticket.NewMultiStore(filepath.Join(h.central, "tickets")).Get(id)
	if err != nil {
		h.t.Fatal(err)
	}
	return t
}

func hostOf(s *studio) *writeHost {
	return &writeHost{serviceFixture: s.serviceFixture, t: s.t, central: s.central, tkConfig: s.tkConfig}
}

// operatorWrite is one write of an operator's: the ticket, its route and the
// body, given the updated the ticket reads.
type operatorWrite struct {
	id, route string
	body      func(updated any) string
}

func edits(id string, status, priority any, readStatus string, readPriority any) operatorWrite {
	return operatorWrite{id, "edit", func(any) string { return editBody(status, priority, readStatus, readPriority) }}
}

func marks(id, action string, note any) operatorWrite {
	return operatorWrite{id, "mark", func(updated any) string { return markBody(action, note, updated) }}
}

func tests(id, action string, checks []int, note any) operatorWrite {
	return operatorWrite{id, "test", func(updated any) string { return testBody(action, checks, note, updated) }}
}

func moves(id, action string) operatorWrite {
	return operatorWrite{id, "report", func(updated any) string { return reportBody(action, updated) }}
}

func files(id string, book any) operatorWrite {
	return operatorWrite{id, "report", func(updated any) string { return fileBody(book, updated) }}
}

func reopens(id, action string) operatorWrite {
	return operatorWrite{id, "reopen", func(updated any) string {
		doc, _ := json.Marshal(map[string]any{"contract_version": ServiceVersion, "action": action, "read_updated": updated})
		return string(doc)
	}}
}

func corrects(id string, title, description, acceptance any) operatorWrite {
	return operatorWrite{id, "correct", func(updated any) string { return correctBody(title, description, acceptance, updated) }}
}

func (h *writeHost) write(w operatorWrite, key string) response {
	h.t.Helper()
	return h.send(http.MethodPost, "/v2/tickets/"+w.id+"/"+w.route, key, w.body(h.read(w.id)["updated"]))
}

const (
	closedEpic   = "weft/container-0002"
	closedChild  = "weft/contained-0003"
	busyTicket   = "weft/example-second-4c2d"
	reopenedStep = "weft/reopened-0002"
	filedBook    = "weft/reports-epic-0004"
)

func editWriteHost(t *testing.T) *writeHost {
	s, _ := newEditStudio(t)
	at := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	writeTicketIn(t, s.central, "weft", &ticket.Ticket{ID: bare(closedEpic), Status: ticket.StatusOpen, Type: ticket.TypeEpic,
		Priority: 2, Title: "Container", Created: at, Updated: at})
	writeTicketIn(t, s.central, "weft", &ticket.Ticket{ID: bare(closedChild), Status: ticket.StatusReady, Type: ticket.TypeFeature,
		Priority: 2, Title: "Contained", Parent: bare(closedEpic), Body: criterionBody, Created: at, Updated: at})
	return hostOf(s)
}

func reportWriteHost(t *testing.T) *writeHost {
	s := newReportStudio(t)
	at := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	writeTicketIn(t, s.central, "weft", &ticket.Ticket{ID: bare(filedBook), Status: ticket.StatusOpen, Type: ticket.TypeEpic,
		Priority: 2, Title: "Reports", Extra: map[string]string{bookArtifactField: "art-0001"}, Created: at, Updated: at})
	return hostOf(s)
}

// reopenWriteHost holds a landed step tk records the observer's reopen of,
// dated back as the other hosts' tickets are (datedBack).
func reopenWriteHost(t *testing.T) *writeHost {
	s := newStudio(t)
	t.Setenv("HOME", s.root)
	at := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	writeTicketIn(t, s.central, "weft", &ticket.Ticket{ID: bare(reopenedStep), Status: ticket.StatusDone, Type: ticket.TypeFeature,
		Priority: 2, Title: "Reopened", Body: criterionBody, Created: at, Updated: at})
	if _, err := ticket.ApplyAction(s.tk(), ticket.ActionRequest{ID: reopenedStep, ActionID: observer.ReopenActionID,
		Note: "The effect is absent.", Transition: ticket.TransitionReopen}); err != nil {
		t.Fatal(err)
	}
	reopened := s.stored(reopenedStep)
	reopened.ID, reopened.Updated = bare(reopenedStep), at
	writeTicketIn(t, s.central, "weft", reopened)
	return hostOf(s)
}

// datedBack is the ticket as stored, held to an updated no write of the test's
// can share: tk stores it to the second, so a write in the second the ticket
// was last written in does not move it, and a client's read of it before that
// write is not stale by it.
func (h *writeHost) datedBack(id string) *ticket.Ticket {
	h.t.Helper()
	tk := h.stored(id)
	if time.Since(tk.Updated) < time.Minute {
		h.t.Fatalf("%s was updated at %s, which a write of the test's may share", id, tk.Updated)
	}
	return tk
}

// operatorWrites is every route an operator writes a ticket by, each with the
// host it is made on and the writes made in turn, refusals among them.
var operatorWrites = []struct {
	name   string
	host   func(t *testing.T) *writeHost
	writes []operatorWrite
}{
	{"edit", editWriteHost, []operatorWrite{
		edits("weft/example-ready-a0b1", nil, 1, "ready", 2),
		edits("weft/example-ready-a0b1", nil, 1, "ready", 1),
		edits("weft/example-ready-a0b1", "ready", nil, "ready", 1),
		edits("weft/example-ready-a0b1", "ready", nil, "open", 1),
		edits("weft/example-uncriteria-3b9d", "open", 0, "ready", 3),
		edits(busyTicket, "open", nil, "backlog", 0),
		edits(closedEpic, "ready", nil, "backlog", 2),
		edits(closedEpic, nil, 4, "backlog", 2),
		edits(closedEpic, "closed", nil, "backlog", 4),
	}},
	{"mark", func(t *testing.T) *writeHost { return hostOf(newMarkStudio(t)) }, []operatorWrite{
		marks(markedStep, "failed", "It did not start."),
		marks(markedStep, "undo", nil),
		marks(markedStep, "undo", nil),
		marks(markedStep, "done", "Restarted."),
		marks(markedStep, "not_needed", "Gone."),
		marks(codingTicket, "done", "Done."),
	}},
	{"test", func(t *testing.T) *writeHost { return hostOf(newTestStudio(t)) }, []operatorWrite{
		tests(testedTicket, "undo", []int{}, nil),
		tests(testedTicket, "pass", []int{}, nil),
		tests(testedTicket, "undo", []int{}, nil),
		tests(testedTicket, "fail", []int{99}, "Nothing moved."),
		tests(testedTicket, "fail", []int{1}, "Nothing moved."),
		tests(testedTicket, "pass", []int{}, nil),
		tests("weft/example-fourth-6e4f", "pass", []int{}, nil),
	}},
	{"reopen", reopenWriteHost, []operatorWrite{
		reopens(reopenedStep, "undo"),
		reopens(reopenedStep, "leave_done"),
		reopens(reopenedStep, "send_to_ready"),
		reopens(reopenedStep, "undo"),
		reopens(reopenedStep, "send_to_ready"),
	}},
	{"report", reportWriteHost, []operatorWrite{
		moves(groomedReport, "promote"),
		moves(groomedReport, "keep"),
		moves(groomedReport, "undo"),
		moves(groomedReport, "rework"),
		moves(groomedReport, "return"),
		files(groomedReport, filedBook),
		moves(groomedReport, "undo"),
		files(groomedReport, filedBook),
		files(groomedReport, nil),
		files(groomedReport, "weft/no-such-epic-0009"),
		moves(groomedReport, "close"),
		moves(groomingReport, "promote"),
		moves(noReport, "promote"),
	}},
	{"correct", func(t *testing.T) *writeHost { return hostOf(newCorrectStudio(t, false).studio) }, []operatorWrite{
		corrects(inboxReport, "Another title", "Another why.\n\n", "\n- One.\n  test: look\n- Two.\n"),
		corrects(inboxReport, "A third title", nil, nil),
		moves(inboxReport, "undo"),
		corrects(inboxReport, nil, nil, "- Three."),
		corrects(groomedReport, nil, "A why where there was none.", nil),
		corrects(noReport, nil, nil, "- Criteria where there were none."),
		corrects(keptReport, nil, "A why cut short.</"+"description>", nil),
		corrects(keptReport, "A title may end in </"+"description>", nil, nil),
		corrects(groomingReport, "Another title", nil, nil),
	}},
}

// momentary is what differs between two hosts given the same writes: when each
// was made, and each host's own run ids.
var momentary = regexp.MustCompile(`\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z|\d{8}T\d{6}Z-[0-9a-f]+|"(as_of|host_id)":("[^"]*"|\d+)`)

func writesAnswerAsLocal(t *testing.T) {
	for _, c := range operatorWrites {
		t.Run(c.name, func(t *testing.T) {
			answers := func(h *writeHost) []string {
				t.Helper()
				var got []string
				for i, w := range c.writes {
					r := h.write(w, fmt.Sprintf("%s-%d", c.name, i))
					got = append(got, fmt.Sprintf("%d %s", r.code, momentary.ReplaceAllString(r.raw, "-")))
					if r.code != http.StatusOK {
						continue
					}
					if after := h.read(w.id); !reflect.DeepEqual(after, r.body["ticket"]) {
						t.Errorf("write %d: GET %s = %v, the write answered %v", i, w.id, after, r.body["ticket"])
					}
				}
				return got
			}
			local := c.host(t)
			want := answers(local)
			hosted := c.host(t)
			server := host(t, hosted.central, hosted.tkConfig)
			got := answers(hosted)
			wrote := 0
			for i := range want {
				if got[i] != want[i] {
					t.Errorf("write %d answered %s\nwant, as a local host, %s", i, got[i], want[i])
				}
				if strings.HasPrefix(want[i], "200") {
					wrote++
				}
			}
			if wrote == 0 || wrote == len(want) {
				t.Fatalf("%d of %d writes were made, want some made and some refused", wrote, len(want))
			}
			ids := map[string]bool{}
			for _, w := range c.writes {
				ids[w.id] = true
			}
			if c.name == "edit" {
				ids[closedChild] = true
			}
			for id := range ids {
				if got, want := ticketState(t, hosted.stored(id)), ticketState(t, local.stored(id)); got != want {
					t.Errorf("%s on the server = %s\nwant, as in a local store, %s", id, got, want)
				}
			}
			if sent := posts(server); len(sent) == 0 {
				t.Error("no write was sent to the tk server")
			}
		})
	}
}

// ticketState is the ticket as tk stores it, less when and by whom.
func ticketState(t *testing.T, tk *ticket.Ticket) string {
	t.Helper()
	copied := *tk
	copied.Actions, copied.Marks, copied.Tests = nil, nil, nil
	for _, r := range tk.Actions {
		copied.Actions = append(copied.Actions, ticket.ActionReceipt{ID: "-", Kind: r.Kind, Digest: r.Digest, Outcome: r.Outcome})
	}
	for _, m := range tk.Marks {
		m.By, m.At = "-", "-"
		copied.Marks = append(copied.Marks, m)
	}
	for _, row := range tk.Tests {
		row.By, row.At = "-", "-"
		copied.Tests = append(copied.Tests, row)
	}
	doc, err := ticket.Serialize(&copied)
	if err != nil {
		t.Fatal(err)
	}
	return momentary.ReplaceAllString(string(doc), "-")
}

// posts are the writes sent to the tk server since the last call.
func posts(server *tkservertest.Server) []string {
	var sent []string
	for _, request := range server.Requests() {
		if tool, ok := strings.CutPrefix(request, "POST /api/"); ok {
			sent = append(sent, tool)
		}
	}
	return sent
}

// onPost runs f on the nth write sent to the tk server from here, counted from
// zero, and is whether it was reached.
func onPost(server *tkservertest.Server, n int, f func(w http.ResponseWriter, r *http.Request) bool) func() bool {
	var mu sync.Mutex
	sent := 0
	server.Intercept(func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method != http.MethodPost {
			return false
		}
		mu.Lock()
		mine := sent == n
		sent++
		mu.Unlock()
		return mine && f(w, r)
	})
	return func() bool {
		mu.Lock()
		defer mu.Unlock()
		return sent > n
	}
}

// Every hosted write names the source a local one is attributed to, which tk
// records under this client's name.
func writesAreAttributed(t *testing.T) {
	sources := func(h *writeHost, project string) []string {
		t.Helper()
		log, err := os.ReadFile(filepath.Join(h.central, "state", project, "mutations.jsonl"))
		if err != nil {
			t.Fatal(err)
		}
		var named []string
		for line := range strings.Lines(string(log)) {
			var entry struct{ Source string }
			if err := json.Unmarshal([]byte(line), &entry); err != nil {
				t.Fatal(err)
			}
			named = append(named, entry.Source)
		}
		return named
	}
	h := hostOf(newMarkStudio(t))
	host(t, h.central, h.tkConfig)
	h.write(marks(markedStep, "done", "Restarted."), "mark").expect(t, http.StatusOK)
	h.write(edits(codingTicket, nil, 1, "ready", 2), "edit").expect(t, http.StatusOK)
	t.Setenv(ticket.SourceEnv, "rehearsal")
	h.write(edits(codingTicket, nil, 2, "ready", 1), "edit-again").expect(t, http.StatusOK)
	if got, want := sources(h, "ticket"), []string{"shuttle/human", "shuttle/human", "shuttle/rehearsal"}; !slices.Equal(got, want) {
		t.Errorf("tk logged writes by %v, want %v", got, want)
	}
	marked := h.stored(markedStep)
	if last := ticket.LastMark(marked); last == nil || last.By != "shuttle/human" || marked.Actions[0].Source != "shuttle/human" {
		t.Errorf("%s holds mark %+v and receipts %+v, want both by shuttle/human", markedStep, last, marked.Actions)
	}
}

// staleWrites is one write by each route that is made where nothing else
// writes the ticket.
var staleWrites = []struct {
	host  func(t *testing.T) *writeHost
	write operatorWrite
}{
	{editWriteHost, edits("weft/example-ready-a0b1", "open", nil, "ready", 2)},
	{func(t *testing.T) *writeHost { return hostOf(newMarkStudio(t)) }, marks(markedStep, "done", "Restarted.")},
	{func(t *testing.T) *writeHost { return hostOf(newTestStudio(t)) }, tests(testedTicket, "pass", []int{}, nil)},
	{reopenWriteHost, reopens(reopenedStep, "leave_done")},
	{reportWriteHost, moves(groomedReport, "promote")},
	{reportWriteHost, corrects(groomedReport, "Another title", "Another why.", "- Another criterion.")},
}

// readArgs are the arguments of a write sent to the tk server, which is still
// to be served.
func readArgs(t *testing.T, r *http.Request) map[string]any {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		t.Error(err)
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	var args map[string]any
	if err := json.Unmarshal(body, &args); err != nil {
		t.Error(err)
	}
	return args
}

// A write decided on a state the ticket has left is a conflict and writes
// nothing over what another client wrote, whether that client wrote before the
// host read tk or between its read and its write.
func staleWritesConflict(t *testing.T) {
	for _, c := range staleWrites {
		t.Run(c.write.route, func(t *testing.T) {
			h := c.host(t)
			server := host(t, h.central, h.tkConfig)
			id := c.write.id
			before := h.datedBack(id)
			theirs := func(title string) {
				server.Call("ticket_edit", map[string]any{"id": id, "title": title, "priority": (before.Priority + 1) % 5})
			}
			unwritten := func(key, title string) {
				t.Helper()
				got := h.stored(id)
				if got.Title != title || got.Status != before.Status || len(got.Notes) != len(before.Notes) || len(got.Actions) != len(before.Actions) {
					t.Fatalf("%s: %s = %+v, want the other client's write alone", key, id, got)
				}
			}

			body := c.write.body(h.read(id)["updated"])
			reached := onPost(server, 0, func(http.ResponseWriter, *http.Request) bool { theirs("Raced"); return false })
			raced := h.send(http.MethodPost, "/v2/tickets/"+id+"/"+c.write.route, "raced", body)
			message := raced.refused(t, http.StatusConflict, "revision_conflict")
			if !reached() || !strings.Contains(message, "changed in tk while the") {
				t.Errorf("a raced write was refused %q, want tk's own conflict", message)
			}
			unwritten("raced", "Raced")
			server.Intercept(nil)
			posts(server)

			late := h.send(http.MethodPost, "/v2/tickets/"+id+"/"+c.write.route, "late", body)
			late.refused(t, http.StatusConflict, "revision_conflict")
			again := h.send(http.MethodPost, "/v2/tickets/"+id+"/"+c.write.route, "raced", body)
			if !again.replayed || again.raw != raced.raw {
				t.Errorf("the conflict replayed as %v %s, want %s", again.replayed, again.raw, raced.raw)
			}
			if sent := posts(server); len(sent) != 0 {
				t.Errorf("a stale read was sent to tk as %v", sent)
			}
			unwritten("late", "Raced")
		})
	}
}

// A recorded request sent again is answered from the ledger: the tk server is
// asked nothing, though it is away.
func recordedWritesReplay(t *testing.T) {
	for _, c := range staleWrites {
		t.Run(c.write.route, func(t *testing.T) {
			h := c.host(t)
			server := host(t, h.central, h.tkConfig)
			path, body := "/v2/tickets/"+c.write.id+"/"+c.write.route, c.write.body(h.read(c.write.id)["updated"])
			first := h.send(http.MethodPost, path, "once", body)
			first.expect(t, http.StatusOK)
			if sent := posts(server); len(sent) != 1 {
				t.Fatalf("one write was sent as %v", sent)
			}
			written := h.stored(c.write.id)
			server.Stop()
			again := h.send(http.MethodPost, path, "once", body)
			if !again.replayed || again.code != first.code || again.raw != first.raw {
				t.Fatalf("the replay = %v %d %s, want %d %s", again.replayed, again.code, again.raw, first.code, first.raw)
			}
			if asked := server.Requests(); len(asked) != 0 {
				t.Errorf("the replay asked the tk server %v", asked)
			}
			if after := h.stored(c.write.id); !reflect.DeepEqual(after, written) {
				t.Errorf("the replay left %+v, want %+v", after, written)
			}
		})
	}
}

// A write whose answer is lost after tk made it is not recorded. Sent again a
// mark or a test is the action tk already applied, and an edit is a conflict;
// neither is applied twice.
func lostWritesApplyOnce(t *testing.T) {
	for _, c := range staleWrites {
		t.Run(c.write.route, func(t *testing.T) {
			h := c.host(t)
			server := host(t, h.central, h.tkConfig)
			h.datedBack(c.write.id)
			path, body := "/v2/tickets/"+c.write.id+"/"+c.write.route, c.write.body(h.read(c.write.id)["updated"])
			onPost(server, 0, func(_ http.ResponseWriter, r *http.Request) bool { server.Cut(r); return true })
			h.send(http.MethodPost, path, "lost", body).refused(t, http.StatusInternalServerError, "malformed")
			server.Intercept(nil)
			written := h.stored(c.write.id)
			retried := h.send(http.MethodPost, path, "lost", body)
			if c.write.route == "mark" || c.write.route == "test" {
				retried.expect(t, http.StatusOK)
				if got := h.read(c.write.id); !reflect.DeepEqual(retried.body["ticket"], got) || got["status"] != "done" || len(written.Notes) != 1 {
					t.Errorf("the retry answered %s for %v, with %d notes", retried.raw, got, len(written.Notes))
				}
			} else {
				retried.refused(t, http.StatusConflict, "revision_conflict")
			}
			if after := h.stored(c.write.id); !reflect.DeepEqual(after, written) || after.Status == ticket.StatusTesting {
				t.Errorf("the retry left %+v, want it as the lost write did, %+v", after, written)
			}
		})
	}
}

// A write the tk server is slow to answer holds no ledger lock: another
// process writes the same file meanwhile. A second request under its key
// replays its answer and writes nothing.
func stalledWriteLeavesLedgerWritable(t *testing.T) {
	h := editWriteHost(t)
	server := host(t, h.central, h.tkConfig)
	waiting, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	onPost(server, 0, func(http.ResponseWriter, *http.Request) bool {
		close(waiting)
		<-release
		return false
	})
	w := edits("weft/example-ready-a0b1", nil, 1, "ready", 2)
	answers := make(chan response, 2)
	send := func() {
		answers <- h.send(http.MethodPost, "/v2/tickets/"+w.id+"/edit", "stalled", w.body(nil))
	}
	go send()
	select {
	case <-waiting:
	case r := <-answers:
		t.Fatalf("the edit answered %d %s without writing tk", r.code, r.raw)
	}
	go send()

	other, err := ledger.Open(filepath.Join(h.root, "runs.db"))
	if err != nil {
		t.Fatalf("another process opening the ledger during the stall: %v", err)
	}
	t.Cleanup(func() { other.Close() })
	if err := other.Pause("nightly-summary"); err != nil {
		t.Fatalf("another process writing the ledger during the stall: %v", err)
	}
	select {
	case r := <-answers:
		t.Fatalf("the edit answered %d %s before the write was made", r.code, r.raw)
	default:
	}
	once.Do(func() { close(release) })
	first, second := <-answers, <-answers
	first.expect(t, http.StatusOK)
	if first.raw != second.raw || first.replayed == second.replayed {
		t.Errorf("twins = %+v and %+v, want one answer and its replay", first, second)
	}
	if sent := posts(server); !slices.Equal(sent, []string{tkclient.ToolEdit}) {
		t.Errorf("the twins sent %v, want one edit", sent)
	}
}

// bug is the one bug in weft that report id created.
func (h *intakeHost) bug(id string) *ticket.Ticket {
	h.t.Helper()
	var bugs []*ticket.Ticket
	for _, tk := range h.tickets("weft") {
		if slices.ContainsFunc(tk.Actions, func(r ticket.ActionReceipt) bool { return r.Kind == ticket.ReceiptDiscover && r.ID == id }) {
			bugs = append(bugs, tk)
		}
	}
	if len(bugs) != 1 {
		h.t.Fatalf("report %s created %d bugs, want one", id, len(bugs))
	}
	return bugs[0]
}

func (h *intakeHost) pass(want bool) {
	h.t.Helper()
	if got := h.service.fileStoredReports(); got != want {
		h.t.Fatalf("a pass of the filer left nothing to retry = %v, want %v: %s", got, want, h.logs.String())
	}
}

func noteTexts(tk *ticket.Ticket) []string {
	var texts []string
	for _, n := range tk.Notes {
		texts = append(texts, n.Text)
	}
	return texts
}

// A report is filed on the tk server as the bug a local host files, with the
// same fields, notes, parent and picture, and is left to be groomed.
func reportFiledAsLocal(t *testing.T) {
	bookless := strings.Replace(failReportBody("weft/no-such-ticket-0000"), `"fails": {`, `"book": "weft/no-such-epic-0004", "fails": {`, 1)
	for _, c := range []struct{ name, id, body string }{
		{"no book", reportID, reportNew},
		{"open book", reportID, reportInto(reportBook)},
		{"new problem in no book", failID, bookless},
	} {
		t.Run(c.name, func(t *testing.T) {
			file := func(hosted bool) (*intakeHost, *ticket.Ticket) {
				t.Helper()
				h := newIntakeHost(t)
				t.Setenv("HOME", h.root)
				h.epic(reportBook, ticket.TypeEpic, map[string]string{bookArtifactField: "art-0001"})
				if hosted {
					host(t, h.central, h.tkConfig)
				}
				expectAccepted(t, h.report(c.body), c.id)
				h.pass(true)
				bug := h.bug(c.id)
				if r := h.stored(c.id); r.Ticket != bug.ID || r.Reason != "" {
					t.Fatalf("stored = %+v, want %s recorded", r, bug.ID)
				}
				return h, bug
			}
			_, want := file(false)
			h, got := file(true)
			if got.Status != ticket.StatusBacklog || got.Title != want.Title || got.Type != want.Type || got.Priority != want.Priority ||
				got.Parent != want.Parent || got.Body != want.Body || !reflect.DeepEqual(got.Extra, want.Extra) || !slices.Equal(noteTexts(got), noteTexts(want)) {
				t.Errorf("filed %+v\nwant, as in a local store, %+v", got, want)
			}
			if launched := h.groomed(); !slices.Equal(launched, []string{c.id}) {
				t.Errorf("grooms launched for %v, want %s", launched, c.id)
			}
		})
	}
}

// Filing a Fail that is a new problem in no book takes every call there is.
// Whichever of them is lost, before the server or after it, the next pass
// takes up the bug that was begun, though the ticket the Fail names could be
// failed by then and the book has opened.
func cutReportIsTakenUp(t *testing.T) {
	calls := []string{tkclient.ToolApplyAction, tkclient.ToolDiscover, tkclient.ToolApplyAction, tkclient.ToolApplyAction, tkAttach, tkclient.ToolEdit}
	body := strings.Replace(failReportBody(failTicket), `"fails": {`, `"book": "`+reportBook+`", "fails": {`, 1)
	for n := range calls {
		for _, served := range []bool{true, false} {
			t.Run(fmt.Sprintf("%d %s served %v", n, calls[n], served), func(t *testing.T) {
				h := newIntakeHost(t)
				t.Setenv("HOME", h.root)
				h.failable(ticket.StatusReady)
				h.epic(reportBook, ticket.TypeEpic, nil)
				server := host(t, h.central, h.tkConfig)
				expectAccepted(t, h.report(body), failID)
				reached := onPost(server, n, func(w http.ResponseWriter, r *http.Request) bool {
					if served {
						server.Cut(r)
					}
					w.WriteHeader(http.StatusBadGateway)
					return true
				})
				h.pass(false)
				if sent := posts(server); !reached() || !slices.Equal(sent, calls[:n+1]) {
					t.Fatalf("the first pass sent %v, want %v", sent, calls[:n+1])
				}
				if r := h.stored(failID); r.Ticket != "" || r.Reason == "" {
					t.Fatalf("stored = %+v, want it kept with why", r)
				}
				server.Intercept(nil)
				begun := n > 1 || n == 1 && served
				if begun {
					server.Call("ticket_edit", map[string]any{"id": failTicket, "status": "testing"})
					server.Call("ticket_edit", map[string]any{"id": reportBook, "set": map[string]any{bookArtifactField: "art-0001"}})
				}
				whole := n == len(calls)-1 && served
				state := reportStateGrooming
				if whole {
					state = reportStateGroomed
					server.Call("ticket_edit", map[string]any{"id": h.bug(failID).ID, "set": map[string]any{reportStateField: state}})
				}
				h.pass(true)
				if sent := posts(server); whole && len(sent) != 0 {
					t.Errorf("a report filed whole was written again: %v", sent)
				}

				bug := h.bug(failID)
				texts := noteTexts(bug)
				if len(texts) != 2 || !strings.Contains(texts[0], "Sent as a Fail of "+failTicket) || !strings.Contains(texts[1], "Sent into the book of "+reportBook) {
					t.Errorf("notes = %q, want why it is a new problem and why it is in no book, once each", texts)
				}
				if bug.Status != ticket.StatusBacklog || bug.Parent != "" || bug.Extra[reportField] != failID || bug.Extra[reportStateField] != state {
					t.Errorf("filed %+v, want it in backlog in no book, its report %s", bug, state)
				}
				if a := ticket.Attachments(bug); len(a) != 1 || a[0].ID != h.stored(failID).ImageID || a[0].Role != ticket.AttachmentBefore {
					t.Errorf("attachments = %+v, want the report's picture as before", a)
				}
				if named := h.ticket(failTicket); len(named.Notes) != 0 || len(named.Tests) != 0 {
					t.Errorf("%s was failed: %+v", failTicket, named)
				}
				if r := h.stored(failID); r.Ticket != bug.ID || r.Reason != "" || len(h.uploaded()) != 1 {
					t.Errorf("stored = %+v after %d uploads, want %s recorded and one upload", r, len(h.uploaded()), bug.ID)
				}
			})
		}
	}
}

// A bug begun in an open book is finished there, though the book has closed.
func cutReportKeepsItsBook(t *testing.T) {
	h := newIntakeHost(t)
	t.Setenv("HOME", h.root)
	h.epic(reportBook, ticket.TypeEpic, map[string]string{bookArtifactField: "art-0001"})
	server := host(t, h.central, h.tkConfig)
	expectAccepted(t, h.report(reportInto(reportBook)), reportID)
	onPost(server, 0, func(_ http.ResponseWriter, r *http.Request) bool { server.Cut(r); return true })
	h.pass(false)
	server.Intercept(nil)
	server.Call("ticket_edit", map[string]any{"id": reportBook, "set": map[string]any{bookArtifactField: ""}})
	h.pass(true)
	if bug := h.bug(reportID); bug.Parent != reportBook || len(bug.Notes) != 0 || bug.Extra[reportField] != reportID {
		t.Fatalf("filed %+v, want it whole in the book it was filed into, with no note", bug)
	}
}

// A Fail of a ticket in testing fails it once, whether the answer to the fail
// or to the picture's replacement was lost.
func cutFailFailsOnce(t *testing.T) {
	for n, call := range []string{tkclient.ToolApplyAction, tkAttach} {
		t.Run(call, func(t *testing.T) {
			h := newIntakeHost(t)
			t.Setenv("HOME", h.root)
			h.failable(ticket.StatusTesting)
			server := host(t, h.central, h.tkConfig)
			expectAccepted(t, h.report(failReportBody(failTicket)), failID)
			onPost(server, n, func(_ http.ResponseWriter, r *http.Request) bool { server.Cut(r); return true })
			h.pass(false)
			server.Intercept(nil)
			h.pass(true)
			got := h.ticket(failTicket)
			if got.Status != ticket.StatusReady || !slices.Equal(noteTexts(got), []string{failWords}) || len(got.Tests) != 1 ||
				got.Tests[0].By != "shuttle/human" || got.Tests[0].Checks[0].Index != 2 {
				t.Errorf("failed %+v, want one fail of check 2 with the words", got)
			}
			r := h.stored(failID)
			if a := ticket.Attachments(got); len(a) != 1 || a[0].ID != r.ImageID {
				t.Errorf("attachments = %+v, want the report's picture", a)
			}
			if n := len(h.tickets("weft")); r.Ticket != failTicket || n != 1 {
				t.Errorf("stored = %+v with %d tickets, want %s alone recorded", r, n, failTicket)
			}
		})
	}
}

// A fail that landed is retried as that fail, not filed as a new problem,
// though the ticket is in testing again and its criteria no longer reach the
// check.
func landedFailIsNotRefiled(t *testing.T) {
	h := newIntakeHost(t)
	t.Setenv("HOME", h.root)
	h.failable(ticket.StatusTesting)
	server := host(t, h.central, h.tkConfig)
	expectAccepted(t, h.report(failReportBody(failTicket)), failID)
	onPost(server, 1, func(w http.ResponseWriter, _ *http.Request) bool { w.WriteHeader(http.StatusBadGateway); return true })
	h.pass(false)
	server.Intercept(nil)
	server.Call("ticket_edit", map[string]any{"id": failTicket, "status": "testing", "acceptance": "- A short answer fits.\n  test: open a card"})
	if again := h.ticket(failTicket); again.Status != ticket.StatusTesting || testCriteriaCount(again) != 1 || len(again.Tests) != 1 {
		t.Fatalf("%s = %+v, want it failed once and in testing with one check", failTicket, again)
	}
	h.pass(true)
	got, r := h.ticket(failTicket), h.stored(failID)
	if n := len(h.tickets("weft")); r.Ticket != failTicket || n != 1 || len(got.Tests) != 1 {
		t.Errorf("stored = %+v with %d tickets and %d tests, want %s alone, failed once", r, n, len(got.Tests), failTicket)
	}
	if a := ticket.Attachments(got); len(a) != 1 || a[0].ID != r.ImageID {
		t.Errorf("attachments = %+v, want the report's picture", a)
	}
}

// A report the tk server cannot take is kept with why: one sent while the
// server is away or its read is partial is filed once it answers whole, its
// picture uploaded once, and one whose id the server would not store on a
// ticket creates none.
func unfilableReportIsKept(t *testing.T) {
	h := newIntakeHost(t)
	t.Setenv("HOME", h.root)
	server := host(t, h.central, h.tkConfig)
	kept := func(id, why string) {
		t.Helper()
		h.pass(false)
		if r := h.stored(id); r.Ticket != "" || !strings.Contains(r.Reason, why) {
			t.Fatalf("stored = %+v, want it kept for %q", r, why)
		}
		if sent := posts(server); len(sent) != 0 {
			t.Fatalf("a report that cannot be filed was sent as %v", sent)
		}
	}
	expectAccepted(t, h.report(reportNew), reportID)
	server.Stop()
	kept(reportID, "is unavailable")
	server.Run()
	garbled := filepath.Join(h.central, "tickets", "weft", "garbled-0005.md")
	if err := os.WriteFile(garbled, []byte("---\nid: [unterminated\n---\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	kept(reportID, "garbled-0005")
	if err := os.Remove(garbled); err != nil {
		t.Fatal(err)
	}
	h.pass(true)
	if bug := h.bug(reportID); h.stored(reportID).Ticket != bug.ID || len(h.uploaded()) != 1 {
		t.Fatalf("filed %s after %d uploads, want one", h.stored(reportID).Ticket, len(h.uploaded()))
	}
	posts(server)

	const accented = "relevé-0001"
	expectAccepted(t, h.report(strings.Replace(reportNew, reportID, accented, 1)), accented)
	kept(accented, "report's id")
	if n := len(h.tickets("weft")); n != 1 {
		t.Fatalf("%d tickets in weft, want the first report's alone", n)
	}
}
