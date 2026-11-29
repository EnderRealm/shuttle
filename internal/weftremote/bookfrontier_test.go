package weftremote

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"
)

// bookEpic is the open book every newBookHost holds.
const bookEpic = "weft/book-0001"

// newBookHost is a queue host whose tk catalog requires cross-project
// parents, so an epic's children may be in any project, holding the open
// book bookEpic.
func newBookHost(t *testing.T) *queueHost {
	t.Helper()
	h := newQueueHost(t)
	catalog := "required_features: [" + ticket.FeatureCrossProjectParents + "]\nnamespaces:\n"
	for _, name := range keysOf(h.projects) {
		if err := os.MkdirAll(filepath.Join(h.central, "tickets", name), 0o755); err != nil {
			t.Fatal(err)
		}
		catalog += "  " + name + ": {kind: project}\n"
	}
	if err := os.WriteFile(ticket.CatalogPath(h.central), []byte(catalog), 0o600); err != nil {
		t.Fatal(err)
	}
	h.epic(bookEpic, "839fa46734d042f9")
	return h
}

// epic writes an epic, a book's where artifact is not empty. tk derives its
// status from its children.
func (h *queueHost) epic(id, artifact string) {
	h.t.Helper()
	project, slug, _ := strings.Cut(id, "/")
	created := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	e := &ticket.Ticket{ID: slug, Status: ticket.StatusOpen, Type: ticket.TypeEpic, Priority: 1, Title: "Book " + slug,
		Created: created, Updated: created}
	if artifact != "" {
		e.Extra = map[string]string{bookArtifactField: artifact}
	}
	writeTicketIn(h.t, h.central, project, e)
}

// child writes a coding ticket of bookEpic, edit applied before it is written.
func (h *queueHost) child(id string, status ticket.Status, priority int, edit ...func(*ticket.Ticket)) {
	h.t.Helper()
	project, slug, _ := strings.Cut(id, "/")
	created := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	c := &ticket.Ticket{ID: slug, Status: status, Type: ticket.TypeFeature, Priority: priority, Title: "Step " + slug,
		Parent: bookEpic, Body: criterionBody, Created: created, Updated: created}
	for _, e := range edit {
		e(c)
	}
	writeTicketIn(h.t, h.central, project, c)
}

// bookFrontier is the epic's frontier preview, its fixture shape checked.
// Its rows carry no step until the host serves books, so each is held to the
// project form's row while the frontier is held to the epic form's.
func (h *queueHost) bookFrontier(epic string) map[string]any {
	h.t.Helper()
	preview := h.send(http.MethodGet, "/v2/frontier?epic="+epic, "", "")
	preview.expect(h.t, http.StatusOK, "frontier-epic.json", "frontier.json")
	frontier := preview.body["frontier"].(map[string]any)
	if frontier["epic"] != epic || frontier["project"] != nil || frontier["catalog_revision"] != nil {
		h.t.Fatalf("frontier = %v, want the epic form of %s", frontier, epic)
	}
	return frontier
}

func bookSubmission(epic string, revision any, tickets ...string) string {
	quoted, _ := json.Marshal(tickets)
	return fmt.Sprintf(`{"contract_version":"weft-service/v2","epic":%q,"revision":%v,"tickets":%s}`, epic, revision, quoted)
}

func frontierIDs(frontier map[string]any) []any {
	var ids []any
	for _, row := range frontier["tickets"].([]any) {
		ids = append(ids, row.(map[string]any)["id"])
	}
	return ids
}

// The preview of a book's epic is tk's frontier with the epic as parent in
// every project, in tk's order, each ticket with its eligibility, the
// admissible subset, the capacity and the book's revision (§6.4).
func TestEpicFrontierPreviewSpansProjects(t *testing.T) {
	h := newBookHost(t)
	h.child("ticket/first-0002", ticket.StatusReady, 1)
	h.child("loom/second-0003", ticket.StatusReady, 2)
	h.child("warp/third-0004", ticket.StatusReady, 2, func(c *ticket.Ticket) { c.Body = "Why.\n\n## Acceptance Criteria\n\nIt should work.\n" })
	h.child("weft/fourth-0005", ticket.StatusReady, 2)
	h.child("ticket/last-0006", ticket.StatusReady, 3)
	h.child("warp/backlog-0007", ticket.StatusBacklog, 1)
	h.child("loom/waits-0008", ticket.StatusReady, 1, func(c *ticket.Ticket) { c.Deps = []string{"warp/backlog-0007"} })
	h.ticket("weft/outside-0009", ticket.StatusReady, 1)

	frontier := h.bookFrontier(bookEpic)
	order := []any{"ticket/first-0002", "loom/second-0003", "warp/third-0004", "weft/fourth-0005", "ticket/last-0006"}
	if ids := frontierIDs(frontier); !reflect.DeepEqual(ids, order) {
		t.Fatalf("frontier tickets = %v, want %v", ids, order)
	}
	admissible := []any{"ticket/first-0002", "loom/second-0003", "weft/fourth-0005", "ticket/last-0006"}
	if !reflect.DeepEqual(frontier["admissible"], admissible) {
		t.Fatalf("admissible = %v, want %v", frontier["admissible"], admissible)
	}
	third := frontier["tickets"].([]any)[2].(map[string]any)["eligibility"]
	if want := map[string]any{"state": "ineligible", "reasons": []any{map[string]any{"code": "no_acceptance_criteria",
		"detail": "the ticket declares no acceptance criteria; add them before it can run"}}}; !reflect.DeepEqual(third, want) {
		t.Fatalf("warp/third-0004 eligibility = %v, want %v", third, want)
	}
	if c := frontier["capacity"]; !reflect.DeepEqual(c, map[string]any{"cap": float64(3), "running": float64(0), "waiting": float64(0)}) {
		t.Fatalf("capacity = %v", c)
	}

	// Nothing moved, so the revision holds; a step leaving tk's frontier
	// raises it.
	revision := frontier["revision"].(float64)
	if again := h.bookFrontier(bookEpic)["revision"]; again != revision {
		t.Fatalf("revision %v moved to %v with nothing changed", revision, again)
	}
	h.child("ticket/last-0006", ticket.StatusClosed, 3)
	moved := h.bookFrontier(bookEpic)
	if moved["revision"] != revision+1 || !reflect.DeepEqual(frontierIDs(moved), order[:4]) {
		t.Fatalf("after a step closed: revision %v (was %v), tickets %v", moved["revision"], revision, frontierIDs(moved))
	}

	var both struct {
		Error struct{ Message string } `json:"error"`
	}
	fixtureJSON(t, "error-frontier-epic-and-project.json", &both)
	if message := h.send(http.MethodGet, "/v2/frontier?project=weft&epic="+bookEpic, "", "").
		refused(t, http.StatusBadRequest, "malformed"); message != both.Error.Message {
		t.Fatalf("both = %q, want %q", message, both.Error.Message)
	}
	h.send(http.MethodGet, "/v2/frontier", "", "").refused(t, http.StatusBadRequest, "malformed")

	h.epic("weft/done-0010", "4012649b585b1410")
	h.child("loom/finished-0013", ticket.StatusDone, 1, func(c *ticket.Ticket) { c.Parent = "weft/done-0010" })
	h.epic("weft/unpublished-0011", "")
	for epic, why := range map[string]string{
		"weft/done-0010":        "its epic is done",
		"weft/unpublished-0011": "its epic carries no book_artifact",
		"ticket/first-0002":     "it is a feature, not an epic",
		"weft/missing-0012":     "it is not a ticket on host " + h.service.hostID,
	} {
		message := h.send(http.MethodGet, "/v2/frontier?epic="+epic, "", "").refused(t, http.StatusNotFound, "book_not_found")
		if want := "no open book has the epic " + epic + ": " + why; message != want {
			t.Fatalf("book_not_found = %q, want %q", message, want)
		}
	}
	h.send(http.MethodPost, "/v2/frontier", "done", bookSubmission("weft/done-0010", 0)).refused(t, http.StatusNotFound, "book_not_found")
}

// Exactly the admissible list at its revision admits one frontier entry per
// ticket under one selection, across repositories, the tickets sharing a
// repository waiting behind its holder rather than failing.
func TestEpicFrontierSubmitExactSelection(t *testing.T) {
	h := newBookHost(t)
	want := []string{"ticket/first-0002", "weft/second-0003", "ticket/third-0004"}
	for i, id := range want {
		h.child(id, ticket.StatusReady, i+1)
		h.mode(id, "hold")
	}
	frontier := h.bookFrontier(bookEpic)
	if !reflect.DeepEqual(frontier["admissible"], []any{want[0], want[1], want[2]}) {
		t.Fatalf("admissible = %v", frontier["admissible"])
	}

	submitted := h.send(http.MethodPost, "/v2/frontier", "book-ok", bookSubmission(bookEpic, frontier["revision"], want...))
	submitted.expect(t, http.StatusAccepted, "frontier-response-epic.json")
	selection := submitted.body["selection_id"]
	entries := submitted.body["entries"].([]any)
	if len(entries) != len(want) {
		t.Fatalf("entries = %v, want one per ticket of %v", entries, want)
	}
	for i, e := range entries {
		e := e.(map[string]any)
		project, _, _ := strings.Cut(want[i], "/")
		if e["ticket"] != want[i] || e["kind"] != "frontier" || e["selection_id"] != selection ||
			e["project"] != project || e["repository_id"] != h.repositoryID(project) {
			t.Fatalf("entry %d = %v, want %s in %s under %v", i, e, want[i], project, selection)
		}
	}
	first, second, third := entries[0].(map[string]any), entries[1].(map[string]any), entries[2].(map[string]any)
	if first["state"] != "dispatched" || second["state"] != "dispatched" {
		t.Fatalf("first %v second %v, want both dispatched in their own repositories", first, second)
	}
	if reason, holder := waiting(third); third["state"] != "waiting" || reason != "repository_reserved" || holder["id"] != first["run_id"] {
		t.Fatalf("third = %v, want waiting behind %v", third, first["run_id"])
	}
	queued := h.queue()["entries"].([]any)
	if len(queued) != len(want) {
		t.Fatalf("queue = %v, want exactly the %d admitted", queued, len(want))
	}
	for _, e := range queued {
		if e.(map[string]any)["selection_id"] != selection {
			t.Fatalf("queue entry %v is not of selection %v", e, selection)
		}
	}
}

// A submission at a revision the book has moved past, or naming any list but
// the admissible one, is refused revision_conflict and admits nothing.
func TestEpicFrontierStaleRevisionRefused(t *testing.T) {
	h := newBookHost(t)
	h.child("ticket/first-0002", ticket.StatusReady, 1)
	h.child("loom/second-0003", ticket.StatusReady, 2)
	h.child("warp/third-0004", ticket.StatusReady, 3)
	for _, id := range []string{"ticket/first-0002", "loom/second-0003", "warp/third-0004"} {
		h.mode(id, "hold")
	}
	empty := func(when string) {
		t.Helper()
		if entries := h.queue()["entries"].([]any); len(entries) != 0 {
			t.Fatalf("%s: queue = %v, want nothing admitted", when, entries)
		}
	}
	frontier := h.bookFrontier(bookEpic)
	revision := frontier["revision"].(float64)
	admissible := []string{"ticket/first-0002", "loom/second-0003", "warp/third-0004"}

	for key, tickets := range map[string][]string{
		"short":     admissible[:2],
		"reordered": {admissible[1], admissible[0], admissible[2]},
		"extra":     append(append([]string{}, admissible...), "weft/outside-0005"),
	} {
		h.send(http.MethodPost, "/v2/frontier", key, bookSubmission(bookEpic, revision, tickets...)).
			refused(t, http.StatusConflict, "revision_conflict")
		empty(key)
	}

	// tk moves after the preview.
	h.child("warp/third-0004", ticket.StatusClosed, 3)
	message := h.send(http.MethodPost, "/v2/frontier", "tk-moved", bookSubmission(bookEpic, revision, admissible...)).
		refused(t, http.StatusConflict, "revision_conflict")
	if want := fmt.Sprintf("the book of %s is at revision %d, not %d: preview its frontier again", bookEpic, int64(revision)+1, int64(revision)); message != want {
		t.Fatalf("stale = %q, want %q", message, want)
	}
	empty("tk moved")

	// The host moves after the preview: a step launched by hand is no
	// longer admissible.
	frontier = h.bookFrontier(bookEpic)
	revision = frontier["revision"].(float64)
	h.launch("ticket/first-0002", "by-hand").expect(t, http.StatusAccepted, "")
	h.send(http.MethodPost, "/v2/frontier", "host-moved", bookSubmission(bookEpic, revision, admissible[:2]...)).
		refused(t, http.StatusConflict, "revision_conflict")
	if entries := h.queue()["entries"].([]any); len(entries) != 1 || entries[0].(map[string]any)["kind"] != "launch" {
		t.Fatalf("queue = %v, want only the launch", entries)
	}
	if moved := h.bookFrontier(bookEpic); moved["revision"].(float64) <= revision ||
		!reflect.DeepEqual(moved["admissible"], []any{"loom/second-0003"}) {
		t.Fatalf("after the launch: revision %v (was %v), admissible %v", moved["revision"], revision, moved["admissible"])
	}
}

// A generic ticket of the book is never admissible: tk's frontier leaves it
// out, and a submission naming it admits nothing.
func TestEpicFrontierLeavesOutGeneric(t *testing.T) {
	h := newBookHost(t)
	h.child("weft/generic-0002", ticket.StatusReady, 1, func(c *ticket.Ticket) {
		c.WorkflowKind = ticket.WorkflowGeneric
	})
	h.child("ticket/coding-0003", ticket.StatusReady, 2)
	h.mode("ticket/coding-0003", "hold")

	frontier := h.bookFrontier(bookEpic)
	if !reflect.DeepEqual(frontier["admissible"], []any{"ticket/coding-0003"}) ||
		!reflect.DeepEqual(frontierIDs(frontier), []any{"ticket/coding-0003"}) {
		t.Fatalf("frontier = %v, want ticket/coding-0003 alone", frontier)
	}
	h.send(http.MethodPost, "/v2/frontier", "with-generic",
		bookSubmission(bookEpic, frontier["revision"], "weft/generic-0002", "ticket/coding-0003")).
		refused(t, http.StatusConflict, "revision_conflict")
	if entries := h.queue()["entries"].([]any); len(entries) != 0 {
		t.Fatalf("queue = %v, want nothing admitted", entries)
	}
	submitted := h.send(http.MethodPost, "/v2/frontier", "coding", bookSubmission(bookEpic, frontier["revision"], "ticket/coding-0003"))
	submitted.expect(t, http.StatusAccepted, "frontier-response-epic.json")
	if entries := submitted.body["entries"].([]any); len(entries) != 1 || entries[0].(map[string]any)["ticket"] != "ticket/coding-0003" {
		t.Fatalf("entries = %v, want ticket/coding-0003 alone", entries)
	}
}
