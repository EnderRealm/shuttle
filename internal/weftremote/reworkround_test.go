package weftremote

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/ledger"
	"shuttle/internal/runner"
	"shuttle/internal/schedule"
	"shuttle/internal/tkclient"
	"shuttle/internal/tkclient/tkservertest"
)

// regroomFixture answers a note and assumes nothing.
const regroomFixture = `{
  "title": "Dark mode hides which tab is selected on the board",
  "why": "The regroomed why: the phone's tab bar gives the selected tab too little contrast in dark appearance.",
  "criteria": [{"text": "The regroomed criterion holds on the phone alone.", "test": "Switch tabs in dark mode."}],
  "assumptions": []
}`

// roundHost is a groom host whose example report has had its first groom and
// waits for a person's review, on the local store or on a tk server.
type roundHost struct {
	*groomHost
	id     string
	server *tkservertest.Server
}

func newRoundHost(t *testing.T, hosted bool) *roundHost {
	t.Helper()
	h := &roundHost{groomHost: newGroomHost(t)}
	t.Setenv("HOME", h.root)
	h.id = h.filed().ID
	if hosted {
		h.server = host(t, h.central, h.tkConfig)
	}
	h.writeFixture(groomFixture)
	h.pass(1)
	if got := h.report0(); got["state"] != "groomed" {
		t.Fatalf("the first groom left the report %v: %s", got, h.logs.String())
	}
	nextSecond()
	return h
}

// onBothStores runs f on the local store and on a tk server.
func onBothStores(t *testing.T, f func(t *testing.T, h *roundHost)) {
	t.Run("local", func(t *testing.T) { f(t, newRoundHost(t, false)) })
	t.Run("hosted", func(t *testing.T) { f(t, newRoundHost(t, true)) })
}

// nextSecond waits for tk, which dates a write to the second, to date the next
// one later than the last.
func nextSecond() {
	time.Sleep(time.Until(time.Now().Truncate(time.Second).Add(time.Second + 5*time.Millisecond)))
}

// pass is one pass of the groom worker, which is to launch runs groomer runs
// and leave nothing to retry.
func (h *roundHost) pass(runs int) {
	h.t.Helper()
	before := len(h.groomRuns())
	if !h.service.groomFiledReports(context.Background()) {
		h.t.Fatalf("the pass left a groom to retry: %s", h.logs.String())
	}
	if got := len(h.groomRuns()) - before; got != runs {
		h.t.Fatalf("the pass launched %d groomer runs, want %d: %s", got, runs, h.logs.String())
	}
}

// failingPass is a pass whose one groomer run writes no output.
func (h *roundHost) failingPass(done bool) {
	h.t.Helper()
	if err := os.Remove(h.fixture); err != nil && !os.IsNotExist(err) {
		h.t.Fatal(err)
	}
	before := len(h.groomRuns())
	if got := h.service.groomFiledReports(context.Background()); got != done {
		h.t.Fatalf("a failed groom left nothing to retry = %v, want %v: %s", got, done, h.logs.String())
	}
	if got := len(h.groomRuns()) - before; got != 1 {
		h.t.Fatalf("the failing pass launched %d runs, want 1", got)
	}
}

// reopen restarts the host process, its groomer with it.
func (h *roundHost) reopen() {
	h.t.Helper()
	h.restart()
	h.pipeline.Ledger, h.pipeline.Logger = h.store, h.service.log
	h.claim = (&schedule.Scheduler{Ledger: h.store, Loc: time.UTC}).Claim
	h.service.SetGroomer(func(ctx context.Context, reportID string) (string, error) {
		return h.pipeline.GroomReport(ctx, h.def, reportID, ledger.TriggerReport, h.claim)
	})
}

func (h *roundHost) call(method, path, bearer, key, body string) response {
	h.t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	h.service.ServeHTTP(rec, req)
	doc, _ := decode(h.t, rec.Body.Bytes()).(map[string]any)
	return response{code: rec.Code, replayed: rec.Header().Get("Idempotent-Replayed") == "true", body: doc, raw: rec.Body.String()}
}

func (h *roundHost) get(path string) response {
	h.t.Helper()
	return h.call(http.MethodGet, path, "secret-token", "", "")
}

func (h *roundHost) post(key, body string) response {
	h.t.Helper()
	return h.call(http.MethodPost, "/v2/tickets/"+h.id+"/report", "secret-token", key, body)
}

func (h *roundHost) detail() map[string]any {
	h.t.Helper()
	r := h.get("/v2/tickets/" + h.id)
	r.expect(h.t, http.StatusOK)
	return r.body["ticket"].(map[string]any)
}

func (h *roundHost) report0() map[string]any {
	h.t.Helper()
	return h.detail()["report"].(map[string]any)
}

// rounds are the report's, held to the fixtures' shape and to the order the
// contract keeps (§5.8).
func (h *roundHost) rounds() []map[string]any {
	t := h.t
	t.Helper()
	r := h.get("/v2/tickets/" + h.id + "/rework-rounds")
	r.expect(t, http.StatusOK, "rework-rounds.json", "rework-rounds-unanswered.json", "rework-rounds-unavailable.json", "rework-rounds-none.json")
	if r.body["ticket"] != h.id {
		t.Fatalf("rounds of %v, want %s", r.body["ticket"], h.id)
	}
	var rounds []map[string]any
	last := ""
	for i, v := range r.body["rounds"].([]any) {
		round := v.(map[string]any)
		reviewed, made := round["reviewed"].(map[string]any), round["made_at"].(string)
		if round["round"] != float64(i+1) || reviewed["updated"].(string) < last || made < reviewed["updated"].(string) {
			t.Fatalf("round %d is out of order: %s", i+1, r.raw)
		}
		sides := []map[string]any{reviewed}
		if answer, ok := round["answer"].(map[string]any); ok {
			if answer["updated"].(string) <= made || answer["groomed_at"].(string) <= made {
				t.Fatalf("round %d is answered no later than it was made: %s", i+1, r.raw)
			}
			last = answer["updated"].(string)
			sides = append(sides, answer)
		} else if i != len(r.body["rounds"].([]any))-1 {
			t.Fatalf("round %d is unanswered and not the last: %s", i+1, r.raw)
		}
		for _, side := range sides {
			if (side["proposal"] == nil) == (side["reason"] == nil) {
				t.Fatalf("round %d has a proposal and a reason, or neither: %v", i+1, side)
			}
		}
		rounds = append(rounds, round)
	}
	return rounds
}

func noteBody(note string, updated any) string {
	doc, _ := json.Marshal(map[string]any{"contract_version": ServiceVersion, "action": "rework", "note": note, "read_updated": updated})
	return string(doc)
}

// note sends the report back with note from the ticket as it reads now.
func (h *roundHost) note(key, note string) map[string]any {
	h.t.Helper()
	r := h.post(key, noteBody(note, h.detail()["updated"]))
	r.expect(h.t, http.StatusOK, "ticket-report-response-rework-note.json", "ticket.json")
	return r.body["ticket"].(map[string]any)
}

// said is what a detail says, as a round serves a proposal.
func said(detail map[string]any) map[string]any {
	return map[string]any{"title": detail["title"], "description": detail["description"], "acceptance": detail["acceptance"]}
}

// fixtureNote is the note of the contract's own request.
func fixtureNote(t *testing.T) string {
	t.Helper()
	var request map[string]any
	fixtureJSON(t, "ticket-report-request-rework-note.json", &request)
	return request["note"].(string)
}

// fixtureRefusal is an error fixture's message, about id in place of its own
// ticket.
func (h *roundHost) fixtureRefusal(name string) string {
	h.t.Helper()
	var doc map[string]any
	fixtureJSON(h.t, name, &doc)
	return strings.NewReplacer("weft/example-inbox-order-6c8d", h.id, "h-studio-7c41e09a", h.service.hostID).
		Replace(doc["error"].(map[string]any)["message"].(string))
}

// reviewInput is what the newest groomer run was given to answer.
func (h *roundHost) reviewInput() (review map[string]any, words, prompt string) {
	h.t.Helper()
	dir := h.groomRuns()[0].RunDir.String
	for name, into := range map[string]any{"review.json": &review, "report.json": &struct{ Words *string }{&words}} {
		data, err := os.ReadFile(filepath.Join(dir, "inputs", name))
		if err != nil {
			h.t.Fatal(err)
		}
		if err := json.Unmarshal(data, into); err != nil {
			h.t.Fatal(err)
		}
	}
	data, err := os.ReadFile(filepath.Join(dir, "prompt.md"))
	if err != nil {
		h.t.Fatal(err)
	}
	return review, words, string(data)
}

// A groomed report sent back with a note is groomed again on the note, the
// proposal it was made on and the person's unchanged words, and comes back to
// review. A client that knows nothing of it reads both versions beside the note
// from the rounds, in order, through a second round, a restart and a later edit.
func TestReworkNoteIsGroomedAndBothVersionsRead(t *testing.T) {
	onBothStores(t, func(t *testing.T, h *roundHost) {
		first := h.detail()
		if rounds := h.rounds(); len(rounds) != 0 {
			t.Fatalf("a report with no note has rounds %v", rounds)
		}
		note := fixtureNote(t)
		moved := h.note("note-1", note)
		report := moved["report"].(map[string]any)
		if report["state"] != "grooming" || report["groomed_at"] != nil || report["rework_at"] != nil || moved["status"] != "backlog" ||
			!sameReport(first, moved, "state", "groomed_at") || !reflect.DeepEqual(said(moved), said(first)) {
			t.Fatalf("after the note = %v, was %v", moved, first)
		}
		rounds := h.rounds()
		if len(rounds) != 1 || rounds[0]["note"] != note || rounds[0]["answer"] != nil || rounds[0]["made_at"] != moved["updated"] ||
			!reflect.DeepEqual(rounds[0]["reviewed"], map[string]any{"updated": first["updated"], "proposal": said(first), "reason": nil}) {
			t.Fatalf("rounds after the note = %v", rounds)
		}

		h.writeFixture(regroomFixture)
		h.pass(1)
		review, words, prompt := h.reviewInput()
		if !reflect.DeepEqual(review, map[string]any{"note": note, "reviewed": said(first)}) || words != reportWords {
			t.Fatalf("the groomer was given %v and the words %q", review, words)
		}
		if !strings.Contains(prompt, "./inputs/review.json") || strings.Contains(prompt, "waiting on me") {
			t.Fatalf("the run contract does not name the review, or quotes the note:\n%s", prompt)
		}
		second := h.detail()
		report = second["report"].(map[string]any)
		if report["state"] != "groomed" || report["words"] != reportWords || second["title"] != "Dark mode hides which tab is selected on the board" ||
			!toReview(second) || !sameReport(first, second, "groomed_at") {
			t.Fatalf("after the answer = %v", second)
		}
		if _, design, _, _ := ticket.BodySections(h.ticket().Body); design != "" {
			t.Errorf("a groom that assumed nothing left the last one's design %q", design)
		}
		answer := map[string]any{"updated": second["updated"], "groomed_at": report["groomed_at"], "proposal": said(second), "reason": nil}
		if rounds = h.rounds(); !reflect.DeepEqual(rounds[0]["answer"], answer) {
			t.Fatalf("answer = %v, want %v", rounds[0]["answer"], answer)
		}
		h.pass(0)

		nextSecond()
		h.note("note-2", "Second note.")
		h.writeFixture(groomFixture)
		h.pass(1)
		third := h.detail()
		nextSecond()
		edited := h.ticket()
		edited.Title = "Retitled by hand"
		if err := ticket.NewMultiStore(filepath.Join(h.central, "tickets")).Update(edited); err != nil {
			t.Fatal(err)
		}
		h.reopen()
		rounds = h.rounds()
		if len(rounds) != 2 || rounds[0]["note"] != note || rounds[1]["note"] != "Second note." ||
			!reflect.DeepEqual(rounds[0]["answer"], answer) ||
			!reflect.DeepEqual(rounds[1]["reviewed"].(map[string]any)["proposal"], said(second)) ||
			!reflect.DeepEqual(rounds[1]["answer"].(map[string]any)["proposal"], said(third)) {
			t.Fatalf("rounds after the second = %v", rounds)
		}
	})
}

// The note and the proposals of a round are read from the rounds alone: the
// rework, the groomer's start and its answer are each a catalog event with
// nothing of them, and no log, ledger run, ticket field or other read has them.
func TestReworkNoteIsNowhereElse(t *testing.T) {
	h := newRoundHost(t, false)
	const secret = "note-marker-4417"
	old := h.detail()["title"].(string)
	server := httptest.NewServer(h.service)
	t.Cleanup(server.Close)
	events := openStream(t, server, "")
	events.next(t)
	catalogEvent := func(step string) {
		t.Helper()
		if _, err := h.service.syncCatalog(); err != nil {
			t.Fatal(err)
		}
		ev := events.next(t)
		var keys map[string]any
		if err := json.Unmarshal([]byte(ev.data), &keys); err != nil {
			t.Fatal(err)
		}
		if ev.name != "catalog" || keySet(keys) != "catalog_revision,contract_version,project,seq,ts" || keys["project"] != "weft" {
			t.Fatalf("%s wrote event %s %s, want one catalog event", step, ev.name, ev.data)
		}
	}
	moved := h.note("note", secret)
	catalogEvent("the rework")
	h.failingPass(false)
	catalogEvent("the groomer's start")
	nextSecond()
	h.writeFixture(regroomFixture)
	h.pass(1)
	catalogEvent("the answer")

	runs, err := json.Marshal(h.groomRuns())
	if err != nil {
		t.Fatal(err)
	}
	moveAnswer, _ := json.Marshal(moved)
	for where, text := range map[string]string{
		"the move's response": string(moveAnswer), "the detail": h.get("/v2/tickets/" + h.id).raw, "the listing": h.get("/v2/tickets?project=weft").raw,
		"the ticket": serialized(t, h.ticket()), "the log": h.logs.String(), "a run's row": string(runs),
	} {
		if strings.Contains(text, secret) {
			t.Errorf("%s carries the note", where)
		}
		if where != "the move's response" && strings.Contains(text, old) {
			t.Errorf("%s carries the reviewed proposal", where)
		}
	}
	if strings.Contains(h.logs.String(), "The regroomed") {
		t.Errorf("the log carries the answer")
	}
	if rounds := h.rounds(); rounds[0]["note"] != secret || rounds[0]["reviewed"].(map[string]any)["proposal"].(map[string]any)["title"] != old {
		t.Fatalf("rounds = %v", rounds)
	}
}

// A stale, unauthorized, repeated or malformed note is refused in the
// contract's order and leaves the round that stands, and the ticket, alone.
func TestReworkNoteRefusals(t *testing.T) {
	h := newRoundHost(t, false)
	read := h.detail()["updated"].(string)
	body := noteBody("First.", read)
	path := "/v2/tickets/" + h.id
	for _, bearer := range []string{"", "wrong", reportToken} {
		learned := learn(decode(t, fixtureBytes(t, "error-unauthorized.json")))
		for _, r := range []response{
			h.call(http.MethodPost, path+"/report", bearer, "unauthorized", body), h.call(http.MethodGet, path+"/rework-rounds", bearer, "", ""),
		} {
			r.refused(t, http.StatusUnauthorized, "unauthorized")
			learned.check(t, "unauthorized", r.body)
		}
	}
	raw := func(note string) string {
		return `{"contract_version":"` + ServiceVersion + `","action":"rework","note":` + note + `,"read_updated":"` + read + `"}`
	}
	overTwo := strings.Repeat("é", maxReworkNoteBytes/2) + "é"
	blank := h.fixtureRefusal("error-rework-note-blank.json")
	for name, c := range map[string]struct{ body, message string }{
		"blank":           {noteBody(" \n\t", read), blank},
		"empty":           {noteBody("", read), blank},
		"null":            {raw("null"), "a rework's note is not a string of UTF-8: leave the key out for a rework without one"},
		"not a string":    {raw("7"), "a rework's note is not a string of UTF-8: leave the key out for a rework without one"},
		"not UTF-8":       {raw("\"\xff\""), "a rework's note is not a string of UTF-8: leave the key out for a rework without one"},
		"too long":        {noteBody(overTwo, read), h.fixtureRefusal("error-rework-note-too-long.json")},
		"on another move": {strings.Replace(body, "rework", "close", 1), h.fixtureRefusal("error-rework-note-on-move.json")},
	} {
		if got := h.post("malformed-"+name, c.body).refused(t, http.StatusBadRequest, "malformed"); got != c.message {
			t.Errorf("%s: message %q, want %q", name, got, c.message)
		}
	}
	gone := "/v2/tickets/weft/example-gone-0c1d"
	h.call(http.MethodPost, gone+"/report", "secret-token", "gone", body).refused(t, http.StatusNotFound, "ticket_not_found")
	if got := h.get(gone+"/rework-rounds").refused(t, http.StatusNotFound, "ticket_not_found"); got != h.fixtureRefusal("error-rework-rounds-not-found.json") {
		t.Errorf("rounds of a missing ticket: %q", got)
	}
	if rounds, state := h.rounds(), h.report0()["state"]; len(rounds) != 0 || state != "groomed" {
		t.Fatalf("the refused notes left the report %v with rounds %v", state, rounds)
	}

	sent := h.post("first", body)
	sent.expect(t, http.StatusOK)
	if again := h.post("first", body); !again.replayed || again.raw != sent.raw {
		t.Errorf("a retry under its key = %v %s", again.replayed, again.raw)
	}
	h.post("first", noteBody("Another.", read)).refused(t, http.StatusUnprocessableEntity, "idempotency_key_reused")
	moved := h.detail()["updated"].(string)
	stale := strings.NewReplacer("2026-10-02T18:20:18.000Z", moved, "2026-10-02T18:13:40.000Z", read).Replace(h.fixtureRefusal("error-rework-note-stale.json"))
	if got := h.post("second", body).refused(t, http.StatusConflict, "revision_conflict"); got != stale {
		t.Errorf("the same body under a new key: %q, want %q", got, stale)
	}
	if got := h.post("third", noteBody("First.", moved)).refused(t, http.StatusConflict, "move_not_admitted"); got != h.fixtureRefusal("error-rework-note-grooming.json") {
		t.Errorf("a note while grooming: %q", got)
	}
	if rounds := h.rounds(); len(rounds) != 1 || rounds[0]["note"] != "First." {
		t.Fatalf("rounds = %v, want the first note's alone", rounds)
	}
	h.pass(1)
	h.pass(0)

	// The bound is on bytes, and a note as long as it is kept whole.
	nextSecond()
	longest := strings.Repeat("é", maxReworkNoteBytes/2)
	h.note("longest", longest)
	if rounds := h.rounds(); len(rounds) != 2 || rounds[1]["note"] != longest {
		t.Fatalf("a note of %d bytes is not kept as sent", len(longest))
	}
}

// A finding has no groomer to answer a note, and no rounds.
func TestReworkNoteOnAFindingIsRefused(t *testing.T) {
	h := newRoundHost(t, false)
	finding, err := ticket.CreateDiscovery(ticket.NewMultiStore(filepath.Join(h.central, "tickets")), ticket.DiscoveryRequest{
		FindingKey: "finding-1", Ticket: &ticket.Ticket{ID: "weft/finding-0013", Title: "A finding", Status: ticket.StatusBacklog,
			Type: ticket.TypeBug, Priority: 2, Body: criterionBody},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := finding.Ticket.ID
	path := "/v2/tickets/" + id
	updated := h.get(path).body["ticket"].(map[string]any)["updated"]
	about := func(name string) string {
		return strings.ReplaceAll(h.fixtureRefusal(name), "ticket/verify-calls-test-unverified", id)
	}
	got := h.call(http.MethodPost, path+"/report", "secret-token", "finding", noteBody("Why?", updated)).refused(t, http.StatusConflict, "not_a_report")
	if want := about("error-rework-note-finding.json"); got != want {
		t.Errorf("a note on a finding: %q, want %q", got, want)
	}
	if got, want := h.get(path+"/rework-rounds").refused(t, http.StatusConflict, "not_a_report"), about("error-rework-rounds-finding.json"); got != want {
		t.Errorf("a finding's rounds: %q, want %q", got, want)
	}
	h.call(http.MethodPost, path+"/report", "secret-token", "plain", reportBody("rework", updated)).expect(t, http.StatusOK)
}

// A host serves rework_notes where it has a groomer, and one without takes no
// note, serves no rounds and is as complete as it was.
func TestReworkNotesCapability(t *testing.T) {
	h := newRoundHost(t, false)
	declared := func() (any, any) {
		service := h.get("/v2/service").body["service"].(map[string]any)
		listed := undeclared(service["capabilities"].([]any), ticketCorrectCapability)
		return listed[len(listed)-1], service["conformance"]
	}
	var serving map[string]any
	fixtureJSON(t, "service-rework-notes.json", &serving)
	fixture := serving["service"].(map[string]any)["capabilities"].([]any)
	got, conforms := declared()
	if !reflect.DeepEqual(got, fixture[len(fixture)-1]) {
		t.Errorf("with a groomer rework_notes = %v, service-rework-notes.json has %v", got, fixture[len(fixture)-1])
	}
	before := serialized(t, h.ticket())
	body := noteBody("Why?", h.detail()["updated"])
	h.service.SetGroomer(nil)
	got, still := declared()
	if !reflect.DeepEqual(got, map[string]any{"id": reworkNotesCapability, "state": "not_served", "reason": reworkNotesUnserved}) || still != conforms {
		t.Errorf("without a groomer rework_notes = %v, conformance %v, was %v", got, still, conforms)
	}
	want, _ := h.service.notServedMessage(h.service.capabilities(), reworkNotesCapability)
	if got := h.post("unserved", body).refused(t, http.StatusNotImplemented, "capability_not_served"); got != want+"; nothing written" {
		t.Errorf("a note: %q", got)
	}
	if got := h.get("/v2/tickets/"+h.id+"/rework-rounds").refused(t, http.StatusNotImplemented, "capability_not_served"); got != want {
		t.Errorf("the rounds: %q", got)
	}
	if serialized(t, h.ticket()) != before {
		t.Errorf("a note that is not served wrote the ticket")
	}
}

// An older client's rework, with no note, is the session it was: in rework, no
// round, no groomer.
func TestReworkWithoutANoteStaysASession(t *testing.T) {
	h := newRoundHost(t, false)
	var request map[string]any
	fixtureJSON(t, "ticket-report-request-rework.json", &request)
	if _, carries := request["note"]; carries {
		t.Fatal("ticket-report-request-rework.json carries a note")
	}
	request["read_updated"] = h.detail()["updated"]
	body, _ := json.Marshal(request)
	r := h.post("rework", string(body))
	r.expect(t, http.StatusOK, "ticket-report-response-rework.json", "ticket.json")
	if report := r.body["ticket"].(map[string]any)["report"].(map[string]any); report["state"] != "rework" || !recent(report["rework_at"]) {
		t.Fatalf("after a rework with no note = %v", report)
	}
	if _, carries := h.ticket().Extra[reportRoundField]; carries || len(h.rounds()) != 0 {
		t.Fatalf("a rework with no note is a round")
	}
	h.pass(0)
	h.post("return", reportBody("return", h.detail()["updated"])).expect(t, http.StatusOK)
	h.pass(0)
}

// An undo before the groomer starts puts the report back as it was and
// withdraws the round, whose number the next note takes. A groomer the gate
// holds back has not started. Once it has, the undo is refused from the move's
// own response and from a fresh read, and the round stands.
func TestReworkNoteUndo(t *testing.T) {
	onBothStores(t, func(t *testing.T, h *roundHost) {
		h.note("note-1", "Kept.")
		h.pass(1)
		nextSecond()
		before, ticketBefore := h.detail(), h.ticket()
		moved := h.note("note-2", "Withdrawn.")
		if err := h.store.Pause(h.def.Name); err != nil {
			t.Fatal(err)
		}
		if h.service.groomFiledReports(context.Background()) {
			t.Fatal("a paused groomer left nothing to retry")
		}
		h.post("undo", reportBody("undo", moved["updated"])).expect(t, http.StatusOK, "ticket-report-response-undo-rework-note.json", "ticket.json")
		if err := h.store.Resume(h.def.Name); err != nil {
			t.Fatal(err)
		}
		after, ticketAfter := h.detail(), h.ticket()
		delete(before, "updated")
		delete(after, "updated")
		ticketAfter.Updated = ticketBefore.Updated
		delete(ticketBefore.Extra, reportUndoField)
		if !reflect.DeepEqual(after, before) || serialized(t, ticketAfter) != serialized(t, ticketBefore) {
			t.Fatalf("after the undo:\n%s\nwas:\n%s", serialized(t, ticketAfter), serialized(t, ticketBefore))
		}
		if rounds := h.rounds(); len(rounds) != 1 || rounds[0]["note"] != "Kept." || rounds[0]["answer"] == nil {
			t.Fatalf("rounds after the undo = %v", rounds)
		}
		h.pass(0)

		nextSecond()
		moved = h.note("note-3", "Stands.")
		h.failingPass(false)
		started := h.detail()
		if started["updated"].(string) <= moved["updated"].(string) || started["report"].(map[string]any)["state"] != "grooming" {
			t.Fatalf("the start left %v, the note %v", started["updated"], moved["updated"])
		}
		fromMove := strings.NewReplacer("2026-10-02T18:20:18.000Z", started["updated"].(string), "2026-10-02T18:20:15.000Z", moved["updated"].(string)).
			Replace(h.fixtureRefusal("error-rework-note-undo-started.json"))
		if got := h.post("undo-late", reportBody("undo", moved["updated"])).refused(t, http.StatusConflict, "revision_conflict"); got != fromMove {
			t.Errorf("an undo from the move's response: %q, want %q", got, fromMove)
		}
		if got := h.post("undo-fresh", reportBody("undo", started["updated"])).refused(t, http.StatusConflict, "no_move_to_undo"); got != h.fixtureRefusal("error-rework-note-no-undo.json") {
			t.Errorf("an undo from a fresh read: %q", got)
		}
		h.writeFixture(regroomFixture)
		h.pass(1)
		h.post("undo-answered", reportBody("undo", h.detail()["updated"])).refused(t, http.StatusConflict, "no_move_to_undo")
		if rounds := h.rounds(); len(rounds) != 2 || rounds[1]["note"] != "Stands." || rounds[1]["answer"] == nil {
			t.Fatalf("rounds after the refused undos = %v", rounds)
		}
	})
}

// Each round has its own attempts: a failed groom is run again on the same
// note, three times, then by hand, and the next note starts over.
func TestReworkRoundAttempts(t *testing.T) {
	h := newRoundHost(t, false)
	h.note("note-1", "First.")
	for i := range maxGroomAttempts {
		h.failingPass(i == maxGroomAttempts-1)
		if review, _, _ := h.reviewInput(); review["note"] != "First." {
			t.Fatalf("attempt %d was given %v", i+1, review)
		}
	}
	if n := strings.Count(h.logs.String(), "retries exhausted"); n != 1 {
		t.Fatalf("retries exhausted is logged %d times, want once", n)
	}
	h.writeFixture(regroomFixture)
	h.pass(0)
	if rounds, state := h.rounds(), h.report0()["state"]; state != "grooming" || rounds[0]["answer"] != nil {
		t.Fatalf("after the last attempt the report is %v with rounds %v", state, rounds)
	}
	if _, err := h.pipeline.GroomReport(context.Background(), h.def, reportID, ledger.TriggerManual, h.claim); err != nil {
		t.Fatalf("groom by hand: %v", err)
	}
	if rounds := h.rounds(); rounds[0]["answer"] == nil {
		t.Fatalf("rounds after the groom by hand = %v", rounds)
	}
	if stored := h.stored(reportID); stored.GroomAttempts != 1 {
		t.Errorf("the report's first groom has %d attempts, want its own 1", stored.GroomAttempts)
	}
	nextSecond()
	h.note("note-2", "Second.")
	h.failingPass(false)
	h.writeFixture(groomFixture)
	h.pass(1)
	if rounds := h.rounds(); len(rounds) != 2 || rounds[1]["answer"] == nil {
		t.Fatalf("rounds after the second = %v", rounds)
	}
}

// A prior revision the ledger holds no more, or cannot read, is served as null
// with the reason, and the round keeps its place, its note and its times.
func TestReworkRoundsServeAnUnavailableRevision(t *testing.T) {
	h := newRoundHost(t, false)
	h.note("note-1", "First.")
	h.writeFixture(regroomFixture)
	h.pass(1)
	nextSecond()
	h.note("note-2", "Second.")
	h.pass(1)
	want := h.rounds()
	db := (&studio{serviceFixture: &serviceFixture{root: h.root}, t: t}).exec
	db(`UPDATE snag_rework_rounds SET reviewed_proposal=NULL WHERE note='First.'`)
	db(`UPDATE snag_rework_rounds SET answer_proposal='{' WHERE note='Second.'`)
	var fixture struct {
		Rounds []struct {
			Reviewed struct{ Updated, Reason string }
		}
	}
	fixtureJSON(t, "rework-rounds-unavailable.json", &fixture)
	lost := fixture.Rounds[0].Reviewed
	for _, side := range []map[string]any{want[0]["reviewed"].(map[string]any), want[1]["answer"].(map[string]any)} {
		side["proposal"], side["reason"] = nil, strings.ReplaceAll(lost.Reason, lost.Updated, side["updated"].(string))
	}
	if got := h.rounds(); !reflect.DeepEqual(got, want) {
		t.Fatalf("rounds = %v, want %v", got, want)
	}
}

// A note is durable before its ticket moves. One the ticket never took is
// listed nowhere and groomed never; one the ticket took while its answer to the
// client was lost is groomed, and the client's retry adds no other.
func TestReworkNoteRecoversFromACrashInTheMove(t *testing.T) {
	onBothStores(t, func(t *testing.T, h *roundHost) {
		round, err := newReworkRound(h.ticket(), "Never taken.")
		if err != nil {
			t.Fatal(err)
		}
		if err := h.store.PutReworkRound(round); err != nil {
			t.Fatal(err)
		}
		if rounds := h.rounds(); len(rounds) != 0 {
			t.Fatalf("a round no ticket carries is listed: %v", rounds)
		}
		h.pass(0)

		db := (&studio{serviceFixture: &serviceFixture{root: h.root}, t: t}).exec
		db(`CREATE TRIGGER crash BEFORE INSERT ON weft_requests BEGIN SELECT RAISE(FAIL, 'crashed'); END`)
		body := noteBody("Taken.", h.detail()["updated"])
		if r := h.post("crashed", body); r.code != http.StatusInternalServerError {
			t.Fatalf("a move whose record fails = %d %s", r.code, r.raw)
		}
		db(`DROP TRIGGER crash`)
		select {
		case <-h.service.groomWake:
		default:
			t.Error("the round on the ticket woke no groomer")
		}
		h.reopen()
		h.post("crashed", body).refused(t, http.StatusConflict, "revision_conflict")
		h.pass(1)
		if rounds := h.rounds(); len(rounds) != 1 || rounds[0]["note"] != "Taken." || rounds[0]["answer"] == nil {
			t.Fatalf("rounds = %v, want the one the ticket took, answered", rounds)
		}
	})
}

// A run that failed after its ticket write is recorded from the ticket on the
// next pass, matched to its round, and its answer is served before then.
func TestReworkAnswerRecoversFromACrashAfterTheTicketWrite(t *testing.T) {
	h := newRoundHost(t, false)
	h.note("note-1", "First.")
	h.writeFixture(regroomFixture)
	db := (&studio{serviceFixture: &serviceFixture{root: h.root}, t: t}).exec
	db(`CREATE TRIGGER crash BEFORE UPDATE OF answer_updated ON snag_rework_rounds BEGIN SELECT RAISE(FAIL, 'crashed'); END`)
	if h.service.groomFiledReports(context.Background()) {
		t.Fatal("a groom whose record failed left nothing to retry")
	}
	db(`DROP TRIGGER crash`)
	want := h.rounds()
	if want[0]["answer"] == nil || h.report0()["state"] != "groomed" {
		t.Fatalf("the ticket's answer is not served: %v", want)
	}
	h.reopen()
	h.pass(0)
	stored, err := h.store.ReworkRound(h.ticket().Extra[reportRoundField])
	if err != nil || !stored.Answered() {
		t.Fatalf("the round is not recorded from the ticket: %+v %v", stored, err)
	}
	if got := h.rounds(); !reflect.DeepEqual(got, want) {
		t.Fatalf("rounds once recorded = %v, were %v", got, want)
	}
}

// markGroomed marks the report groomed in tk, as a person can.
func (h *roundHost) markGroomed() {
	h.t.Helper()
	nextSecond()
	marked := h.ticket()
	marked.Extra[reportStateField], marked.Extra[reportGroomedAtField] = reportStateGroomed, formatTime(time.Now())
	if err := ticket.NewMultiStore(filepath.Join(h.central, "tickets")).Update(marked); err != nil {
		h.t.Fatal(err)
	}
}

// A report a person marked groomed in tk leaves its note unanswered. The next
// note closes that round, with no proposal and why, so only the last waits; an
// undo of that note leaves the round as it was.
func TestReworkRoundPassedOverIsClosed(t *testing.T) {
	h := newRoundHost(t, false)
	h.note("note-1", "Passed over.")
	h.failingPass(false)
	h.markGroomed()
	h.pass(0)
	unanswered := h.rounds()
	nextSecond()
	moved := h.note("note-undone", "Undone.")
	h.post("undo", reportBody("undo", moved["updated"])).expect(t, http.StatusOK)
	if rounds := h.rounds(); !reflect.DeepEqual(rounds, unanswered) {
		t.Fatalf("rounds after the undo = %v, were %v", rounds, unanswered)
	}
	if rounds := h.rounds(); rounds[0]["answer"] != nil {
		t.Fatalf("a mark by hand reads as an answer: %v", rounds)
	}
	nextSecond()
	h.note("note-2", "Answered.")
	h.writeFixture(regroomFixture)
	h.pass(1)
	rounds := h.rounds()
	first, _ := rounds[0]["answer"].(map[string]any)
	if len(rounds) != 2 || first == nil || first["proposal"] != nil || !strings.Contains(first["reason"].(string), "without its groomer answering") ||
		rounds[1]["answer"].(map[string]any)["proposal"] == nil {
		t.Fatalf("rounds = %v", rounds)
	}
}

// A note the tk server refuses, because another client changed the ticket under
// it, is a conflict that adds no round.
func TestHostedReworkNoteRaced(t *testing.T) {
	h := newRoundHost(t, true)
	body := noteBody("Raced.", h.detail()["updated"])
	reached := onPost(h.server, 0, func(http.ResponseWriter, *http.Request) bool {
		h.server.Call(tkclient.ToolEdit, map[string]any{"id": h.id, "priority": 1})
		return false
	})
	h.post("raced", body).refused(t, http.StatusConflict, "revision_conflict")
	if !reached() {
		t.Fatal("no write reached the tk server")
	}
	h.server.Intercept(nil)
	if rounds, state := h.rounds(), h.report0()["state"]; len(rounds) != 0 || state != "groomed" {
		t.Fatalf("the refused note left the report %v with rounds %v", state, rounds)
	}
	h.pass(0)
	nextSecond()
	h.note("again", "Again.")
	if rounds := h.rounds(); len(rounds) != 1 || rounds[0]["note"] != "Again." {
		t.Fatalf("rounds = %v, want the second note as round 1", rounds)
	}
}

// A note that conflicts, or whose write never reaches the ticket, leaves the
// round before it unanswered as it was, and the report still groomed for that
// round once the ticket is put back to grooming.
func TestReworkNoteNotTakenLeavesTheRoundBefore(t *testing.T) {
	h := newRoundHost(t, true)
	h.note("note-1", "First.")
	h.failingPass(false)
	h.markGroomed()
	want := h.rounds()
	body := noteBody("Refused.", h.detail()["updated"])
	onPost(h.server, 0, func(http.ResponseWriter, *http.Request) bool {
		h.server.Call(tkclient.ToolEdit, map[string]any{"id": h.id, "priority": 1})
		return false
	})
	h.post("raced", body).refused(t, http.StatusConflict, "revision_conflict")
	onPost(h.server, 0, func(http.ResponseWriter, *http.Request) bool { panic(http.ErrAbortHandler) })
	if r := h.post("never-sent", noteBody("Lost.", h.detail()["updated"])); r.code != http.StatusInternalServerError {
		t.Fatalf("a note the tk server never took = %d %s", r.code, r.raw)
	}
	h.server.Intercept(nil)
	if rounds := h.rounds(); !reflect.DeepEqual(rounds, want) || rounds[0]["answer"] != nil {
		t.Fatalf("rounds after the notes not taken = %v, were %v", rounds, want)
	}
	h.pass(0)
	h.server.Call(tkclient.ToolEdit, map[string]any{"id": h.id, "set": map[string]string{reportStateField: reportStateGrooming}})
	h.writeFixture(regroomFixture)
	h.pass(1)
	if review, _, _ := h.reviewInput(); review["note"] != "First." {
		t.Fatalf("the groomer was given %v, want the first note", review)
	}
	if rounds := h.rounds(); len(rounds) != 1 || rounds[0]["answer"] == nil {
		t.Fatalf("rounds = %v, want the first answered", rounds)
	}
}

// A note not taken on a report whose first groom the ledger has not recorded
// leaves that groom to record. One taken ends it, and the pass runs the groomer
// for the round once.
func TestReworkNoteAndAnUnrecordedFirstGroom(t *testing.T) {
	h := newRoundHost(t, true)
	db := (&studio{serviceFixture: &serviceFixture{root: h.root}, t: t}).exec
	db(`UPDATE snag_reports SET groomed_at=NULL`)
	onPost(h.server, 0, func(http.ResponseWriter, *http.Request) bool {
		h.server.Call(tkclient.ToolEdit, map[string]any{"id": h.id, "priority": 1})
		return false
	})
	h.post("raced", noteBody("Refused.", h.detail()["updated"])).refused(t, http.StatusConflict, "revision_conflict")
	h.server.Intercept(nil)
	if at := h.stored(reportID).GroomedAt; at != "" {
		t.Fatalf("a refused note recorded the first groom at %s", at)
	}
	nextSecond()
	h.note("taken", "Taken.")
	h.failingPass(false)
	if stored := h.stored(reportID); stored.GroomedAt == "" || stored.GroomAttempts != 1 {
		t.Fatalf("stored = %+v, want the first groom over in its one attempt", stored)
	}
	h.writeFixture(regroomFixture)
	h.pass(1)
	h.pass(0)
}

// The last attempt's answer is recorded from the ticket on the next pass though
// its record failed, and one that drafted an answer the ticket never took
// launches no fourth run.
func TestReworkLastAttemptIsRecordedWithoutAnother(t *testing.T) {
	h := newRoundHost(t, false)
	h.note("note-1", "First.")
	h.failingPass(false)
	h.failingPass(false)
	h.writeFixture(regroomFixture)
	db := (&studio{serviceFixture: &serviceFixture{root: h.root}, t: t}).exec
	db(`CREATE TRIGGER crash BEFORE UPDATE OF answer_updated ON snag_rework_rounds BEGIN SELECT RAISE(FAIL, 'crashed'); END`)
	if h.service.groomFiledReports(context.Background()) {
		t.Fatal("the last attempt's unrecorded answer is not left to the next pass")
	}
	db(`DROP TRIGGER crash`)
	if strings.Contains(h.logs.String(), "retries exhausted") {
		t.Error("a groom the ticket holds is logged as exhausted in grooming")
	}
	want := h.rounds()
	h.pass(0)
	if stored, err := h.store.ReworkRound(h.ticket().Extra[reportRoundField]); err != nil || !stored.Answered() || stored.Attempts != maxGroomAttempts {
		t.Fatalf("the round is not recorded from the ticket: %+v %v", stored, err)
	}
	nextSecond()
	h.post("rework", reportBody("rework", h.detail()["updated"])).expect(t, http.StatusOK)
	h.post("return", reportBody("return", h.detail()["updated"])).expect(t, http.StatusOK)
	if rounds := h.rounds(); !reflect.DeepEqual(rounds, want) {
		t.Fatalf("rounds after a rework and return = %v, were %v", rounds, want)
	}

	nextSecond()
	h.note("note-2", "Second.")
	db(`UPDATE snag_rework_rounds SET attempts=3, answer_groomed_at='2026-10-02T18:23:50.000Z', answer_proposal='{"title":"Never written"}' WHERE note='Second.'`)
	h.pass(0)
	if rounds, state := h.rounds(), h.report0()["state"]; state != "grooming" || rounds[1]["answer"] != nil {
		t.Fatalf("after a draft the ticket never took the report is %v with rounds %v", state, rounds)
	}
}

// A start the tk server does not answer is logged as that: no model ran and
// nothing was groomed.
func TestHostedReworkStartUnanswered(t *testing.T) {
	h := newRoundHost(t, true)
	h.note("note", "Why?")
	h.writeFixture(regroomFixture)
	onPost(h.server, 0, func(_ http.ResponseWriter, r *http.Request) bool {
		h.server.Cut(r)
		return true
	})
	if h.service.groomFiledReports(context.Background()) {
		t.Fatal("a groom whose start was unanswered left nothing to retry")
	}
	h.server.Intercept(nil)
	if logs := h.logs.String(); strings.Contains(logs, "may be groomed") || !strings.Contains(logs, "failed before the model ran, and the rework on "+h.id+" may no longer be undone") {
		t.Fatalf("log of an unanswered start:\n%s", logs)
	}
	h.pass(1)
}

// An undo that lands between a run's claim and its start wins: the run fails
// before the model is launched and writes nothing.
func TestReworkUndoneBeforeTheStart(t *testing.T) {
	h := newRoundHost(t, false)
	moved := h.note("note", "Undone.")
	claim := h.claim
	h.claim = func(agent string, at time.Time, trigger string) (*ledger.Run, string, error) {
		row, skipped, err := claim(agent, at, trigger)
		h.post("undo", reportBody("undo", moved["updated"])).expect(t, http.StatusOK)
		return row, skipped, err
	}
	if h.service.groomFiledReports(context.Background()) {
		t.Fatal("the run whose rework was undone reads as done")
	}
	h.claim = claim
	if run := h.groomRuns()[0]; run.Status != ledger.StatusFailed || run.SessionID.Valid {
		t.Fatalf("the run is %s with session %v, want it failed before the model", run.Status, run.SessionID)
	}
	if got := h.ticket().Extra; got[reportStateField] != runner.ReportStateGroomed || got[reportRoundField] != "" {
		t.Fatalf("the ticket holds %v, want the report as the undo left it", got)
	}
	h.pass(0)
}
