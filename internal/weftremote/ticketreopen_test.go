package weftremote

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/observer"
)

// tk is the book host's ticket store.
func (o *observedStudio) tk() *ticket.MultiStore {
	return ticket.NewMultiStore(filepath.Join(o.central, "tickets"))
}

// act claims an action of the kind against the entry, makes its write in tk,
// and settles it applied with the reference the write's receipt gives, as an
// observer run does.
func (o *observedStudio) act(entry, name string, action observer.Action, write func() *ticket.ActionResult) string {
	o.t.Helper()
	action.Envelope = observer.Envelope{ContractVersion: observer.ContractVersion}
	action.Identity, action.ID, action.QuestionID = harness, harness.Qualify(name), entry
	action.Body, action.Evidence = "The evidence says so.", []observer.Source{{Kind: "file", Ref: "tickets.jsonl"}}
	if _, err := o.held.Claim(context.Background(), o.request(), &action); err != nil {
		o.t.Fatal(err)
	}
	result := write()
	if _, err := o.held.Settle(context.Background(), o.request(), &observer.Receipt{
		Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: harness, ActionID: action.ID,
		Status: observer.ReceiptSettled, Outcome: observer.ReceiptApplied, Reference: result.Ticket.ID + "@" + result.Receipt.At,
		At: result.Receipt.At,
	}); err != nil {
		o.t.Fatal(err)
	}
	return action.ID
}

// reopen lands the book's step, reads its effect absent under a live
// experiment and reopens it as the observer does: the entry and the reopen
// action.
func (o *observedStudio) reopen(id string) (entry, action string) {
	o.t.Helper()
	o.land(id)
	entry = o.ask("unflagged", id, "New tickets stop being flagged.")
	o.activate(entry, id)
	o.assess(entry, observer.OutcomeEffectAbsent, "Three of nine are still flagged.", "2026-10-05T16:58:00Z",
		observer.Reading{Name: "flagged", Value: ptr(3), Unit: "count"})
	action = o.act(entry, "reopen-unflagged", observer.Action{Kind: observer.ActionTicketReopen, Ticket: id}, func() *ticket.ActionResult {
		result, err := ticket.ApplyAction(o.tk(), ticket.ActionRequest{ID: id, ActionID: observer.ReopenActionID,
			Note: "Observer harness/shuttle: the effect is absent.", Transition: ticket.TransitionReopen})
		if err != nil {
			o.t.Fatal(err)
		}
		return result
	})
	return entry, action
}

// find records the observer's unprompted finding and opens a backlog ticket
// of the book for it, as the observer does: the ticket, the entry and the
// open action.
func (o *observedStudio) find(name string) (id, entry, action string) {
	o.t.Helper()
	entry = harness.Qualify(name)
	subject := observer.Subject{Kind: "agent", Instance: "daily"}
	if _, err := o.held.Record(context.Background(), o.request(), &observer.Assessment{
		Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: harness,
		Finding: &observer.Finding{ID: entry, Subject: subject, Question: "Why does a test: criterion read unverified?",
			Changes: "Whether the summary is fixed."},
		Outcome: observer.OutcomeEffectObserved, Interpretation: "Three runs read a test: criterion unverified.", At: "2026-10-02T16:12:44Z",
		Evidence: &observer.Bundle{
			Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: harness, Subject: subject,
			Method: observer.Method{Name: "count", Revision: "v1"},
			Window: observer.Window{Start: "2026-10-01T00:00:00Z", End: "2026-10-02T00:00:00Z", Timezone: "UTC"},
			Scope:  observer.Scope{Collection: "runs", Snapshot: "git 9f2c1ab"}, Sources: []observer.Source{{Kind: "file", Ref: "runs.db"}},
			Coverage: observer.Coverage{Observed: 3, Available: 3},
			Readings: []observer.Reading{{Name: "runs_reading_unverified", Value: ptr(3), Unit: "count"}},
		},
	}); err != nil {
		o.t.Fatal(err)
	}
	action = o.act(entry, "open-"+name, observer.Action{Kind: observer.ActionTicketOpen, Title: "Stop verify calling a test: criterion unverified"},
		func() *ticket.ActionResult {
			result, err := ticket.CreateDiscovery(o.tk(), ticket.DiscoveryRequest{FindingKey: entry, Ticket: &ticket.Ticket{
				ID: "weft/" + name + "-0f1d", Title: "Stop verify calling a test: criterion unverified", Status: ticket.StatusBacklog,
				Type: ticket.TypeFeature, Priority: 2, Parent: bookEpic, Tags: []string{"observer"}, Body: criterionBody,
				Created: time.Now().UTC(),
			}})
			if err != nil {
				o.t.Fatal(err)
			}
			return result
		})
	return "weft/" + name + "-0f1d", entry, action
}

// listed is the ticket's row in its project's listing, the listing held to
// tickets-books.json's and tickets.json's shapes, and the row to the detail.
func (o *observedStudio) listed(id string) map[string]any {
	o.t.Helper()
	project, _, _ := strings.Cut(id, "/")
	r := o.send(http.MethodGet, "/v2/tickets?project="+project, "", "")
	r.expect(o.t, http.StatusOK)
	// The listing fixture shows no decision on a reopen or a finding; the
	// responses that make one show each on a summary.
	samples := []any{decode(o.t, fixtureBytes(o.t, "tickets-books.json")), decode(o.t, fixtureBytes(o.t, "tickets.json"))}
	for _, name := range []string{"ticket-reopen-response-leave-done.json", "ticket-report-response-finding-promote.json"} {
		summary := decode(o.t, fixtureBytes(o.t, name)).(map[string]any)["ticket"].(map[string]any)
		for _, detail := range []string{"description", "acceptance", "notes_total", "runs"} {
			delete(summary, detail)
		}
		samples = append(samples, map[string]any{"tickets": []any{summary}})
	}
	learn(samples...).check(o.t, "tickets", r.body)
	detail := o.send(http.MethodGet, "/v2/tickets/"+id, "", "")
	detail.expect(o.t, http.StatusOK, "ticket-reopen-response-leave-done.json", "ticket-report-response-finding-promote.json", "ticket.json")
	for _, row := range r.body["tickets"].([]any) {
		if row := row.(map[string]any); row["id"] == id {
			if got := detail.body["ticket"].(map[string]any)["observer"]; !reflect.DeepEqual(got, row["observer"]) {
				o.t.Fatalf("%s: the listing's observer %v, the detail's %v", id, row["observer"], got)
			}
			return row
		}
	}
	o.t.Fatalf("%s is not listed", id)
	return nil
}

// decideReopen makes the decision on id's reopen from the row as served now.
func (o *observedStudio) decideReopen(id, action, key string) response {
	o.t.Helper()
	doc, _ := json.Marshal(map[string]any{"contract_version": ServiceVersion, "action": action, "read_updated": o.listed(id)["updated"]})
	return o.send(http.MethodPost, "/v2/tickets/"+id+"/reopen", key, string(doc))
}

// needsYou is whether the book's needs you holds the ticket.
func needsYou(book map[string]any, id string) bool {
	return slices.Contains(book["needs_you"].([]any), any(id))
}

// A done ticket the observer reopened carries the reopen with its evidence —
// the absent reading's facts and interpretation — undecided, and waits in the
// Inbox; once decided it carries the decision and waits no longer. An
// observation that changed no ticket puts nothing on any row.
func TestInboxCarriesObserverReopened(t *testing.T) {
	o := newObservedStudio(t)
	const reopened, watched = "weft/reopened-0002", "weft/watched-0003"
	o.child(reopened, ticket.StatusReady, 2)
	o.child(watched, ticket.StatusReady, 2)
	o.publish(bookEpic, "839fa46734d042f9", "Book", bookDoc(bookEpic, []string{reopened, watched}))
	entry, action := o.reopen(reopened)
	// Read absent too, but the observer changed nothing on this one.
	o.land(watched)
	absent := o.ask("watched", watched, "The watched step's effect shows.")
	o.activate(absent, watched)
	o.assess(absent, observer.OutcomeEffectAbsent, "Nothing moved.", "2026-10-05T17:00:00Z",
		observer.Reading{Name: "flagged", Value: ptr(3), Unit: "count"})
	o.tick()

	row := o.listed(reopened)
	at := receiptTime(o.receipt(reopened, observer.ReopenActionID), time.Time{})
	want := map[string]any{
		"kind": "reopened", "entry": entry, "action": action, "at": at,
		"facts": []any{"flagged: 3 count"}, "reading": "Three of nine are still flagged.", "decided": nil,
	}
	if row["status"] != "open" || !reflect.DeepEqual(row["observer"], want) {
		t.Fatalf("reopened row: status %v observer %v\nwant open, %v", row["status"], row["observer"], want)
	}
	if got := o.listed(watched)["observer"]; got != nil {
		t.Fatalf("%s, which the observer changed nothing on, carries %v", watched, got)
	}
	book := o.book(bookEpic)
	if !needsYou(book, reopened) || needsYou(book, watched) || stepsOf(book)[reopened]["state"] != stepReopened {
		t.Fatalf("book needs you %v, steps %v: want %s alone, reopened", book["needs_you"], stepsOf(book), reopened)
	}

	r := o.decideReopen(reopened, "send_to_ready", "send")
	r.expect(t, http.StatusOK, "ticket-reopen-response-send-to-ready.json", "ticket.json")
	row = o.listed(reopened)
	decided, _ := row["observer"].(map[string]any)["decided"].(map[string]any)
	if row["status"] != "ready" || decided["move"] != "send_to_ready" || !recent(decided["at"]) {
		t.Fatalf("after Send to Ready: status %v observer %v", row["status"], row["observer"])
	}
	if book := o.book(bookEpic); needsYou(book, reopened) {
		t.Fatalf("after Send to Ready the book still needs you on %s: %v", reopened, book["needs_you"])
	}
}

// receipt is tk's applied receipt of the action on the ticket.
func (o *observedStudio) receipt(id, action string) ticket.ActionReceipt {
	o.t.Helper()
	t, err := o.tk().Get(id)
	if err != nil {
		o.t.Fatal(err)
	}
	r, ok := hasReceipt(t, action)
	if !ok {
		o.t.Fatalf("%s holds no receipt of %s", id, action)
	}
	return r
}

// Leave it done returns the reopened ticket to done with the decision
// recorded, undo takes it back to open and undecided, and Send to Ready makes
// it ready; a ticket with no reopen, a second decision and a stale read are
// each refused and write nothing.
func TestReopenedLeaveDoneAndSendToReady(t *testing.T) {
	o := newObservedStudio(t)
	const reopened, plain = "weft/reopened-0002", "weft/plain-0003"
	o.child(reopened, ticket.StatusReady, 2)
	o.child(plain, ticket.StatusReady, 2)
	o.publish(bookEpic, "839fa46734d042f9", "Book", bookDoc(bookEpic, []string{reopened, plain}))
	o.reopen(reopened)
	o.tick()
	stored := func(id string) *ticket.Ticket {
		t.Helper()
		got, err := o.tk().Get(id)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	r := o.decideReopen(reopened, "leave_done", "leave")
	r.expect(t, http.StatusOK, "ticket-reopen-response-leave-done.json", "ticket.json")
	got := r.body["ticket"].(map[string]any)
	decided, _ := got["observer"].(map[string]any)["decided"].(map[string]any)
	if got["status"] != "done" || decided["move"] != "leave_done" || !recent(decided["at"]) {
		t.Fatalf("after Leave it done: status %v observer %v", got["status"], got["observer"])
	}
	if tk := stored(reopened); tk.Status != ticket.StatusDone || tk.Extra[reopenDecidedField] != "leave_done" {
		t.Fatalf("%s as tk reads it after Leave it done = %+v", reopened, tk)
	}
	if book := o.book(bookEpic); needsYou(book, reopened) || stepsOf(book)[reopened]["state"] != stepDone {
		t.Fatalf("after Leave it done: needs you %v, step %v", book["needs_you"], stepsOf(book)[reopened])
	}

	// A second decision is refused until the first is undone.
	file, seq := o.ticketFile(reopened), o.seq()
	message := o.decideReopen(reopened, "send_to_ready", "again").refused(t, http.StatusConflict, "move_not_admitted")
	if want := "the reopen of " + reopened + " was decided leave_done at " + decided["at"].(string) +
		": undo that move before making another"; message != want {
		t.Errorf("second decision: %q, want %q", message, want)
	}
	o.unwritten(reopened, file, seq)

	r = o.decideReopen(reopened, "undo", "undo")
	r.expect(t, http.StatusOK, "ticket-reopen-response-undo.json", "ticket.json")
	got = r.body["ticket"].(map[string]any)
	if got["status"] != "open" || got["observer"].(map[string]any)["decided"] != nil {
		t.Fatalf("after the undo: status %v observer %v", got["status"], got["observer"])
	}
	if book := o.book(bookEpic); !needsYou(book, reopened) {
		t.Fatalf("after the undo the book does not need you on %s: %v", reopened, book["needs_you"])
	}
	if message := o.decideReopen(reopened, "undo", "undo-again").refused(t, http.StatusConflict, "no_move_to_undo"); message !=
		"the reopen of "+reopened+" holds no move to undo" {
		t.Errorf("second undo: %q", message)
	}

	r = o.decideReopen(reopened, "send_to_ready", "send")
	r.expect(t, http.StatusOK, "ticket-reopen-response-send-to-ready.json", "ticket.json")
	got = r.body["ticket"].(map[string]any)
	decided, _ = got["observer"].(map[string]any)["decided"].(map[string]any)
	if got["status"] != "ready" || decided["move"] != "send_to_ready" {
		t.Fatalf("after Send to Ready: status %v observer %v", got["status"], got["observer"])
	}
	if tk := stored(reopened); tk.Status != ticket.StatusReady || tk.Extra[reopenDecidedField] != "send_to_ready" {
		t.Fatalf("%s as tk reads it after Send to Ready = %+v", reopened, tk)
	}

	// A ticket the observer never reopened.
	file, seq = o.ticketFile(plain), o.seq()
	message = o.decideReopen(plain, "leave_done", "plain").refused(t, http.StatusConflict, "not_reopened")
	if want := plain + " was not reopened by an observer"; message != want {
		t.Errorf("not reopened: %q, want %q", message, want)
	}
	o.unwritten(plain, file, seq)

	// A decision from a stale read.
	file, seq = o.ticketFile(reopened), o.seq()
	stale, _ := json.Marshal(map[string]any{"contract_version": ServiceVersion, "action": "undo", "read_updated": "2026-10-02T16:58:30.000Z"})
	o.send(http.MethodPost, "/v2/tickets/"+reopened+"/reopen", "stale", string(stale)).refused(t, http.StatusConflict, "revision_conflict")
	o.unwritten(reopened, file, seq)

	// An action the contract does not name.
	unknown, _ := json.Marshal(map[string]any{"contract_version": ServiceVersion, "action": "close", "read_updated": o.listed(reopened)["updated"]})
	message = o.send(http.MethodPost, "/v2/tickets/"+reopened+"/reopen", "close", string(unknown)).refused(t, http.StatusBadRequest, "malformed")
	if want := "action 'close' is not one of leave_done, send_to_ready, undo"; message != want {
		t.Errorf("unknown action: %q, want %q", message, want)
	}
}

// ticketFile is the ticket's file as tk stores it.
func (o *observedStudio) ticketFile(id string) []byte {
	o.t.Helper()
	got, err := o.tk().Get(id)
	if err != nil {
		o.t.Fatal(err)
	}
	doc, err := json.Marshal(got)
	if err != nil {
		o.t.Fatal(err)
	}
	return doc
}

// seq is the state stream's as_of.
func (o *observedStudio) seq() int64 {
	o.t.Helper()
	seq, err := o.store.WeftAsOf()
	if err != nil {
		o.t.Fatal(err)
	}
	return seq
}

// unwritten fails the test where a refusal wrote the ticket or the stream.
func (o *observedStudio) unwritten(id string, file []byte, seq int64) {
	o.t.Helper()
	if got := o.ticketFile(id); string(got) != string(file) || o.seq() != seq {
		o.t.Fatalf("a refusal wrote: stream %d -> %d, %s %s -> %s", seq, o.seq(), id, file, got)
	}
}

// A ticket the observer opened carries the finding — its question's facts
// and reading, groomed from its opening — and no report, and waits in the
// Inbox until a person reviews it.
func TestInboxCarriesObserverFinding(t *testing.T) {
	o := newObservedStudio(t)
	o.child("weft/step-0002", ticket.StatusReady, 2)
	o.publish(bookEpic, "839fa46734d042f9", "Book", bookDoc(bookEpic, []string{"weft/step-0002"}))
	found, entry, action := o.find("verify-unverified")
	o.tick()

	row := o.listed(found)
	opened := receiptTime(o.discovered(found), time.Time{})
	want := map[string]any{
		"kind": "finding", "entry": entry, "action": action, "at": opened,
		"facts": []any{"runs_reading_unverified: 3 count"}, "reading": "Three runs read a test: criterion unverified.",
		"state": "groomed", "groomed_at": opened, "rework_at": nil, "decided": nil, "book": bookEpic,
	}
	if row["status"] != "backlog" || row["report"] != nil || !reflect.DeepEqual(row["observer"], want) {
		t.Fatalf("finding row: status %v report %v observer %v\nwant backlog, no report, %v", row["status"], row["report"], row["observer"], want)
	}
	if book := o.book(bookEpic); !needsYou(book, found) {
		t.Fatalf("the book does not need you on the finding %s: %v", found, book["needs_you"])
	}

	keep, _ := json.Marshal(map[string]any{"contract_version": ServiceVersion, "action": "keep", "read_updated": row["updated"]})
	o.send(http.MethodPost, "/v2/tickets/"+found+"/report", "keep", string(keep)).expect(t, http.StatusOK,
		"ticket-report-response-finding-promote.json", "ticket.json")
	if book := o.book(bookEpic); needsYou(book, found) {
		t.Fatalf("the book still needs you on %s once it is reviewed: %v", found, book["needs_you"])
	}
}

// discovered is tk's receipt of the observer's opening of the ticket.
func (o *observedStudio) discovered(id string) ticket.ActionReceipt {
	o.t.Helper()
	got, err := o.tk().Get(id)
	if err != nil {
		o.t.Fatal(err)
	}
	r, ok := observerFinding(got)
	if !ok {
		o.t.Fatalf("%s was not opened as a finding", id)
	}
	return r
}

// A finding takes a report's moves through the report route: promote, keep
// and close decide it, moving the ticket as a report's, rework and return
// take it to a session and back, and undo takes back the last of them.
func TestFindingTakesReportMoves(t *testing.T) {
	o := newObservedStudio(t)
	o.child("weft/step-0002", ticket.StatusReady, 2)
	o.publish(bookEpic, "839fa46734d042f9", "Book", bookDoc(bookEpic, []string{"weft/step-0002"}))
	found, _, _ := o.find("verify-unverified")
	o.tick()
	moves := 0
	move := func(action string) map[string]any {
		t.Helper()
		moves++
		body, _ := json.Marshal(map[string]any{"contract_version": ServiceVersion, "action": action, "read_updated": o.listed(found)["updated"]})
		r := o.send(http.MethodPost, "/v2/tickets/"+found+"/report", fmt.Sprintf("%s-%d", action, moves), string(body))
		r.expect(t, http.StatusOK, "ticket-report-response-finding-promote.json", "ticket.json")
		got := r.body["ticket"].(map[string]any)
		if after := o.listed(found); !reflect.DeepEqual(after["observer"], got["observer"]) || after["status"] != got["status"] {
			t.Fatalf("%s: the listing reads %v %v, the move answered %v %v", action, after["status"], after["observer"], got["status"], got["observer"])
		}
		return got
	}
	finding := func(row map[string]any) map[string]any { return row["observer"].(map[string]any) }
	decidedMove := func(row map[string]any) any {
		decided, _ := finding(row)["decided"].(map[string]any)
		return decided["move"]
	}

	for _, c := range []struct {
		action string
		status string
	}{{"promote", "ready"}, {"keep", "backlog"}, {"close", "closed"}} {
		got := move(c.action)
		if got["status"] != c.status || decidedMove(got) != c.action || got["report"] != nil {
			t.Fatalf("%s: status %v observer %v", c.action, got["status"], got["observer"])
		}
		got = move("undo")
		if got["status"] != "backlog" || finding(got)["decided"] != nil || finding(got)["state"] != "groomed" {
			t.Fatalf("undo of %s: status %v observer %v", c.action, got["status"], got["observer"])
		}
	}

	opened := finding(o.listed(found))["groomed_at"]
	got := move("rework")
	if got["status"] != "backlog" || finding(got)["state"] != "rework" || !recent(finding(got)["rework_at"]) {
		t.Fatalf("rework: status %v observer %v", got["status"], got["observer"])
	}
	if book := o.book(bookEpic); needsYou(book, found) {
		t.Fatalf("a finding in rework still needs you: %v", book["needs_you"])
	}
	got = move("return")
	if finding(got)["state"] != "groomed" || finding(got)["rework_at"] != nil || !recent(finding(got)["groomed_at"]) ||
		finding(got)["groomed_at"] == opened {
		t.Fatalf("return: observer %v", got["observer"])
	}
	if book := o.book(bookEpic); !needsYou(book, found) {
		t.Fatalf("a returned finding does not need you: %v", book["needs_you"])
	}

	// A ticket neither a report nor a finding is still refused.
	body, _ := json.Marshal(map[string]any{"contract_version": ServiceVersion, "action": "promote", "read_updated": o.listed("weft/step-0002")["updated"]})
	o.send(http.MethodPost, "/v2/tickets/weft/step-0002/report", "plain", string(body)).refused(t, http.StatusConflict, "not_a_report")
}
