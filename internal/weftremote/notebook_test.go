package weftremote

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"shuttle/internal/config"
	"shuttle/internal/ledger"
	"shuttle/internal/observer"
)

// wren is the second observer the notebook tests hold, with nothing in its
// notebook and no agent scheduling it.
var wren = observer.Identity{Domain: "wren", Observer: "mead"}

// notebookStudio is an observed studio that also holds wren/mead's notebook,
// its releases and pushes stubbed and recorded.
type notebookStudio struct {
	*observedStudio
	mu       sync.Mutex
	releases []releaseCall
	release  observer.DoorRelease
	pushes   chan observer.Identity
	operator string
}

type releaseCall struct {
	entry       *observer.Entry
	observation *observer.Assessment
	requestID   string
}

func newNotebookStudio(t *testing.T) *notebookStudio {
	t.Helper()
	o := newObservedStudio(t)
	definition := filepath.Join(o.root, "wren-observer.json")
	if err := os.WriteFile(definition, []byte(`{"contract_version":"observer-run/v1","revision":"r1",`+
		`"identity":{"domain":"wren","observer":"mead"},"questions":[],"instructions":"Watch Wren."}`), 0o600); err != nil {
		t.Fatal(err)
	}
	o.cfg.Observers["wren"] = config.Observer{Definition: definition, HeldNotebook: true}
	ref, err := operator()
	if err != nil {
		t.Fatal(err)
	}
	n := &notebookStudio{observedStudio: o, pushes: make(chan observer.Identity, 16), operator: ref,
		release: observer.DoorRelease{Status: observer.ReceiptApplied, Ticket: "weft/example-build-wait-6d7e"}}
	o.service.releaseObserved = func(entry *observer.Entry, observation *observer.Assessment, requestID string) observer.DoorRelease {
		n.mu.Lock()
		defer n.mu.Unlock()
		n.releases = append(n.releases, releaseCall{entry: entry, observation: observation, requestID: requestID})
		return n.release
	}
	o.service.pushHeld = func(_ context.Context, identity observer.Identity) (string, error) {
		n.pushes <- identity
		return observer.HeldPushed, nil
	}
	return n
}

// revision is the harness notebook's revision as Held reads it.
func (n *notebookStudio) revision() int64 {
	n.t.Helper()
	revision, err := n.held.Revision(context.Background())
	if err != nil {
		n.t.Fatal(err)
	}
	return revision
}

// stored is the harness entry as the notebook holds it.
func (n *notebookStudio) stored(id string) *observer.Entry {
	n.t.Helper()
	e, err := n.held.Entry(context.Background(), id)
	if err != nil {
		n.t.Fatal(err)
	}
	return e
}

// commits is how many commits the harness notebook's repository holds.
func (n *notebookStudio) commits() string {
	n.t.Helper()
	out, err := exec.Command("git", "-C", n.held.Dir, "rev-list", "--count", "HEAD").Output()
	if err != nil {
		n.t.Fatal(err)
	}
	return strings.TrimSpace(string(out))
}

func (n *notebookStudio) releaseCalls() []releaseCall {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]releaseCall(nil), n.releases...)
}

// pushed waits for the write's push of the harness notebook.
func (n *notebookStudio) pushed() {
	n.t.Helper()
	select {
	case identity := <-n.pushes:
		if identity != harness {
			n.t.Fatalf("pushed %v, want %v", identity, harness)
		}
	case <-time.After(10 * time.Second):
		n.t.Fatal("the write's notebook was not pushed")
	}
}

// retire retires the harness entry directly, as the observer door would.
func (n *notebookStudio) retire(id, reason string) {
	n.t.Helper()
	if _, err := n.held.Retire(context.Background(), n.request(), id, reason); err != nil {
		n.t.Fatal(err)
	}
}

// claim claims a ticket-note action against the entry, settling it applied
// with the reference when one is given.
func (n *notebookStudio) claim(entry, name, tk, reference, at string) string {
	n.t.Helper()
	id := harness.Qualify(name)
	if _, err := n.held.Claim(context.Background(), n.request(), &observer.Action{
		Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: harness, ID: id, QuestionID: entry,
		Kind: observer.ActionTicketNote, Ticket: tk, Body: "A note.", Evidence: []observer.Source{{Kind: "file", Ref: "report.md"}},
	}); err != nil {
		n.t.Fatal(err)
	}
	if reference == "" {
		return id
	}
	if _, err := n.held.Settle(context.Background(), n.request(), &observer.Receipt{
		Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: harness, ActionID: id,
		Status: observer.ReceiptSettled, Outcome: observer.ReceiptApplied, Reference: reference, At: at,
	}); err != nil {
		n.t.Fatal(err)
	}
	return id
}

// notebookBody is the fixture request at the revision, each edit applied.
func notebookBody(t *testing.T, fixture string, revision int64, edits ...func(map[string]any)) string {
	t.Helper()
	var body map[string]any
	fixtureJSON(t, fixture, &body)
	body["revision"] = revision
	for _, edit := range edits {
		edit(body)
	}
	doc, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	return string(doc)
}

// fixtureError is an error fixture's message.
func fixtureError(t *testing.T, name string) string {
	t.Helper()
	var doc map[string]any
	fixtureJSON(t, name, &doc)
	return doc["error"].(map[string]any)["message"].(string)
}

// notebookEvents are the notebook events written after seq.
func (n *notebookStudio) notebookEvents(seq int64) []map[string]any {
	n.t.Helper()
	events, err := n.store.WeftEventsAfter(seq)
	if err != nil {
		n.t.Fatal(err)
	}
	var out []map[string]any
	for _, e := range events {
		if e.Type == "notebook" {
			out = append(out, decode(n.t, []byte(e.Payload)).(map[string]any))
		}
	}
	return out
}

func (n *notebookStudio) seq() int64 {
	n.t.Helper()
	seq, err := n.store.WeftAsOf()
	if err != nil {
		n.t.Fatal(err)
	}
	return seq
}

// oneEvent holds the write's response to the one notebook event written
// after seq: at the response's revision, the response's as_of at or past it.
func (n *notebookStudio) oneEvent(seq int64, r response) {
	n.t.Helper()
	events := n.notebookEvents(seq)
	if len(events) != 1 {
		n.t.Fatalf("notebook events after the write = %v, want one", events)
	}
	learn(fixtureEvents(n.t, "events-notebook.sse")["notebook"]...).check(n.t, "notebook", events[0])
	if events[0]["observer"] != "harness/shuttle" || events[0]["revision"] != r.body["revision"] {
		n.t.Fatalf("event %v, want harness/shuttle at revision %v", events[0], r.body["revision"])
	}
	if r.body["as_of"].(float64) < events[0]["seq"].(float64) {
		n.t.Fatalf("as_of %v precedes the event at %v", r.body["as_of"], events[0]["seq"])
	}
}

// refusedUnchanged holds a refusal to the code and message, and to writing
// nothing: the notebook's revision and its events stay where they were.
func (n *notebookStudio) refusedUnchanged(send func() response, status int, code, message string) {
	n.t.Helper()
	before, seq := n.revision(), n.seq()
	if got := send().refused(n.t, status, code); got != message {
		n.t.Errorf("%s: message %q, want %q", code, got, message)
	}
	if n.revision() != before || len(n.notebookEvents(seq)) != 0 {
		n.t.Errorf("%s wrote to the notebook", code)
	}
}

func asMap(v any) map[string]any { return v.(map[string]any) }

// refusalText is a refusal's message as the response carries it.
func refusalText(err error) string { return err.(*ledger.WeftRefusal).Message }

// The observers are listed by id with their counts and when each next runs,
// one with nothing in its notebook among them; an observer's notebook lists
// every entry in every state with its author and latest observation. A host
// holding no notebook declares notebook not served and answers 501.
func TestServeNotebookLists(t *testing.T) {
	n := newNotebookStudio(t)
	asked := n.ask("days-repeating", "shuttle/vary-report-headline-1a2b", "Are the daily reports repeating?")
	n.assess(asked, observer.OutcomeInsufficient, "Two nights say nothing.", "2026-10-02T13:00:00Z",
		observer.Reading{Name: "repeated_headlines", Value: ptr(1), Unit: "count"})
	n.state(asked, observer.OutcomeEffectObserved, "2026-10-03T14:40:00Z", "The headline names the ledger.")
	retired := n.ask("summary-cost", "", "Does every run summary carry its cost?")
	n.retire(retired, "The summary carries it now.")
	if _, err := n.held.Record(context.Background(), n.request(), &observer.Assessment{
		Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: harness,
		Finding: &observer.Finding{ID: harness.Qualify("verify-unverified"), Subject: observer.Subject{Kind: "agent", Instance: "daily"},
			Question: "Why does a verified criterion read unverified?", Changes: "Whether the summary is fixed."},
		Outcome: observer.OutcomeEffectObserved, Interpretation: "Three runs read unverified.", At: "2026-10-01T13:00:00Z",
		Evidence: &observer.Bundle{
			Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: harness,
			Subject: observer.Subject{Kind: "agent", Instance: "daily"}, Method: observer.Method{Name: "count", Revision: "v1"},
			Window: observer.Window{Start: "2026-09-30T00:00:00Z", End: "2026-10-01T00:00:00Z", Timezone: "UTC"},
			Scope:  observer.Scope{Collection: "runs", Snapshot: "git 9f2c1ab"}, Sources: []observer.Source{{Kind: "file", Ref: "runs.db"}},
			Coverage: observer.Coverage{Observed: 3, Available: 3},
			Readings: []observer.Reading{{Name: "runs_with_unverified_verify", Value: ptr(3), Unit: "count"}},
		},
	}); err != nil {
		t.Fatal(err)
	}

	r := n.send(http.MethodGet, "/v2/observers", "", "")
	r.expect(t, http.StatusOK, "observers.json")
	want := []any{
		map[string]any{"id": "harness/shuttle", "domain": "harness", "observer": "shuttle", "questions": float64(3), "next_run": harnessNext(time.Now())},
		map[string]any{"id": "wren/mead", "domain": "wren", "observer": "mead", "questions": float64(0), "next_run": nil},
	}
	if got := r.body["observers"]; !reflect.DeepEqual(got, want) {
		t.Fatalf("observers = %v, want %v", got, want)
	}

	r = n.send(http.MethodGet, "/v2/observers/harness/shuttle/entries", "", "")
	r.expect(t, http.StatusOK, "notebook-entries.json")
	if r.body["observer"] != "harness/shuttle" || r.body["revision"] != float64(n.revision()) {
		t.Fatalf("notebook = %v at revision %v, want harness/shuttle at %d", r.body["observer"], r.body["revision"], n.revision())
	}
	steve := map[string]any{"kind": "human", "ref": "steve"}
	shuttle := map[string]any{"kind": "observer", "ref": "shuttle"}
	wantEntries := []any{
		map[string]any{"id": asked, "kind": "question", "question": "Are the daily reports repeating?", "state": "answered",
			"author": steve, "ticket": "shuttle/vary-report-headline-1a2b",
			"latest": map[string]any{"outcome": "effect-observed", "at": "2026-10-03T14:40:00.000Z", "author": steve,
				"facts": []any{"The headline names the ledger."}}},
		map[string]any{"id": retired, "kind": "question", "question": "Does every run summary carry its cost?", "state": "retired",
			"author": steve, "ticket": nil, "latest": nil},
		map[string]any{"id": "harness/shuttle/verify-unverified", "kind": "finding", "question": "Why does a verified criterion read unverified?",
			"state": "answered", "author": shuttle, "ticket": nil,
			"latest": map[string]any{"outcome": "effect-observed", "at": "2026-10-01T13:00:00.000Z", "author": shuttle,
				"facts": []any{"runs_with_unverified_verify: 3 count"}}},
	}
	if got := r.body["entries"]; !reflect.DeepEqual(got, wantEntries) {
		t.Fatalf("entries = %v\nwant %v", got, wantEntries)
	}
	r = n.send(http.MethodGet, "/v2/observers/wren/mead/entries", "", "")
	r.expect(t, http.StatusOK, "notebook-entries.json")
	if entries := r.body["entries"].([]any); len(entries) != 0 || r.body["revision"] != float64(0) {
		t.Fatalf("wren/mead = %v", r.body)
	}
	if got := n.send(http.MethodGet, "/v2/observers/wren/hearth/entries", "", "").refused(t, http.StatusNotFound, "observer_not_found"); got != fixtureError(t, "error-notebook-observer-not-found.json") {
		t.Errorf("observer not found: %q", got)
	}

	served := func() map[string]any {
		for _, c := range n.send(http.MethodGet, "/v2/service", "", "").body["service"].(map[string]any)["capabilities"].([]any) {
			if c := asMap(c); c["id"] == notebookCapability {
				return c
			}
		}
		t.Fatal("discovery does not declare notebook")
		return nil
	}
	if c := served(); c["state"] != "served" || c["reason"] != nil {
		t.Errorf("notebook while held = %v", c)
	}
	n.cfg.Observers = nil
	if c := served(); c["state"] != "not_served" || c["reason"] != notebookUnheld {
		t.Errorf("notebook while none is held = %v", c)
	}
	prefix := "notebook is not served by host " + n.service.hostID + ", which declares "
	for _, route := range []struct{ method, path, body string }{
		{http.MethodGet, "/v2/observers", ""},
		{http.MethodGet, "/v2/observers/harness/shuttle/entries", ""},
		{http.MethodGet, "/v2/observers/harness/shuttle/entries/days-repeating", ""},
		{http.MethodPost, "/v2/observers/harness/shuttle/entries", "{}"},
		{http.MethodPost, "/v2/observers/harness/shuttle/entries/days-repeating/retire", "{}"},
		{http.MethodPost, "/v2/observers/harness/shuttle/entries/days-repeating/corrections", "{}"},
	} {
		got := n.send(route.method, route.path, "not-served", route.body).refused(t, http.StatusNotImplemented, "capability_not_served")
		if !strings.HasPrefix(got, prefix) || !strings.HasSuffix(got, notebookUnheld) {
			t.Errorf("%s %s: %q", route.method, route.path, got)
		}
	}
}

// One entry is served with what would answer it and what the answer
// changes, every observation newest first with who made it, the corrected
// row marked beside the correction, the observer's reading and what it could
// not read, and every action claimed against it.
func TestServeNotebookEntryWithHistory(t *testing.T) {
	n := newNotebookStudio(t)
	tk := "shuttle/vary-report-headline-1a2b"
	id := n.ask("days-repeating", "", "Are the daily reports repeating?")
	n.activate(id, tk)
	n.assess(id, observer.OutcomeEffectAbsent, "All three repeated a headline.", "2026-10-05T13:00:00Z",
		observer.Reading{Name: "flagged", Value: ptr(3), Unit: "count"})
	if _, err := n.held.Record(context.Background(), n.request(), &observer.Assessment{
		Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: harness, QuestionID: id,
		Outcome: observer.OutcomeInsufficient, Interpretation: "One of two repeated, and the third was not read.", At: "2026-10-06T13:00:00Z",
		Evidence: &observer.Bundle{
			Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: harness,
			Subject: observer.Subject{Kind: "agent", Instance: "daily"}, Method: observer.Method{Name: "count", Revision: "v1"},
			Window: observer.Window{Start: "2026-10-01T00:00:00Z", End: "2026-10-05T00:00:00Z", Timezone: "UTC"},
			Scope:  observer.Scope{Collection: "tickets", Snapshot: "git a41c07e"}, Sources: []observer.Source{{Kind: "file", Ref: "tickets.jsonl"}},
			Unavailable: []observer.Unavailable{{Kind: "file", Ref: "~/.shuttle/reports/daily/2026-10-04.md", Reason: "not in snapshot git a41c07e"}},
			Coverage:    observer.Coverage{Observed: 2, Available: 3},
			Readings: []observer.Reading{{Name: "flagged", Value: ptr(1), Unit: "count"},
				{Name: "headlines", Unavailable: "the report was\nnot written"}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := n.held.Record(context.Background(), n.request(), &observer.Assessment{
		Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: harness, QuestionID: id,
		Author: &observer.Author{Kind: observer.AuthorHuman, Ref: "steve"}, Outcome: observer.OutcomeInsufficient,
		Facts:    []string{"The 10-03 report was a rerun, so two nightly reports ran and not three."},
		Corrects: &observer.Correction{Observation: 1, Wrong: "counted the rerun as a nightly report"}, At: "2026-10-07T16:00:00Z",
	}); err != nil {
		t.Fatal(err)
	}
	n.state(id, observer.OutcomeEffectObserved, "2026-10-08T14:40:00Z", "The 10-08 headline names the ledger.")
	note := n.claim(id, "note-days-repeating", tk, tk+"@2026-10-05T13:00:04Z", "2026-10-05T13:00:04Z")
	inFlight := n.claim(id, "note-days-repeating-1006", tk, "", "")

	r := n.send(http.MethodGet, "/v2/observers/harness/shuttle/entries/days-repeating", "", "")
	r.expect(t, http.StatusOK, "notebook-entry.json")
	if r.body["revision"] != float64(n.revision()) {
		t.Fatalf("revision %v, want %d", r.body["revision"], n.revision())
	}
	entry := asMap(r.body["entry"])
	steve := map[string]any{"kind": "human", "ref": "steve"}
	shuttle := map[string]any{"kind": "observer", "ref": "shuttle"}
	for key, want := range map[string]any{
		"id": id, "kind": "question", "question": "Are the daily reports repeating?", "reading": "Read the estate.",
		"changes": "Whether the step is finished.", "subject": map[string]any{"kind": "agent", "instance": "daily"},
		"speed": "fast", "asked": "2026-10-01", "author": steve, "ticket": tk, "state": "answered",
		"experiment_status": "live", "retirement": nil,
	} {
		if !reflect.DeepEqual(entry[key], want) {
			t.Errorf("entry.%s = %v, want %v", key, entry[key], want)
		}
	}
	observations := entry["observations"].([]any)
	want := []any{
		map[string]any{"position": float64(4), "author": steve, "outcome": "effect-observed", "at": "2026-10-08T14:40:00.000Z",
			"facts": []any{"The 10-08 headline names the ledger."}, "unread": []any{}, "interpretation": nil,
			"corrects": nil, "carried_over": nil, "corrected": false},
		map[string]any{"position": float64(3), "author": steve, "outcome": "insufficient-evidence", "at": "2026-10-07T16:00:00.000Z",
			"facts": []any{"The 10-03 report was a rerun, so two nightly reports ran and not three."}, "unread": []any{}, "interpretation": nil,
			"corrects": map[string]any{"observation": float64(1), "wrong": "counted the rerun as a nightly report"}, "carried_over": nil, "corrected": false},
		map[string]any{"position": float64(2), "author": shuttle, "outcome": "insufficient-evidence", "at": "2026-10-06T13:00:00.000Z",
			"facts":          []any{"flagged: 1 count"},
			"unread":         []any{"file ~/.shuttle/reports/daily/2026-10-04.md: not in snapshot git a41c07e", "headlines: the report was not written"},
			"interpretation": "One of two repeated, and the third was not read.", "corrects": nil, "carried_over": nil, "corrected": false},
		map[string]any{"position": float64(1), "author": shuttle, "outcome": "effect-absent-with-sufficient-opportunity", "at": "2026-10-05T13:00:00.000Z",
			"facts": []any{"flagged: 3 count"}, "unread": []any{}, "interpretation": "All three repeated a headline.",
			"corrects": nil, "carried_over": nil, "corrected": true},
	}
	if !reflect.DeepEqual(observations, want) {
		t.Fatalf("observations =\n%v\nwant\n%v", observations, want)
	}
	actions := entry["actions"].([]any)
	if len(actions) != 2 {
		t.Fatalf("actions = %v, want the settled note and the one in flight", actions)
	}
	applied, flying := asMap(actions[0]), asMap(actions[1])
	if !reflect.DeepEqual(applied, map[string]any{"id": note, "kind": "ticket-note", "ticket": tk, "status": "applied",
		"reference": tk + "@2026-10-05T13:00:04Z", "at": "2026-10-05T13:00:04.000Z"}) {
		t.Errorf("settled action = %v", applied)
	}
	if flying["id"] != inFlight || flying["status"] != "in_flight" || flying["reference"] != nil || flying["ticket"] != tk {
		t.Errorf("action in flight = %v", flying)
	}

	got := n.send(http.MethodGet, "/v2/observers/harness/shuttle/entries/days-repeated", "", "").refused(t, http.StatusNotFound, "notebook_entry_not_found")
	if got != fixtureError(t, "error-notebook-entry-not-found.json") {
		t.Errorf("entry not found: %q", got)
	}
	n.send(http.MethodGet, "/v2/observers/wren/hearth/entries/days-repeating", "", "").refused(t, http.StatusNotFound, "observer_not_found")
}

// A question added is registered under a name the host mints, asked by the
// operator, with one notebook event; a replay answers what the first did. A
// revision retires the old question with its reason and registers the new
// one as one commit, both or neither, with one event at the revision two
// past it. Every refusal comes in the contract's order and writes nothing.
func TestServeNotebookAddAndRevise(t *testing.T) {
	n := newNotebookStudio(t)
	path := "/v2/observers/harness/shuttle/entries"
	before, seq := n.revision(), n.seq()
	body := notebookBody(t, "notebook-question-request.json", before)
	r := n.send(http.MethodPost, path, "add-1", body)
	r.expect(t, http.StatusCreated, "notebook-question-response.json")
	n.oneEvent(seq, r)
	n.pushed()
	entry := asMap(r.body["entry"])
	id := entry["id"].(string)
	if !regexp.MustCompile(`^harness/shuttle/nq-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}$`).MatchString(id) {
		t.Fatalf("minted id %q", id)
	}
	if r.body["revision"] != float64(before+1) || n.revision() != before+1 {
		t.Fatalf("revision %v, notebook at %d, want %d", r.body["revision"], n.revision(), before+1)
	}
	operator := map[string]any{"kind": "human", "ref": n.operator}
	for key, want := range map[string]any{
		"kind": "question", "question": "Every ticket in testing shows its After picture on the phone.",
		"reading": "Open each ticket in testing in the iPhone's Inbox and look for its After picture.",
		"changes": "Releases a ticket parked on it.", "subject": map[string]any{"kind": "app", "instance": "iphone"},
		"speed": "fast", "author": operator, "ticket": "weft/example-pictures-wait-7e8f", "state": "observing",
		"experiment_status": nil, "retirement": nil, "observations": []any{}, "actions": []any{},
	} {
		if !reflect.DeepEqual(entry[key], want) {
			t.Errorf("entry.%s = %v, want %v", key, entry[key], want)
		}
	}
	if q := n.stored(id).Question; q.Author != (observer.Author{Kind: observer.AuthorHuman, Ref: n.operator}) || q.Ticket != "weft/example-pictures-wait-7e8f" {
		t.Fatalf("stored question = %+v", q)
	}
	seq = n.seq()
	if again := n.send(http.MethodPost, path, "add-1", body); !again.replayed || again.raw != r.raw || n.revision() != before+1 || len(n.notebookEvents(seq)) != 0 {
		t.Fatalf("replay = %v %s at revision %d", again.replayed, again.raw, n.revision())
	}

	current := n.revision()
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, path, "blank", notebookBody(t, "notebook-question-request.json", current,
			func(b map[string]any) { b["reading"] = "  " }))
	}, http.StatusBadRequest, "malformed", fixtureError(t, "error-notebook-blank-field.json"))
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, path, "no-subject", notebookBody(t, "notebook-question-request.json", current,
			func(b map[string]any) { delete(b, "subject"); b["reading"] = "" }))
	}, http.StatusBadRequest, "malformed",
		fixtureError(t, "error-notebook-blank-field.json"))
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, path, "no-subject-2", notebookBody(t, "notebook-question-request.json", current,
			func(b map[string]any) { b["subject"] = nil }))
	}, http.StatusBadRequest, "malformed", fixtureError(t, "error-notebook-no-subject.json"))
	// The body is judged before the observer, the observer before the
	// revision.
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, "/v2/observers/wren/hearth/entries", "no-observer", notebookBody(t, "notebook-question-request.json", current-1))
	},
		http.StatusNotFound, "observer_not_found", fixtureError(t, "error-notebook-observer-not-found.json"))
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, path, "stale", notebookBody(t, "notebook-question-request.json", current-1))
	},
		http.StatusConflict, "revision_conflict", refusalText(staleNotebook(harness, current, current-1)))

	// Revise: the old question is retired with the reason and the new one
	// registered, the revision two past it, one event and one commit.
	commits := n.commits()
	seq = n.seq()
	revise := path + "/" + strings.TrimPrefix(id, "harness/shuttle/") + "/revise"
	reviseBody := notebookBody(t, "notebook-revise-request.json", current)
	r = n.send(http.MethodPost, revise, "revise-1", reviseBody)
	r.expect(t, http.StatusOK, "notebook-revise-response.json")
	n.oneEvent(seq, r)
	n.pushed()
	if r.body["revision"] != float64(current+2) || n.revision() != current+2 {
		t.Fatalf("revision after the revise %v, notebook at %d, want %d", r.body["revision"], n.revision(), current+2)
	}
	if got, want := n.commits(), commitsPlus(t, commits, 1); got != want {
		t.Fatalf("the revise made %s commits from %s, want one", got, commits)
	}
	retirement := asMap(r.body["retirement"])
	reason := "The phone shows a picture only where the host serves the image-reader token, so the question names the host."
	if retirement["entry_id"] != id || retirement["reason"] != reason || !reflect.DeepEqual(retirement["in_flight"], []any{}) {
		t.Fatalf("retirement = %v", retirement)
	}
	revised := asMap(r.body["entry"])
	if revised["id"] == id || revised["state"] != "observing" || revised["author"] == nil ||
		revised["question"] != "Every ticket in testing shows its After picture on the phone, against the Studio's host." ||
		!reflect.DeepEqual(revised["observations"], []any{}) {
		t.Fatalf("revised entry = %v", revised)
	}
	if old := n.stored(id); old.State != observer.StateRetired || old.Retirement == nil || old.Retirement.Reason != reason {
		t.Fatalf("old entry = %+v", old)
	}
	n.stored(revised["id"].(string))

	// Neither: a retired question is not revised, a stale revise retires
	// nothing, and a revise whose question the notebook would refuse leaves
	// the old one observing.
	current = n.revision()
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, revise, "revise-retired", notebookBody(t, "notebook-revise-request.json", current))
	},
		http.StatusConflict, "notebook_entry_retired", refusalText(retiredEntry(id)))
	live := strings.TrimPrefix(revised["id"].(string), "harness/shuttle/")
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, path+"/"+live+"/revise", "revise-stale", notebookBody(t, "notebook-revise-request.json", current-1))
	},
		http.StatusConflict, "revision_conflict", refusalText(staleNotebook(harness, current, current-1)))
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, path+"/"+live+"/revise", "revise-blank", notebookBody(t, "notebook-revise-request.json", current,
			func(b map[string]any) { b["reason"] = "" }))
	}, http.StatusBadRequest, "malformed", fixtureError(t, "error-notebook-blank-reason.json"))
	commits = n.commits()
	taken := n.stored(revised["id"].(string)).Question
	clash := *taken
	clash.ID = id
	if _, _, err := n.held.Revise(context.Background(), n.request(), revised["id"].(string), "A clash.", &clash); err == nil {
		t.Fatal("a revise registering an id the notebook holds was accepted")
	}
	if n.revision() != current || n.commits() != commits || n.stored(revised["id"].(string)).State != observer.StateObserving {
		t.Fatalf("a refused revise wrote: revision %d, commits %s", n.revision(), n.commits())
	}
	if n.send(http.MethodGet, path+"/"+live, "", "").body["entry"].(map[string]any)["state"] != "observing" {
		t.Fatal("the revised question is not observing")
	}
}

func commitsPlus(t *testing.T, count string, n int) string {
	t.Helper()
	c, err := strconv.Atoi(count)
	if err != nil {
		t.Fatal(err)
	}
	return strconv.Itoa(c + n)
}

// A person's observation and a correction are recorded as the operator's.
// Observed releases the question's ticket through the release the door
// applies, a failure's reason withheld; another outcome releases nothing,
// and a correction moves no state and reads no ticket. Every refusal writes
// nothing.
func TestServeNotebookObserveAndCorrect(t *testing.T) {
	n := newNotebookStudio(t)
	tk := "weft/example-build-wait-6d7e"
	id := n.ask("build-151-everywhere", tk, "Build 151 or later is on the Studio, the MacBook and the iPhone.")
	n.assess(id, observer.OutcomeInsufficient, "The MacBook reports 148.", "2026-10-02T11:30:00Z",
		observer.Reading{Name: "macbook_build", Value: ptr(148), Unit: "build"})
	observations := "/v2/observers/harness/shuttle/entries/build-151-everywhere/observations"
	corrections := "/v2/observers/harness/shuttle/entries/build-151-everywhere/corrections"
	operator := map[string]any{"kind": "human", "ref": n.operator}

	before := n.revision()
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, observations, "no-facts", notebookBody(t, "notebook-observation-request.json", before,
			func(b map[string]any) { b["facts"] = []string{} }))
	}, http.StatusBadRequest, "malformed", fixtureError(t, "error-notebook-no-facts.json"))
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, observations, "lines", notebookBody(t, "notebook-observation-request.json", before,
			func(b map[string]any) { b["facts"] = []string{"Studio: 151.", "MacBook:\n151."} }))
	}, http.StatusBadRequest, "malformed",
		fixtureError(t, "error-notebook-fact-lines.json"))
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, observations, "outcome", notebookBody(t, "notebook-observation-request.json", before,
			func(b map[string]any) { b["outcome"] = "observed" }))
	}, http.StatusBadRequest, "malformed", fixtureError(t, "error-notebook-unknown-outcome.json"))
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, observations, "stale-observation", notebookBody(t, "notebook-observation-request.json", before-1))
	},
		http.StatusConflict, "revision_conflict", refusalText(staleNotebook(harness, before, before-1)))
	if len(n.releaseCalls()) != 0 {
		t.Fatal("a refused observation released a ticket")
	}

	seq := n.seq()
	r := n.send(http.MethodPost, observations, "observe-1", notebookBody(t, "notebook-observation-request.json", before))
	r.expect(t, http.StatusCreated, "notebook-observation-response.json")
	n.oneEvent(seq, r)
	n.pushed()
	if !reflect.DeepEqual(r.body["release"], map[string]any{"status": "applied", "ticket": tk, "reason": nil}) {
		t.Fatalf("release = %v", r.body["release"])
	}
	entry := asMap(r.body["entry"])
	newest := asMap(entry["observations"].([]any)[0])
	if entry["state"] != "answered" || newest["position"] != float64(2) || !reflect.DeepEqual(newest["author"], operator) ||
		newest["interpretation"] != nil || newest["corrects"] != nil ||
		!reflect.DeepEqual(newest["facts"], []any{"Studio: About weft reads build 151.", "MacBook: About weft reads build 151.", "iPhone: Settings reads build 152."}) {
		t.Fatalf("entry after the observation = %v", entry)
	}
	calls := n.releaseCalls()
	if len(calls) != 1 || calls[0].entry.ID != id || calls[0].requestID != "observe-1" ||
		*calls[0].observation.Author != (observer.Author{Kind: observer.AuthorHuman, Ref: n.operator}) {
		t.Fatalf("release calls = %+v", calls)
	}
	if stored := n.stored(id).Observations[1]; stored.Author == nil || *stored.Author != (observer.Author{Kind: observer.AuthorHuman, Ref: n.operator}) {
		t.Fatalf("stored observation author = %+v", stored.Author)
	}
	if again := n.send(http.MethodPost, observations, "observe-1", notebookBody(t, "notebook-observation-request.json", before)); !again.replayed || len(n.releaseCalls()) != 1 {
		t.Fatal("a replayed observation released again")
	}

	// A correction of the observer's row: the person's, moving nothing and
	// releasing nothing, the row it names marked.
	current := n.revision()
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, corrections, "wrong", notebookBody(t, "notebook-correction-request.json", current,
			func(b map[string]any) { b["wrong"] = " " }))
	}, http.StatusBadRequest, "malformed", fixtureError(t, "error-notebook-blank-wrong.json"))
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, corrections, "zero", notebookBody(t, "notebook-correction-request.json", current,
			func(b map[string]any) { b["corrects"] = 0 }))
	}, http.StatusBadRequest, "malformed", fixtureError(t, "error-notebook-corrects-invalid.json"))
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, corrections, "missing-row", notebookBody(t, "notebook-correction-request.json", current,
			func(b map[string]any) { b["corrects"] = 3 }))
	}, http.StatusBadRequest, "malformed", fixtureError(t, "error-notebook-corrects-missing-row.json"))
	seq = n.seq()
	r = n.send(http.MethodPost, corrections, "correct-1", notebookBody(t, "notebook-correction-request.json", current))
	r.expect(t, http.StatusCreated, "notebook-correction-response.json")
	n.oneEvent(seq, r)
	n.pushed()
	entry = asMap(r.body["entry"])
	rows := entry["observations"].([]any)
	correction, corrected := asMap(rows[0]), asMap(rows[2])
	if entry["state"] != "answered" || correction["position"] != float64(3) || !reflect.DeepEqual(correction["author"], operator) ||
		!reflect.DeepEqual(correction["corrects"], map[string]any{"observation": float64(1),
			"wrong": "read the MacBook's build from an install receipt left over from September; About weft read 151 at the time"}) ||
		corrected["position"] != float64(1) || corrected["corrected"] != true || asMap(rows[1])["corrected"] != false {
		t.Fatalf("entry after the correction = %v", entry)
	}
	if len(n.releaseCalls()) != 1 {
		t.Fatal("a correction released a ticket")
	}
	if c := n.stored(id).Observations[2]; c.Author == nil || c.Author.Kind != observer.AuthorHuman || c.Author.Ref != n.operator || c.Corrects == nil {
		t.Fatalf("stored correction = %+v", c)
	}
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, corrections, "of-correction", notebookBody(t, "notebook-correction-request.json", n.revision(),
			func(b map[string]any) { b["corrects"] = 3 }))
	}, http.StatusBadRequest, "malformed", fixtureError(t, "error-notebook-corrects-correction.json"))

	// Not yet releases nothing; a failed release is answered without its
	// reason, which the log carries.
	other := n.ask("installed", tk, "tk 8.13.0 or later is installed.")
	otherPath := "/v2/observers/harness/shuttle/entries/installed/observations"
	r = n.send(http.MethodPost, otherPath, "not-yet", notebookBody(t, "notebook-observation-request.json", n.revision(),
		func(b map[string]any) { b["outcome"] = observer.OutcomeInsufficient }))
	r.expect(t, http.StatusCreated, "notebook-observation-response.json")
	n.pushed()
	if !reflect.DeepEqual(r.body["release"], map[string]any{"status": "none", "ticket": nil, "reason": nil}) || len(n.releaseCalls()) != 1 ||
		asMap(r.body["entry"])["state"] != "observing" {
		t.Fatalf("not yet: release %v, state %v", r.body["release"], asMap(r.body["entry"])["state"])
	}
	n.mu.Lock()
	n.release = observer.DoorRelease{Status: observer.ReceiptFailed, Ticket: tk, Reason: "read ticket: /Users/operator/tickets: denied"}
	n.mu.Unlock()
	r = n.send(http.MethodPost, otherPath, "failed", notebookBody(t, "notebook-observation-request.json", n.revision()))
	r.expect(t, http.StatusCreated, "notebook-observation-response.json")
	n.pushed()
	if !reflect.DeepEqual(r.body["release"], map[string]any{"status": "failed", "ticket": tk, "reason": nil}) {
		t.Fatalf("failed release = %v", r.body["release"])
	}
	if !strings.Contains(n.logs.String(), "/Users/operator/tickets: denied") {
		t.Error("the failed release's reason is not in the log")
	}
	if n.stored(other).State != observer.StateAnswered {
		t.Fatal("a failed release undid the observation")
	}
}

// A release may wait on a tk server, so it is applied with no ledger
// transaction open: another process writes the same file meanwhile.
func TestNotebookReleaseLeavesLedgerWritable(t *testing.T) {
	n := newNotebookStudio(t)
	n.ask("build-151-everywhere", "weft/example-build-wait-6d7e", "Build 151 or later is on the Studio, the MacBook and the iPhone.")
	released := errors.New("no release was applied")
	n.service.releaseObserved = func(*observer.Entry, *observer.Assessment, string) observer.DoorRelease {
		other, err := ledger.Open(filepath.Join(n.root, "runs.db"))
		if err == nil {
			err = other.Pause("nightly-summary")
			other.Close()
		}
		released = err
		return n.release
	}
	r := n.send(http.MethodPost, "/v2/observers/harness/shuttle/entries/build-151-everywhere/observations", "observe-1",
		notebookBody(t, "notebook-observation-request.json", n.revision()))
	r.expect(t, http.StatusCreated, "notebook-observation-response.json")
	if released != nil {
		t.Fatalf("another process writing the ledger during the release: %v", released)
	}
}

// Retiring a question needs a reason and answers with the actions already in
// flight; a retired question takes no further write.
func TestServeNotebookRetire(t *testing.T) {
	n := newNotebookStudio(t)
	id := n.ask("review-under-ten-minutes", "weft/example-review-cap-2e3f", "A review stage finishes inside ten minutes.")
	action := n.claim(id, "note-review-under-ten-minutes", "weft/example-review-cap-2e3f", "", "")
	path := "/v2/observers/harness/shuttle/entries/review-under-ten-minutes/retire"
	current := n.revision()

	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, path, "no-reason", notebookBody(t, "notebook-retire-request.json", current,
			func(b map[string]any) { b["reason"] = "" }))
	}, http.StatusBadRequest, "malformed", fixtureError(t, "error-notebook-blank-reason.json"))
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, path, "null-reason", notebookBody(t, "notebook-retire-request.json", current,
			func(b map[string]any) { b["reason"] = nil }))
	}, http.StatusBadRequest, "malformed", fixtureError(t, "error-notebook-blank-reason.json"))
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, "/v2/observers/harness/shuttle/entries/days-repeated/retire", "not-found",
			notebookBody(t, "notebook-retire-request.json", current))
	}, http.StatusNotFound, "notebook_entry_not_found",
		fixtureError(t, "error-notebook-entry-not-found.json"))

	seq := n.seq()
	r := n.send(http.MethodPost, path, "retire-1", notebookBody(t, "notebook-retire-request.json", current))
	r.expect(t, http.StatusOK, "notebook-retire-response.json")
	n.oneEvent(seq, r)
	n.pushed()
	reason := "Reviews are bounded by expectedStageSeconds now, so the answer changes nothing."
	retirement := asMap(r.body["retirement"])
	if retirement["entry_id"] != id || retirement["reason"] != reason || !reflect.DeepEqual(retirement["in_flight"], []any{action}) {
		t.Fatalf("retirement = %v", retirement)
	}
	entry := asMap(r.body["entry"])
	held := asMap(entry["retirement"])
	if entry["state"] != "retired" || held["reason"] != reason || held["at"] != retirement["at"] || !reflect.DeepEqual(held["in_flight"], []any{action}) {
		t.Fatalf("retired entry = %v", entry)
	}
	if e := n.stored(id); e.State != observer.StateRetired || e.Retirement.Reason != reason {
		t.Fatalf("stored entry = %+v", e)
	}
	if r.body["revision"] != float64(current+1) {
		t.Fatalf("revision %v, want %d", r.body["revision"], current+1)
	}

	retired := fixtureError(t, "error-notebook-retired.json")
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, path, "retire-again", notebookBody(t, "notebook-retire-request.json", n.revision()))
	},
		http.StatusConflict, "notebook_entry_retired", retired)
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, "/v2/observers/harness/shuttle/entries/review-under-ten-minutes/observations", "observe-retired",
			notebookBody(t, "notebook-observation-request.json", n.revision()))
	}, http.StatusConflict, "notebook_entry_retired", retired)
	n.refusedUnchanged(func() response {
		return n.send(http.MethodPost, "/v2/observers/harness/shuttle/entries/review-under-ten-minutes/corrections", "correct-retired",
			notebookBody(t, "notebook-correction-request.json", n.revision()))
	}, http.StatusConflict, "notebook_entry_retired", retired)
}

// A change a run or the observer door makes is a notebook event at the
// revision it moved to, once; the host's first read records the revision it
// finds and announces nothing, and its own writes are not announced twice.
func TestServeNotebookEventForHeldChange(t *testing.T) {
	n := newNotebookStudio(t)
	n.ask("days-repeating", "", "Are the daily reports repeating?")
	seq := n.seq()
	n.tick()
	if events := n.notebookEvents(seq); len(events) != 0 {
		t.Fatalf("the first read announced %v", events)
	}
	n.ask("installed", "", "tk 8.13.0 or later is installed.")
	n.tick()
	n.tick()
	events := n.notebookEvents(seq)
	if len(events) != 1 || events[0]["observer"] != "harness/shuttle" || events[0]["revision"] != float64(n.revision()) {
		t.Fatalf("after the door's write = %v, want one event at revision %d", events, n.revision())
	}
	seq = n.seq()
	r := n.send(http.MethodPost, "/v2/observers/harness/shuttle/entries", "add", notebookBody(t, "notebook-question-request.json", n.revision()))
	r.expect(t, http.StatusCreated, "")
	n.pushed()
	n.tick()
	if events := n.notebookEvents(seq); len(events) != 1 {
		t.Fatalf("the host's write was announced %d times: %v", len(events), events)
	}
}
