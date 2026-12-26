package weftremote

import (
	"context"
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

	"shuttle/internal/ledger"
	"shuttle/internal/tkclient/tkservertest"
)

// host moves a host's tk config to hosted mode: the tickets under central are
// served by a tk server from here on, and the central_root the config still
// names holds a ticket of its own and one that cannot be read, so a read of it
// is either refused or shows.
func host(t *testing.T, central, tkConfig string) *tkservertest.Server {
	t.Helper()
	server := tkservertest.Start(t, central)
	stale := t.TempDir()
	writeTicketIn(t, stale, "weft", &ticket.Ticket{ID: "stale-0001", Status: ticket.StatusReady, Type: ticket.TypeFeature, Title: "Stale", Body: criterionBody})
	if err := os.WriteFile(filepath.Join(stale, "tickets", "weft", "garbled-0002.md"), []byte("---\nid: [unterminated\n---\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	config, err := os.ReadFile(tkConfig)
	if err != nil {
		t.Fatal(err)
	}
	hosted := strings.Replace(string(config), "central_root: "+central, "central_root: "+stale, 1)
	if hosted == string(config) {
		t.Fatalf("the config does not name %s:\n%s", central, config)
	}
	if err := os.WriteFile(tkConfig, []byte(server.Config()+hosted), 0o600); err != nil {
		t.Fatal(err)
	}
	return server
}

// catalogReads are the answers of every read the catalog, the reports and the
// frontier are served by, without as_of.
func (s *studio) catalogReads() map[string]string {
	s.t.Helper()
	reads := map[string]string{}
	for _, path := range []string{"/v2/projects", "/v2/tickets?project=weft", "/v2/tickets?project=loom", "/v2/tickets/" + groomedReport,
		"/v2/frontier?project=weft", "/v2/dashboard", "/v1/tickets"} {
		rec := s.request(s.t, http.MethodGet, path, "", "")
		if rec.Code != http.StatusOK {
			s.t.Fatalf("GET %s = %d %s", path, rec.Code, rec.Body.String())
		}
		reads[path] = strip(decode(s.t, rec.Body.Bytes()).(map[string]any))
	}
	return reads
}

func sameReads(t *testing.T, what string, got, want map[string]string) {
	t.Helper()
	for path := range want {
		if got[path] != want[path] {
			t.Errorf("%s: GET %s = %s\nwant %s", what, path, got[path], want[path])
		}
	}
}

// A hosted host answers its reads as a local one over the same tickets does.
// Changes other clients make on the tk server, in any project, are catalog
// events when they happen. While the server is away or its read is partial the
// catalog is refused rather than served stale or empty, and once it is back
// the changes made meanwhile arrive with no client asking.
func TestHostedCatalogReconnect(t *testing.T) {
	s := newReportStudio(t)
	s.ticket("loom", "first-0001", "First", ticket.StatusReady)
	s.sync()
	local, err := os.ReadFile(s.tkConfig)
	if err != nil {
		t.Fatal(err)
	}
	want := s.catalogReads()
	server := host(t, s.central, s.tkConfig)
	sameReads(t, "hosted", s.catalogReads(), want)

	web := httptest.NewServer(s.service)
	t.Cleanup(web.Close)
	c := &client{studio: s}
	c.rebuild()
	events := openStream(t, web, "")
	c.opening(t, events, false)
	// No tick comes in the test's time: what arrives came by the tk server's
	// events.
	s.service.catalogPoll = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	var watching sync.WaitGroup
	watching.Go(func() { s.service.watchCatalog(ctx) })
	watching.Go(func() { s.service.followTK(ctx) })
	t.Cleanup(func() { cancel(); watching.Wait() })

	weft, loom := s.revision("weft"), s.revision("loom")
	server.Call("ticket_edit", map[string]any{"id": "loom/first-0001", "title": "First, renamed"})
	c.consume(t, events, "loom", loom+1)
	if !strings.Contains(c.tickets["loom"], "First, renamed") {
		t.Fatalf("loom after a hosted edit = %s", c.tickets["loom"])
	}
	server.Call("ticket_edit", map[string]any{"id": groomingReport, "set": map[string]any{
		reportStateField: "groomed"}})
	c.consume(t, events, "weft", weft+1)
	report := s.get("/v2/tickets/" + groomingReport)["ticket"].(map[string]any)["report"].(map[string]any)
	if report["state"] != "groomed" {
		t.Fatalf("report after a hosted groom = %v", report)
	}

	refused := func(why string) {
		t.Helper()
		for _, path := range []string{"/v2/projects", "/v2/tickets?project=weft", "/v2/frontier?project=weft", "/v2/tickets/" + groomedReport} {
			body := s.errorBody(http.MethodGet, path, http.StatusInternalServerError, "malformed")
			errorShape(t).check(t, path, body)
			if message := body["error"].(map[string]any)["message"].(string); !strings.Contains(message, why) {
				t.Errorf("GET %s = %s, want %q", path, message, why)
			}
		}
		if rec := s.request(t, http.MethodGet, "/v1/tickets", "", ""); rec.Code != http.StatusInternalServerError {
			t.Errorf("GET /v1/tickets = %d %s", rec.Code, rec.Body.String())
		}
	}

	server.Stop()
	refused("internal service error")
	s.ticket("loom", "missed-0003", "Made while away", ticket.StatusReady)
	s.ticket("weft", "missed-0004", "Made while away", ticket.StatusReady)
	server.Run()
	c.consume(t, events, "loom", loom+2)
	waitFor(t, func() bool { return s.revision("weft") == weft+2 })
	c.rebuild()
	if !strings.Contains(c.tickets["loom"], "missed-0003") || !strings.Contains(c.tickets["weft"], "missed-0004") {
		t.Fatalf("after the server came back: loom = %s, weft = %s", c.tickets["loom"], c.tickets["weft"])
	}

	garbled := filepath.Join(s.central, "tickets", "weft", "garbled-0005.md")
	if err := os.WriteFile(garbled, []byte("---\nid: [unterminated\n---\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	refused("garbled-0005")
	if err := os.Remove(garbled); err != nil {
		t.Fatal(err)
	}

	for _, request := range server.Requests() {
		if !strings.HasPrefix(request, "GET ") {
			t.Errorf("the catalog sent %s", request)
		}
	}
	cancel()
	watching.Wait()
	hosted := s.catalogReads()
	if err := os.WriteFile(s.tkConfig, local, 0o600); err != nil {
		t.Fatal(err)
	}
	sameReads(t, "after the reconnect", hosted, s.catalogReads())
}

// beforeCommit runs change on the tk server between the next command's read
// and its commit: at the second time it asks the server where its graph is.
func beforeCommit(server *tkservertest.Server, change func(w http.ResponseWriter) bool) {
	var mu sync.Mutex
	asked := 0
	server.Intercept(func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != "/api/status" {
			return false
		}
		mu.Lock()
		asked++
		second := asked == 2
		mu.Unlock()
		return second && change(w)
	})
}

func (h *queueHost) entryCount() int {
	h.t.Helper()
	var n int
	if err := h.db().QueryRow(`SELECT count(*) FROM weft_entries`).Scan(&n); err != nil {
		h.t.Fatal(err)
	}
	return n
}

// Admission is decided on the tickets as the tk server holds them when it
// commits: of two launches of one ticket one is admitted, a dependency or a
// claim another client writes in between refuses, and a server that is away or
// reads partially admits nothing.
func TestHostedAdmissionConsistency(t *testing.T) {
	h := newQueueHost(t)
	raced := []string{"loom/raced-0001", "ticket/raced-0001", "warp/raced-0001"}
	for _, id := range append(slices.Clone(raced), "weft/blocked-0001", "weft/claimed-0002", "weft/holder-0003", "weft/queued-0004", "weft/later-0005", "weft/leased-0006", "weft/taken-0007", "loom/taken-0002") {
		h.ticket(id, ticket.StatusReady, 2)
	}
	h.ticket("weft/unfinished-0009", ticket.StatusBacklog, 2)
	server := host(t, h.central, h.tkConfig)
	depend := func(id string) {
		server.Call("ticket_dep", map[string]any{"id": id, "dep_id": "weft/unfinished-0009", "action": "add"})
	}
	claim := func(id string) { server.Call("ticket_claim", map[string]any{"id": id, "owner": "another-session"}) }
	// frontier is the project's preview and the submission that confirms it.
	frontier := func(project string) (map[string]any, string) {
		preview := h.send(http.MethodGet, "/v2/frontier?project="+project, "", "").body["frontier"].(map[string]any)
		tickets, err := json.Marshal(preview["admissible"])
		if err != nil {
			t.Fatal(err)
		}
		return preview, fmt.Sprintf(`{"contract_version":"weft-service/v2","project":%q,"catalog_revision":%v,"tickets":%s}`,
			project, preview["catalog_revision"], tickets)
	}

	// Two launches of one ticket: exactly one runs.
	h.mode("weft/holder-0003", "hold")
	first, second := h.launch("weft/holder-0003", "once-1"), h.launch("weft/holder-0003", "once-2")
	first.expect(t, http.StatusAccepted, "launch-response.json")
	second.refused(t, http.StatusConflict, "ticket_in_flight")
	runID := entryOf(first)["run_id"].(string)
	// The holder going live raises weft's catalog_revision, so it is live before
	// the frontier below is previewed.
	h.waitPhase(runID, ledger.WeftPhaseRunning)

	admitted := h.entryCount()
	beforeCommit(server, func(http.ResponseWriter) bool { depend("weft/blocked-0001"); return false })
	message := h.launch("weft/blocked-0001", "blocked").refused(t, http.StatusConflict, "ticket_not_eligible")
	if !strings.Contains(message, "weft/unfinished-0009") {
		t.Errorf("refusal = %s, want it to name the dependency", message)
	}

	beforeCommit(server, func(http.ResponseWriter) bool { claim("weft/leased-0006"); return false })
	message = h.launch("weft/leased-0006", "leased").refused(t, http.StatusConflict, "ticket_not_eligible")
	if !strings.Contains(message, "another-session") {
		t.Errorf("refusal = %s, want it to name the claim's owner", message)
	}
	server.Intercept(nil)
	eligibility := h.get("/v2/tickets/weft/leased-0006")["ticket"].(map[string]any)["eligibility"].(map[string]any)
	if reasons := eligibility["reasons"].([]any); eligibility["state"] != "ineligible" || len(reasons) != 1 ||
		reasons[0].(map[string]any)["code"] != "run_in_flight" || !strings.Contains(reasons[0].(map[string]any)["detail"].(string), "another-session") {
		t.Errorf("a claimed ticket's eligibility = %v", eligibility)
	}

	preview, submission := frontier("weft")
	if !slices.Contains(preview["admissible"].([]any), any("weft/claimed-0002")) {
		t.Fatalf("frontier = %v, want weft/claimed-0002 on it", preview)
	}
	beforeCommit(server, func(http.ResponseWriter) bool { claim("weft/claimed-0002"); return false })
	message = h.send(http.MethodPost, "/v2/frontier", "frontier", submission).refused(t, http.StatusConflict, "revision_conflict")
	if !strings.Contains(message, "weft/claimed-0002") {
		t.Errorf("refusal = %s, want it to name the claimed ticket", message)
	}

	// A server that goes away before the commit, one that is away, and one
	// whose read is partial.
	beforeCommit(server, func(w http.ResponseWriter) bool {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"the store could not be read","kind":"unavailable"}`))
		return true
	})
	h.launch("weft/later-0005", "later").refused(t, http.StatusInternalServerError, "malformed")
	server.Intercept(nil)
	server.Stop()
	h.launch("weft/later-0005", "later").refused(t, http.StatusInternalServerError, "malformed")
	server.Run()
	garbled := filepath.Join(h.central, "tickets", "loom", "garbled-0001.md")
	if err := os.WriteFile(garbled, []byte("---\nid: [unterminated\n---\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	h.launch("weft/later-0005", "later").refused(t, http.StatusInternalServerError, "malformed")
	h.send(http.MethodGet, "/v2/projects", "", "").refused(t, http.StatusInternalServerError, "malformed")
	if err := os.Remove(garbled); err != nil {
		t.Fatal(err)
	}
	if n := h.entryCount(); n != admitted {
		t.Fatalf("the refused admissions left %d entries, want %d", n, admitted)
	}

	// An entry waiting behind the holder is judged as tk reads when its turn
	// comes, and the launch refused above is admitted under the same key.
	queued := entryOf(h.launch("weft/queued-0004", "queued"))
	taken := entryOf(h.launch("weft/taken-0007", "taken"))
	later := entryOf(h.launch("weft/later-0005", "later"))
	if reason, _ := waiting(queued); reason != "repository_reserved" {
		t.Fatalf("queued entry = %v", queued)
	}
	depend("weft/queued-0004")
	claim("weft/taken-0007")
	h.release("weft/holder-0003")
	h.waitPhase(runID, ledger.WeftPhaseParked)
	h.waitPhase(h.waitDispatched(later["entry_id"].(string)), ledger.WeftPhaseParked)
	if e := h.entry(queued["entry_id"].(string)); e["state"] != "invalidated" || e["run_id"] != nil {
		t.Fatalf("the entry whose ticket became blocked = %v", e)
	}
	refusedClaim := func(entryID string) {
		t.Helper()
		e := h.entry(entryID)
		invalidated, _ := e["invalidated"].(map[string]any)
		if e["state"] != "invalidated" || e["run_id"] != nil || invalidated["reason"] != ledger.WeftInvalidTicket ||
			!strings.Contains(invalidated["detail"].(string), "another-session") {
			t.Fatalf("the entry whose ticket was claimed = %v", e)
		}
	}
	refusedClaim(taken["entry_id"].(string))
	for id, runs := range map[string]int{"weft/holder-0003": 1, "weft/later-0005": 1, "weft/queued-0004": 0, "weft/blocked-0001": 0, "weft/claimed-0002": 0,
		"weft/leased-0006": 0, "weft/taken-0007": 0} {
		if got := h.invocations(id); len(got) != runs {
			t.Errorf("%s ran %v, want %d runs", id, got, runs)
		}
	}

	// A claim does not hold back the run already on the ticket, whose agent may
	// be the one that took it.
	claim("weft/holder-0003")
	h.mode("weft/holder-0003", "park")
	answered := entryOf(h.send(http.MethodPost, "/v2/runs/"+runID+"/answer", "answer", fmt.Sprintf(
		`{"contract_version":"weft-service/v2","question_id":%q,"answer":"The flat one."}`, h.run(runID).Question.ID)))
	if answered["state"] != "dispatched" || answered["run_id"] != runID {
		t.Fatalf("the answer of a run whose ticket is claimed = %v", answered)
	}

	// The same two launches with a dependency written while they run.
	for _, id := range raced {
		h.mode(id, "hold")
		results := make([]response, 2)
		var wg sync.WaitGroup
		for i := range results {
			wg.Go(func() { results[i] = h.launch(id, fmt.Sprintf("race-%s-%d", id, i)) })
		}
		wg.Go(func() { depend(id) })
		wg.Wait()
		started := 0
		for _, r := range results {
			switch r.code {
			case http.StatusAccepted:
				started++
			case http.StatusConflict:
			default:
				t.Fatalf("a raced launch of %s = %d %s", id, r.code, r.raw)
			}
		}
		if started > 1 {
			t.Fatalf("%s was admitted %d times: %s, %s", id, started, results[0].raw, results[1].raw)
		}
		if started == 1 {
			waitFor(t, func() bool { return len(h.invocations(id)) == 1 })
		} else if got := h.invocations(id); len(got) != 0 {
			t.Fatalf("%s was refused and ran %v", id, got)
		}
		h.release(id)
	}
	h.settle()
	for _, id := range raced {
		if got := h.invocations(id); len(got) > 1 {
			t.Fatalf("%s ran %v", id, got)
		}
	}

	// A frontier entry waiting is held to a claim as a launch is.
	if err := h.store.Pause(ledger.WeftAgent); err != nil {
		t.Fatal(err)
	}
	_, submission = frontier("loom")
	admission := h.send(http.MethodPost, "/v2/frontier", "frontier-loom", submission)
	admission.expect(t, http.StatusAccepted, "frontier-response.json")
	entries := admission.body["entries"].([]any)
	if len(entries) != 1 || entries[0].(map[string]any)["ticket"] != "loom/taken-0002" {
		t.Fatalf("loom's frontier admitted %v", entries)
	}
	claim("loom/taken-0002")
	if err := h.store.Resume(ledger.WeftAgent); err != nil {
		t.Fatal(err)
	}
	h.service.dispatch()
	refusedClaim(entries[0].(map[string]any)["entry_id"].(string))
}

// A launch whose commit waits on a tk server that has stopped answering holds
// no ledger lock: another process writes the same file meanwhile, and the
// launch fails with nothing admitted or run.
func TestHostedStallLeavesLedgerWritable(t *testing.T) {
	h := newQueueHost(t)
	const stalled = "weft/stalled-0001"
	h.ticket(stalled, ticket.StatusReady, 2)
	server := host(t, h.central, h.tkConfig)
	waiting, ended := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(ended) })
	beforeCommit(server, func(http.ResponseWriter) bool {
		close(waiting)
		<-ended
		return true
	})
	launched := make(chan response, 1)
	go func() { launched <- h.launch(stalled, "stalled") }()
	select {
	case <-waiting:
	case r := <-launched:
		t.Fatalf("the launch asked the tk server once and answered %d %s", r.code, r.raw)
	}

	other, err := ledger.Open(filepath.Join(h.root, "runs.db"))
	if err != nil {
		t.Fatalf("another process opening the ledger during the stall: %v", err)
	}
	t.Cleanup(func() { other.Close() })
	if err := other.Pause("nightly-summary"); err != nil {
		t.Fatalf("another process writing the ledger during the stall: %v", err)
	}
	select {
	case r := <-launched:
		t.Fatalf("the launch answered %d %s before the write was made", r.code, r.raw)
	default:
	}

	r := <-launched
	r.refused(t, http.StatusInternalServerError, "malformed")
	if n := h.entryCount(); n != 0 {
		t.Errorf("the failed launch left %d entries", n)
	}
	if got := h.invocations(stalled); len(got) != 0 {
		t.Errorf("the failed launch ran %v", got)
	}
}

// Of two requests under one key that both read tk before either commits, the
// second is the first's replay, though the tk server answers nothing once the
// first has committed.
func TestHostedTwinReplaysWithoutServer(t *testing.T) {
	h := newQueueHost(t)
	const twin = "weft/twin-0001"
	h.ticket(twin, ticket.StatusReady, 2)
	server := host(t, h.central, h.tkConfig)
	var mu sync.Mutex
	asked := 0
	bothRead := make(chan struct{})
	server.Intercept(func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != "/api/status" {
			return false
		}
		mu.Lock()
		asked++
		n := asked
		mu.Unlock()
		if n == 2 {
			close(bothRead)
		}
		// The two reads made outside the lock, then the first commit's.
		if n <= 3 {
			<-bothRead
			return false
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		return true
	})
	results := make([]response, 2)
	var wg sync.WaitGroup
	for i := range results {
		wg.Go(func() { results[i] = h.launch(twin, "twin") })
	}
	wg.Wait()
	for _, r := range results {
		r.expect(t, http.StatusAccepted, "launch-response.json")
	}
	if results[0].raw != results[1].raw || results[0].replayed == results[1].replayed {
		t.Fatalf("twins = %+v, want one answer and its replay", results)
	}
}

// A trial on a hosted machine is picked, admitted, dispatched and settled from
// its own store with no request to the tk server, whether or not entries of the
// host catalog wait beside it: those keep their places, and the watch of tk
// dispatches one that waited on the slot the trial held. Nothing in the trial
// writes the tk server's tickets.
func TestHostedTrialStoreSeparation(t *testing.T) {
	trialStepsAskNothing(t)

	h := probed(t)
	const shared, holder, queued, capped = "weft/shared-0001", "weft/holder-0002", "weft/queued-0003", "loom/capped-0004"
	for _, id := range []string{shared, holder, queued, capped} {
		h.ticket(id, ticket.StatusReady, 2)
	}
	server := host(t, h.central, h.tkConfig)
	h.mode(holder, "hold")
	h.mode(shared, "hold")
	h.send(http.MethodPut, "/v2/queue/capacity", "cap-2", fmt.Sprintf(
		`{"contract_version":"weft-service/v2","cap":2,"revision":%d}`, h.queueRevision())).expect(t, http.StatusOK, "capacity-response.json")
	holding := entryOf(h.launch(holder, "holder"))["run_id"].(string)
	waitingEntry := entryOf(h.launch(queued, "queued"))
	if reason, _ := waiting(waitingEntry); reason != "repository_reserved" {
		t.Fatalf("queued entry = %v", waitingEntry)
	}
	waitFor(t, func() bool { return len(h.invocations(holder)) == 1 })
	before := h.storeFiles()
	quiet := func(step string) {
		t.Helper()
		if got := server.Requests(); len(got) != 0 {
			t.Fatalf("%s asked the tk server: %v", step, got)
		}
	}
	server.Requests()

	cell := h.trialCell("c-0060", shared)
	launched := h.send(http.MethodPost, "/v2/launches", "trial", cell.request(t, shared))
	launched.expect(t, http.StatusAccepted, "launch-response-trial.json")
	runID, _ := entryOf(launched)["run_id"].(string)
	if runID == "" {
		t.Fatalf("trial entry = %v, want it dispatched", entryOf(launched))
	}
	waitFor(t, func() bool { return len(h.invocations(shared)) == 1 })
	quiet("the trial launch")
	if e := h.entry(waitingEntry["entry_id"].(string)); !reflect.DeepEqual(e, waitingEntry) {
		t.Fatalf("the waiting entry = %v, want it as it was, %v", e, waitingEntry)
	}
	cappedEntry := entryOf(h.launch(capped, "capped"))
	if reason, _ := waiting(cappedEntry); reason != "capacity" {
		t.Fatalf("capped entry = %v", cappedEntry)
	}
	server.Requests()

	h.release(shared)
	h.waitPhase(runID, ledger.WeftPhaseParked)
	waitFor(t, func() bool { return len(h.service.tkMoved) == 1 })
	quiet("the trial's settled segment")
	hello := firstEvent(t, h.run(runID).Segments[0].RunDir.String)
	environment := hello["environment"].(map[string]any)
	if environment["tk_store_root"] != cell.store {
		t.Fatalf("the trial ran in %v, want %s", environment, cell.store)
	}

	// No tick comes in the test's time: the watch dispatches because the
	// trial's settling woke it.
	h.service.catalogPoll = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	var watching sync.WaitGroup
	watching.Go(func() { h.service.watchCatalog(ctx) })
	t.Cleanup(func() { cancel(); watching.Wait() })
	h.waitPhase(h.waitDispatched(cappedEntry["entry_id"].(string)), ledger.WeftPhaseParked)

	h.release(holder)
	h.waitPhase(holding, ledger.WeftPhaseParked)
	h.waitPhase(h.waitDispatched(waitingEntry["entry_id"].(string)), ledger.WeftPhaseParked)
	for _, request := range server.Requests() {
		if !strings.HasPrefix(request, "GET ") {
			t.Errorf("the tk server was sent %s", request)
		}
	}
	if after := h.storeFiles(); !reflect.DeepEqual(after, before) {
		t.Fatalf("the tk server's tickets changed:\n%v\nwant\n%v", after, before)
	}
}

// trialStepsAskNothing takes trial runs through every command there is on a
// run, each reap and the host's own cleanup, most of it with the tk server
// away, and none of them asks it anything.
func trialStepsAskNothing(t *testing.T) {
	t.Helper()
	h := newHostCleanupHost(t)
	const steps, lands = "evalcell/steps-0001", "evalcell/lands-0002"
	h.ticket("weft/untouched-0001", ticket.StatusReady, 2)
	server := host(t, h.central, h.tkConfig)
	before := h.storeFiles()
	quiet := func(step string) {
		t.Helper()
		if got := server.Requests(); len(got) != 0 {
			t.Fatalf("a trial's %s asked the tk server: %v", step, got)
		}
	}
	command := func(run *ledger.WeftRun, name, body string, status int) response {
		t.Helper()
		r := h.send(http.MethodPost, "/v2/runs/"+run.ID+"/"+name, fmt.Sprintf("%s-%s-%d", name, run.ID, len(run.Segments)), body)
		if r.code != status {
			t.Fatalf("a trial's %s = %d %s", name, r.code, r.raw)
		}
		return r
	}

	cell := h.trialCell("c-0070", steps)
	h.gitCheckout(cell)
	const first, second, third = "20261002T100000Z-00000001", "20261002T100000Z-00000002", "20261002T100000Z-00000003"
	// parks is a segment that asks a question: worker's, resuming resumed.
	parks := func(worker string, resumed, answer any) workerLines {
		hello := maps.Clone(h.trialLanding(cell, steps)[0])
		hello["worker_run_id"], hello["resumed"], hello["answer"] = worker, resumed, answer
		parked := decode(t, fixtureBytes(t, "worker-parked.json")).(map[string]any)
		parked["worker_run_id"] = worker
		parked["summary"].(map[string]any)["report"].(map[string]any)["ticket"] = steps
		return workerLines{hello, parked}
	}
	// Each wait reads the run again once it is reaped: the read that saw the
	// reap may be of the run a commit before it.
	parked := func(runID string, segments int) *ledger.WeftRun {
		t.Helper()
		waitFor(t, func() bool {
			run := h.run(runID)
			return len(run.Segments) == segments && run.Phase == ledger.WeftPhaseParked && h.reaped(run)
		})
		return h.run(runID)
	}
	h.script(steps, 1, parks(first, nil, nil))
	launched := entryOf(h.send(http.MethodPost, "/v2/launches", "steps", cell.request(t, steps)))
	run := parked(launched["run_id"].(string), 1)
	h.addWorktree(run)
	quiet("launch")

	server.Stop()
	h.script(steps, 2, parks(second, first, "@QID@"))
	command(run, "answer", fmt.Sprintf(`{"contract_version":"weft-service/v2","question_id":%q,"answer":"The flat one."}`, run.Question.ID),
		http.StatusAccepted)
	run = parked(run.ID, 2)
	quiet("answer")

	command(run, "stop", revisionBody(run.Revision), http.StatusOK)
	h.script(steps, 3, parks(third, second, nil))
	command(run, "resume", revisionBody(h.run(run.ID).Revision), http.StatusAccepted)
	run = parked(run.ID, 3)
	quiet("stop and resume")

	command(run, "stop", revisionBody(run.Revision), http.StatusOK)
	run = h.run(run.ID)
	h.script(steps, 4, maintainedLine(t, "worker-maintained-archive.json", map[string]any{
		"archive_ref": ledger.WeftArchiveRef(run.ID), "head": run.Head.String}))
	fresh := entryOf(command(run, "fresh", freshBody(run.Revision, run.Worktree, run.Head.String), http.StatusAccepted))
	run = parked(h.waitDispatched(fresh["entry_id"].(string)), 1)
	quiet("fresh start")

	// Finished in its own store, the stopped run is the host's to clean.
	writeTicketIn(t, cell.store, "evalcell", &ticket.Ticket{ID: "steps-0001", Status: ticket.StatusDone, Type: ticket.TypeFeature,
		Priority: 2, Title: "Trial steps-0001", Body: criterionBody})
	command(run, "stop", revisionBody(run.Revision), http.StatusOK)
	cleaned := func(runID string) {
		t.Helper()
		waitFor(t, func() bool {
			run := h.run(runID)
			return run.Disposition == ledger.WeftDispositionCleaned && h.reaped(run)
		})
	}
	cleaned(run.ID)
	if entries := h.cleanupEntries(run.ID); len(entries) != 1 || entries[0].token != ledger.WeftHostToken {
		t.Fatalf("the finished trial's cleanup = %+v", entries)
	}
	quiet("host-started cleanup")

	// A landing lost twice, reconciled by command, then dismissed.
	cell = h.trialCell("c-0071", lands)
	h.gitCheckout(cell)
	h.script(lands, 1, append(through(t, h.trialLanding(cell, lands), "land_step_result", "push"), dieLine))
	h.script(lands, 2, workerLines{dieLine})
	landing := entryOf(h.send(http.MethodPost, "/v2/launches", "lands", cell.request(t, lands)))["run_id"].(string)
	settled := func(segments int, state string) {
		t.Helper()
		waitFor(t, func() bool {
			run := h.run(landing)
			return len(run.Segments) == segments && run.SettlementState == state && h.reaped(run)
		})
		run = h.run(landing)
	}
	settled(2, ledger.WeftSettlementNotLanded)
	h.addWorktree(run)
	h.script(lands, 3, reconcileLines(t, [3]string{"done", "done", "not_done"}, run.Head.String, run.Base.String, "mark_done"))
	command(run, "reconcile", revisionBody(run.Revision), http.StatusAccepted)
	settled(3, ledger.WeftSettlementLanded)
	quiet("reconcile")
	command(run, "dismiss", dismissBody(run.Revision, run.Worktree), http.StatusAccepted)
	cleaned(landing)
	quiet("dismiss")

	if after := h.storeFiles(); !reflect.DeepEqual(after, before) {
		t.Fatalf("the tk server's tickets changed:\n%v\nwant\n%v", after, before)
	}
}

// storeFiles is every ticket file of the host's store, by path.
func (h *queueHost) storeFiles() map[string]string {
	h.t.Helper()
	paths, err := filepath.Glob(filepath.Join(h.central, "tickets", "*", "*.md"))
	if err != nil || len(paths) == 0 {
		h.t.Fatalf("store files = %v, %v", paths, err)
	}
	files := map[string]string{}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			h.t.Fatal(err)
		}
		files[path] = string(data)
	}
	return files
}

// The writes that open the local store are refused on a hosted machine, by
// the client's request and by the report intake alike, and write neither
// store.
func TestHostedWritesNotServed(t *testing.T) {
	s := newReportStudio(t)
	server := host(t, s.central, s.tkConfig)
	rec := s.request(t, http.MethodPost, "/v2/tickets/"+noReport+"/edit", "edit",
		`{"contract_version":"weft-service/v2","status":null,"priority":0,"read_status":"backlog","read_priority":2}`)
	doc := decode(t, rec.Body.Bytes()).(map[string]any)
	message, _ := doc["error"].(map[string]any)["message"].(string)
	if rec.Code != http.StatusNotImplemented || doc["error"].(map[string]any)["code"] != "capability_not_served" ||
		!strings.Contains(message, "tk is hosted at "+server.URL) {
		t.Fatalf("a hosted edit = %d %s", rec.Code, rec.Body.String())
	}

	h := newIntakeHost(t)
	h.projects("weft")
	intake := host(t, h.central, h.tkConfig)
	expectAccepted(t, h.report(reportNew), reportID)
	h.service.fileStoredReports()
	stored, err := h.store.SnagReport(reportID)
	if err != nil || !strings.Contains(stored.Reason, "tk is hosted at "+intake.URL) {
		t.Fatalf("stored report = %+v, %v, want it kept and saying why", stored, err)
	}
	if got := h.uploaded(); len(got) != 0 {
		t.Fatalf("%d pictures were uploaded for a report that cannot be filed", len(got))
	}
	for _, got := range [][]string{server.Requests(), intake.Requests()} {
		for _, request := range got {
			if !strings.HasPrefix(request, "GET ") {
				t.Errorf("a refused write sent %s", request)
			}
		}
	}
}

// A report waiting to be groomed on a hosted machine is left as it is: no run
// is claimed, so none of its attempts is spent.
func TestHostedGroomSpendsNoAttempt(t *testing.T) {
	h := newGroomHost(t)
	h.filed()
	server := host(t, h.central, h.tkConfig)
	h.writeFixture(groomFixture)
	runID, err := h.pipeline.GroomReport(context.Background(), h.def, reportID, ledger.TriggerReport, h.claim)
	if runID != "" || err == nil || !strings.Contains(err.Error(), "tk is hosted at "+server.URL) {
		t.Fatalf("groom on a hosted machine = %q, %v", runID, err)
	}
	if stored := h.stored(reportID); stored.GroomAttempts != 0 || stored.GroomedAt != "" || len(h.groomRuns()) != 0 {
		t.Fatalf("stored = attempts %d groomed_at %q, %d runs, want it untouched", stored.GroomAttempts, stored.GroomedAt, len(h.groomRuns()))
	}
}
