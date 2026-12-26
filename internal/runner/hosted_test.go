package runner

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/agentdef"
	"shuttle/internal/ledger"
	observercontract "shuttle/internal/observer"
	"shuttle/internal/schedule"
	"shuttle/internal/tkclient"
	"shuttle/internal/tkclient/tkservertest"
)

// Preflight of a hosted machine asks the tk server in place of looking for
// central_root, and refuses the run when it does not answer.
func TestHostedPreflightAsksTheServer(t *testing.T) {
	p, d, dir, _ := preflightFixture(t)
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "tickets", "weft"), 0o755); err != nil {
		t.Fatal(err)
	}
	server := tkservertest.Start(t, root)
	p.Config.Paths.TKConfig = filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(p.Config.Paths.TKConfig, []byte(server.Config()+"projects: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	d.Manifest.Inputs = []agentdef.Input{{Provider: "tk-journal"}, {Provider: "tk-tickets"}}
	if _, err := p.Check(context.Background(), d, dir); err != nil {
		t.Fatal(err)
	}
	server.Stop()
	if _, err := p.Check(context.Background(), d, dir); err == nil || !strings.Contains(err.Error(), "input.tk-tickets") {
		t.Fatalf("preflight with the tk server away = %v", err)
	}
}

// A groom and an observer's actions on a hosted machine land on the tk
// server's tickets, each under its own source, never twice and never over a
// state they did not read, and the local store the config still names is
// neither read nor written.
func TestHostedRunnerTicketActions(t *testing.T) {
	t.Run("observer actions", hostedObserverActions)
	t.Run("observer door", hostedDoorRelease)
	t.Run("observer stale read", hostedObserverStaleRead)
	t.Run("observer lost answer", hostedObserverLostAnswer)
	t.Run("observer destination moved", hostedObserverDestinationMoved)
	t.Run("observer server away", hostedObserverServerAway)
	t.Run("observer incomplete read", hostedObserverIncompleteRead)
	t.Run("groom", hostedGroom)
	t.Run("groom raced", hostedGroomRaced)
	t.Run("groom lost answer", hostedGroomLostAnswer)
	t.Run("groom server away", hostedGroomServerAway)
}

// hostedTK is a fixture's tickets behind a tk server, and the copy of them the
// config's central_root names, on which a local read or write would succeed.
type hostedTK struct {
	*tkservertest.Server
	central string
	config  string
	stale   string
	before  map[string]string
}

func hostTickets(t *testing.T, tk *tkFixture) *hostedTK {
	t.Helper()
	h := &hostedTK{Server: tkservertest.Start(t, tk.central), central: tk.central, config: tk.config, stale: t.TempDir()}
	if err := os.CopyFS(h.stale, os.DirFS(tk.central)); err != nil {
		t.Fatal(err)
	}
	h.before = storeFiles(t, h.stale)
	h.configure(t, func(local string) string {
		return h.Config() + strings.Replace(local, "central_root: "+tk.central, "central_root: "+h.stale, 1)
	})
	return h
}

func (h *hostedTK) configure(t *testing.T, edit func(string) string) {
	t.Helper()
	data, err := os.ReadFile(h.config)
	if err != nil {
		t.Fatal(err)
	}
	edited := edit(string(data))
	if edited == string(data) {
		t.Fatalf("the tk config was not changed:\n%s", data)
	}
	if err := os.WriteFile(h.config, []byte(edited), 0o600); err != nil {
		t.Fatal(err)
	}
}

func storeFiles(t *testing.T, root string) map[string]string {
	t.Helper()
	files := map[string]string{}
	if err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		files[path] = string(data)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return files
}

func (h *hostedTK) localUntouched(t *testing.T) {
	t.Helper()
	if after := storeFiles(t, h.stale); !reflect.DeepEqual(after, h.before) {
		t.Errorf("the local store changed:\n%v\nwant\n%v", after, h.before)
	}
}

// shownTicket is a ticket as another client of the server reads it.
type shownTicket struct {
	ID          string                  `json:"id"`
	Title       string                  `json:"title"`
	Status      ticket.Status           `json:"status"`
	Priority    int                     `json:"priority"`
	Tags        []string                `json:"tags"`
	Description string                  `json:"description"`
	Design      string                  `json:"design"`
	Acceptance  string                  `json:"acceptance_criteria"`
	Notes       []struct{ Text string } `json:"notes"`
	Actions     []ticket.ActionReceipt  `json:"actions"`
	WaitingOn   string                  `json:"waiting_on"`
	State       string                  `json:"report-state"`
	GroomedAt   string                  `json:"report-groomed-at"`
}

func (h *hostedTK) show(t *testing.T, id string) shownTicket {
	t.Helper()
	data, err := json.Marshal(h.Call("ticket_show", map[string]any{"id": id}))
	if err != nil {
		t.Fatal(err)
	}
	var shown shownTicket
	if err := json.Unmarshal(data, &shown); err != nil {
		t.Fatal(err)
	}
	return shown
}

// count is how many tickets of the project another client lists.
func (h *hostedTK) count(t *testing.T) int {
	t.Helper()
	return int(h.Call("ticket_list", map[string]any{"project": tkProject})["total"].(float64))
}

// sources is whom the server's mutation log attributes the project's writes
// to, less those made by Call.
func (h *hostedTK) sources(t *testing.T) []string {
	t.Helper()
	log, err := os.ReadFile(filepath.Join(h.central, "state", tkProject, "mutations.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var sources []string
	for line := range strings.Lines(string(log)) {
		var entry ticket.MutationEntry
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatal(err)
		}
		if entry.Source != "agent" {
			sources = append(sources, entry.Source)
		}
	}
	return sources
}

// onWrite runs f before the first call of tool reaches the server; f is
// whether it answered the call.
func (h *hostedTK) onWrite(tool string, f func(r *http.Request) bool) {
	var reached atomic.Bool
	h.Intercept(func(_ http.ResponseWriter, r *http.Request) bool {
		return r.URL.Path == "/api/"+tool && reached.CompareAndSwap(false, true) && f(r)
	})
}

// cut serves the first call of tool and loses its answer.
func (h *hostedTK) cut(tool string) {
	h.onWrite(tool, func(r *http.Request) bool { h.Cut(r); return true })
}

const doorSource = "shuttle/observer-door:harness/shuttle"

func observerSource(to *ticketObserver) string {
	return "shuttle/observer:" + to.question.Identity.Domain + "/" + to.question.Identity.Observer
}

// observerCase is one kind of observer action: the question it is proposed on
// and the state it applies to.
type observerCase struct {
	name       string
	kind       string
	assessment func(*testing.T) *observercontract.Assessment
	arrange    func(*testing.T, *ticketObserver)
	// id is the receipt's; "" is the action's own, or a discovery's finding
	// key.
	id      string
	receipt ticket.ReceiptKind
	status  ticket.Status
	tool    string
}

const relatedSlug = "investigate-subject-line-7c1d"

var observerCases = []observerCase{
	{name: "note", kind: observercontract.ActionTicketNote, assessment: observedAnswer,
		receipt: ticket.ReceiptApply, status: ticket.StatusDone, tool: tkclient.ToolApplyAction},
	{name: "reopen", kind: observercontract.ActionTicketReopen,
		assessment: func(t *testing.T) *observercontract.Assessment { return harnessAssessment(t, "assessment.json") },
		id:         observerReopenActionID, receipt: ticket.ReceiptApply, status: ticket.StatusOpen, tool: tkclient.ToolApplyAction},
	{name: "release", kind: observercontract.ActionTicketRelease, assessment: observedAnswer,
		arrange: func(t *testing.T, to *ticketObserver) { to.park(t, nil) },
		id:      observerReleaseActionID, receipt: ticket.ReceiptApply, status: ticket.StatusReady, tool: tkclient.ToolApplyAction},
	{name: "finish", kind: observercontract.ActionTicketFinish, assessment: observedAnswer,
		arrange: func(t *testing.T, to *ticketObserver) { to.park(t, genericStep) },
		id:      observerFinishActionID, receipt: ticket.ReceiptApply, status: ticket.StatusDone, tool: tkclient.ToolApplyAction},
	{name: "discovery", kind: observercontract.ActionTicketOpen, assessment: observedFinding,
		receipt: ticket.ReceiptDiscover, status: ticket.StatusBacklog, tool: tkclient.ToolDiscover},
	{name: "related note", kind: observercontract.ActionTicketOpen, assessment: observedFinding,
		arrange: func(t *testing.T, to *ticketObserver) {
			to.tk.write(t, tkProject, &ticket.Ticket{ID: relatedSlug, Status: ticket.StatusReady, Type: ticket.TypeBug, Priority: 2,
				Title: "Investigate subject line drift", Body: "The subject does not follow the headline.\n"})
		},
		receipt: ticket.ReceiptApply, status: ticket.StatusReady, tool: tkclient.ToolApplyAction},
}

// hostedObserver is the case's observer on a hosted machine, with what its
// model answers.
func hostedObserver(t *testing.T, c observerCase) (*ticketObserver, *hostedTK, *observercontract.Action, map[string]any) {
	t.Helper()
	assessment := c.assessment(t)
	experiment := "experiment.json"
	if assessment.Finding != nil {
		experiment = ""
	}
	to := newTicketObserver(t, experiment, []*observercontract.Bundle{assessment.Evidence})
	if c.arrange != nil {
		c.arrange(t, to)
	}
	target := to.ticketID
	if c.kind == observercontract.ActionTicketOpen {
		target = ""
	}
	action := proposal(to.question.Identity, "act", c.kind, assessment.EntryID(), target,
		"Two of three nights bear it out.", assessment.Evidence.Sources[:1])
	if c.kind == observercontract.ActionTicketReopen {
		action.Evidence = assessment.Evidence.Sources
	}
	if c.kind == observercontract.ActionTicketOpen {
		action.Title = "Subject line drift in the daily email"
	}
	return to, hostTickets(t, to.tk), action, silentManifest([]any{assessment}, []any{action})
}

// landed holds the case's action to one write on the server: the receipt under
// the observer's source, one note, the status, and the record and notebook
// receipt naming it.
func (c observerCase) landed(t *testing.T, to *ticketObserver, h *hostedTK, action *observercontract.Action, record observerActionRecord) {
	t.Helper()
	if record.Stage != actionStageSettled || record.Outcome != observercontract.ReceiptApplied || record.Store != h.URL || record.Ticket == "" {
		t.Fatalf("record = %+v, want it settled applied on %s", record, h.URL)
	}
	id := c.id
	if id == "" {
		if id = action.ID; c.receipt == ticket.ReceiptDiscover {
			id = action.QuestionID
		}
	}
	shown := h.show(t, record.Ticket)
	if len(shown.Actions) != 1 || shown.Actions[0].ID != id || shown.Actions[0].Kind != c.receipt || shown.Actions[0].Source != observerSource(to) {
		t.Fatalf("%s holds receipts %+v, want one %s %s by %s", record.Ticket, shown.Actions, c.receipt, id, observerSource(to))
	}
	if shown.Status != c.status || shown.WaitingOn != "" {
		t.Errorf("%s is %s waiting on %q, want %s", record.Ticket, shown.Status, shown.WaitingOn, c.status)
	}
	tickets := 1
	if c.receipt == ticket.ReceiptDiscover {
		tickets = 2
		if shown.Title != action.Title || !slices.Equal(shown.Tags, []string{"observer"}) || !strings.Contains(shown.Acceptance, "unverifiable:") || !record.Created {
			t.Errorf("created %+v, record %+v", shown, record)
		}
	} else if len(shown.Notes) != 1 || !strings.Contains(shown.Notes[0].Text, "Evidence:") {
		t.Errorf("%s holds notes %+v, want the evidence once", record.Ticket, shown.Notes)
	}
	if record.Related != "" {
		tickets = 2
	}
	if got := h.count(t); got != tickets {
		t.Errorf("the server lists %d tickets, want %d", got, tickets)
	}
	if got := h.sources(t); !slices.Equal(got[len(got)-1:], []string{observerSource(to)}) || slices.Contains(got, "shuttle") {
		t.Errorf("the server logged writes by %v", got)
	}
	if settled := to.receipt(t, action.ID); settled.Outcome != observercontract.ReceiptApplied || settled.Reference != record.Ticket+"@"+shown.Actions[0].At {
		t.Errorf("notebook receipt = %+v, want it to name tk's receipt at %s", settled, shown.Actions[0].At)
	}
	h.localUntouched(t)
}

func hostedObserverActions(t *testing.T) {
	for _, c := range observerCases {
		t.Run(c.name, func(t *testing.T) {
			to, h, action, manifest := hostedObserver(t, c)
			_, result, err := to.run(t, manifest)
			if err != nil {
				t.Fatal(err)
			}
			record := readApplied(t, result.RunDir).Actions[0]
			c.landed(t, to, h, action, record)
			if record.Replayed {
				t.Errorf("record = %+v, want a first write", record)
			}
		})
	}
}

func hostedDoorRelease(t *testing.T) {
	answer := observedAnswer(t)
	to := newTicketObserver(t, "experiment.json", []*observercontract.Bundle{answer.Evidence})
	to.park(t, nil)
	h := hostTickets(t, to.tk)
	entry := to.entry(t, to.question.ID)
	answer.Author = &observercontract.Author{Kind: observercontract.AuthorHuman, Ref: "steve"}
	release := func() observercontract.DoorRelease {
		return ReleaseObserved(context.Background(), to.f.pipeline.Config, entry, answer, "request-1")
	}
	h.Stop()
	if got := release(); got.Status != observercontract.ReceiptFailed || !strings.Contains(got.Reason, h.URL) {
		t.Fatalf("release with the server away = %+v", got)
	}
	h.localUntouched(t)
	h.Run()

	// The answer to the release is lost; the same door call is answered by the
	// receipt it left.
	h.cut(tkclient.ToolApplyAction)
	if got := release(); got.Status != observercontract.ReceiptFailed || !strings.Contains(got.Reason, "may have landed") {
		t.Fatalf("release with its answer lost = %+v", got)
	}
	if got := release(); got.Status != observercontract.ReceiptApplied || got.Ticket != to.ticketID {
		t.Fatalf("release repeated = %+v", got)
	}
	shown := h.show(t, to.ticketID)
	if shown.Status != ticket.StatusReady || shown.WaitingOn != "" || len(shown.Notes) != 1 || len(shown.Actions) != 1 ||
		shown.Actions[0].ID != observerReleaseActionID || shown.Actions[0].Source != doorSource {
		t.Fatalf("ticket = %+v, want it released once by %s", shown, doorSource)
	}
	h.localUntouched(t)
}

// Another client writes between the observer's read and its write.
func hostedObserverStaleRead(t *testing.T) {
	c := observerCases[0]
	to, h, action, manifest := hostedObserver(t, c)
	h.onWrite(c.tool, func(*http.Request) bool {
		h.Call("ticket_edit", map[string]any{"id": to.ticketID, "title": "Raced"})
		return false
	})
	_, result, err := to.run(t, manifest)
	if err != nil {
		t.Fatal(err)
	}
	record := readApplied(t, result.RunDir).Actions[0]
	if record.Outcome != observercontract.ReceiptRefused || !strings.Contains(record.Reason, "changed since it was read") {
		t.Fatalf("record = %+v, want it refused as stale", record)
	}
	if shown := h.show(t, to.ticketID); shown.Title != "Raced" || len(shown.Notes) != 0 || len(shown.Actions) != 0 {
		t.Fatalf("ticket = %+v, want the other client's write alone", shown)
	}
	if settled := to.receipt(t, action.ID); settled.Outcome != observercontract.ReceiptRefused {
		t.Errorf("notebook receipt = %+v", settled)
	}
	h.localUntouched(t)
}

// failedRow is the row of a run that failed, for its reconciliation.
func failedRow(t *testing.T, to *ticketObserver, run *ledger.Run, err error, want string) *ledger.Run {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("run = %v, want %q", err, want)
	}
	row, err := to.f.store.Get(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	return row
}

func hostedObserverLostAnswer(t *testing.T) {
	for _, c := range observerCases {
		t.Run(c.name, func(t *testing.T) {
			to, h, action, manifest := hostedObserver(t, c)
			h.cut(c.tool)
			run, _, err := to.run(t, manifest)
			row := failedRow(t, to, run, err, "may have landed")
			lost := readApplied(t, row.RunDir.String).Actions[0]
			if lost.Stage != actionStageClaimed || lost.Outcome != observercontract.ReceiptFailed || lost.Store != h.URL {
				t.Fatalf("record = %+v, want it left claimed with no outcome settled", lost)
			}
			if held := to.receipt(t, action.ID); held.Status != observercontract.ReceiptInFlight {
				t.Fatalf("notebook receipt = %+v, want it in flight", held)
			}
			if err := to.f.pipeline.ReconcileObserverActions(context.Background(), to.f.def, row); err != nil {
				t.Fatal(err)
			}
			record := readApplied(t, row.RunDir.String).Actions[0]
			c.landed(t, to, h, action, record)
			if !record.Replayed || record.Precondition != lost.Precondition {
				t.Errorf("record = %+v, want the landed write replayed on the recorded decision", record)
			}
		})
	}
}

// A decision taken against one store is not carried to another.
func hostedObserverDestinationMoved(t *testing.T) {
	c := observerCases[4]
	to, h, _, manifest := hostedObserver(t, c)
	h.cut(c.tool)
	run, _, err := to.run(t, manifest)
	row := failedRow(t, to, run, err, "may have landed")
	created := h.count(t)
	for _, moved := range []struct{ name, server, where string }{
		{"to the local store", "", filepath.Join(h.stale, "tickets")},
		{"to another server", "server: http://127.0.0.1:1\n", "http://127.0.0.1:1"},
	} {
		h.configure(t, func(config string) string {
			_, rest, _ := strings.Cut(config, "\n")
			return moved.server + rest
		})
		h.Requests()
		err := to.f.pipeline.ReconcileObserverActions(context.Background(), to.f.def, row)
		if want := "destination changed since the decision: recorded " + tkProject + " at " + h.URL + ", configured " + tkProject + " at " + moved.where; err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: %v, want %q", moved.name, err, want)
		}
		if sent := h.Requests(); len(sent) != 0 {
			t.Errorf("%s: the server was sent %v", moved.name, sent)
		}
		h.localUntouched(t)
		if moved.server == "" {
			h.configure(t, func(config string) string { return "server: " + h.URL + "\n" + config })
		}
	}
	if got := h.count(t); got != created {
		t.Errorf("the server lists %d tickets, want %d", got, created)
	}
}

// With the server away nothing is claimed and nothing is written; the run is
// reconciled once it is back.
func hostedObserverServerAway(t *testing.T) {
	c := observerCases[4]
	to, h, action, manifest := hostedObserver(t, c)
	h.Stop()
	run, _, err := to.run(t, manifest)
	row := failedRow(t, to, run, err, h.URL)
	if record := readApplied(t, row.RunDir.String).Actions[0]; record.Stage != actionStagePending {
		t.Fatalf("record = %+v, want it pending", record)
	}
	if _, claimed := to.receiptOf(t, action.ID); claimed {
		t.Fatal("the action was claimed with no ticket read")
	}
	h.localUntouched(t)
	h.Run()
	if err := to.f.pipeline.ReconcileObserverActions(context.Background(), to.f.def, row); err != nil {
		t.Fatal(err)
	}
	c.landed(t, to, h, action, readApplied(t, row.RunDir.String).Actions[0])
}

func hostedObserverIncompleteRead(t *testing.T) {
	c := observerCases[4]
	to, h, _, manifest := hostedObserver(t, c)
	garble(t, h)
	run, _, err := to.run(t, manifest)
	row := failedRow(t, to, run, err, "the read is incomplete")
	if record := readApplied(t, row.RunDir.String).Actions[0]; record.Stage != actionStagePending {
		t.Fatalf("record = %+v, want it pending", record)
	}
	h.localUntouched(t)
}

// garble puts a ticket no read can parse in the server's store.
func garble(t *testing.T, h *hostedTK) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(h.central, "tickets", tkProject, "garbled-0002.md"), []byte("---\nid: [unterminated\n---\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

const (
	groomReportID   = "8b3f3f0e-5d0c-4a83-9d0e-1f9f6f0f7a11"
	groomSlug       = "faint-tab-3c1f"
	groomOutputJSON = `{"title": "Selected tab is too faint", "why": "The selected tab reads as unselected.",
"criteria": [{"text": "The selected tab stands out.", "test": "Switch tabs in dark mode."}], "assumptions": ["Dark mode alone."]}`
)

// hostedGroomer is a report filed on the server and the agent that grooms it.
type hostedGroomer struct {
	*hostedTK
	f     *liveFixture
	id    string
	claim GroomClaim
}

func newHostedGroomer(t *testing.T) *hostedGroomer {
	t.Helper()
	f := newLiveFixture(t, "success")
	tk := newTKFixture(t, f, tkProject)
	id := tk.write(t, tkProject, &ticket.Ticket{ID: groomSlug, Status: ticket.StatusBacklog, Type: ticket.TypeBug, Priority: 2,
		Title: "tab is hard to see", Body: "the tab is hard to see\n",
		Extra: map[string]string{ReportField: groomReportID, ReportStateField: ReportStateGrooming}})
	body := fmt.Sprintf(`{"words": "the tab is hard to see", "picture": {"type": "image/png", "data": %q}, "fields": {"project": %q}}`,
		base64.StdEncoding.EncodeToString([]byte("picture")), tkProject)
	if _, _, err := f.store.PutSnagReport(groomReportID, []byte(body)); err != nil {
		t.Fatal(err)
	}
	if err := f.store.RecordSnagReportTicket(groomReportID, id); err != nil {
		t.Fatal(err)
	}
	f.def.Name, f.def.Manifest.Name = "groomer", "groomer"
	f.def.Manifest.Triggers = []agentdef.Trigger{{Kind: agentdef.TriggerKindReport}}
	f.def.Manifest.Inputs = nil
	f.def.Manifest.Outputs = agentdef.Outputs{Groom: &agentdef.GroomOutput{}}
	script := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "--version" ]; then exit 0; fi
cat >/dev/null
if [ -d out ]; then printf '%%s\n' '%s' > out/groom.json; fi
printf '%%s\n' '{"type":"result","subtype":"success","is_error":false,"session_id":"groom-session","num_turns":2,"total_cost_usd":0.02}'
`, groomOutputJSON)
	if err := os.WriteFile(f.pipeline.Config.Paths.ClaudeBin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return &hostedGroomer{hostedTK: hostTickets(t, tk), f: f, id: id, claim: (&schedule.Scheduler{Ledger: f.store, Loc: time.UTC}).Claim}
}

func (g *hostedGroomer) groom() (string, error) {
	return g.f.pipeline.GroomReport(context.Background(), g.f.def, groomReportID, ledger.TriggerReport, g.claim)
}

func (g *hostedGroomer) stored(t *testing.T) *ledger.SnagReport {
	t.Helper()
	stored, err := g.f.store.SnagReport(groomReportID)
	if err != nil {
		t.Fatal(err)
	}
	return stored
}

// groomed holds the ticket to the groom as another client reads it, written
// once by the run.
func (g *hostedGroomer) groomed(t *testing.T, runID string) shownTicket {
	t.Helper()
	shown := g.show(t, g.id)
	if shown.Title != "Selected tab is too faint" || shown.Description != "The selected tab reads as unselected." ||
		shown.Design != "- Dark mode alone." || shown.Acceptance != "- The selected tab stands out.\n  test: Switch tabs in dark mode." ||
		shown.Status != ticket.StatusBacklog || shown.State != ReportStateGroomed || shown.GroomedAt == "" {
		t.Fatalf("ticket = %+v, want it groomed in backlog", shown)
	}
	if got, want := g.sources(t), []string{"shuttle/groomer:" + runID}; !slices.Equal(got, want) {
		t.Errorf("the server logged writes by %v, want %v", got, want)
	}
	g.localUntouched(t)
	return shown
}

func hostedGroom(t *testing.T) {
	g := newHostedGroomer(t)
	runID, err := g.groom()
	if err != nil {
		t.Fatal(err)
	}
	shown := g.groomed(t, runID)
	if stored := g.stored(t); stored.GroomedAt != shown.GroomedAt || stored.GroomAttempts != 1 {
		t.Errorf("stored = attempts %d groomed_at %q, want one at %q", stored.GroomAttempts, stored.GroomedAt, shown.GroomedAt)
	}
}

// Another client's edit between the groom's read and its write is kept and the
// groom still lands; one that takes the ticket out of grooming refuses it.
func hostedGroomRaced(t *testing.T) {
	t.Run("another field", func(t *testing.T) {
		g := newHostedGroomer(t)
		g.onWrite(tkclient.ToolEdit, func(*http.Request) bool {
			g.Call("ticket_edit", map[string]any{"id": g.id, "priority": 0})
			return false
		})
		runID, err := g.groom()
		if err != nil {
			t.Fatal(err)
		}
		if shown := g.groomed(t, runID); shown.Priority != 0 {
			t.Errorf("priority = %d, want the other client's", shown.Priority)
		}
	})
	t.Run("out of grooming", func(t *testing.T) {
		g := newHostedGroomer(t)
		g.onWrite(tkclient.ToolEdit, func(*http.Request) bool {
			g.Call("ticket_edit", map[string]any{"id": g.id, "set": map[string]any{ReportStateField: "promoted"}})
			return false
		})
		if _, err := g.groom(); err == nil || !strings.Contains(err.Error(), "its report-state is not grooming") {
			t.Fatalf("groom = %v, want it refused", err)
		}
		if shown := g.show(t, g.id); shown.Title != "tab is hard to see" || shown.State != "promoted" {
			t.Fatalf("ticket = %+v, want the other client's write alone", shown)
		}
		g.localUntouched(t)
	})
}

// The groom landed and its answer was lost: the next pass records it from the
// ticket without a run.
func hostedGroomLostAnswer(t *testing.T) {
	g := newHostedGroomer(t)
	g.cut(tkclient.ToolEdit)
	runID, err := g.groom()
	if err == nil || !strings.Contains(err.Error(), "may have landed") {
		t.Fatalf("groom = %v, want its answer lost", err)
	}
	if again, err := g.groom(); again != "" || err != nil {
		t.Fatalf("next groom = %q, %v, want it recorded without a run", again, err)
	}
	shown := g.groomed(t, runID)
	if stored := g.stored(t); stored.GroomedAt != shown.GroomedAt || stored.GroomAttempts != 1 {
		t.Errorf("stored = attempts %d groomed_at %q, want one at %q", stored.GroomAttempts, stored.GroomedAt, shown.GroomedAt)
	}
}

// A server that is away, or that cannot read its whole store, spends none of
// the report's attempts and claims no run.
func hostedGroomServerAway(t *testing.T) {
	g := newHostedGroomer(t)
	refused := func(want string) {
		t.Helper()
		if runID, err := g.groom(); runID != "" || err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("groom = %q, %v, want %q", runID, err, want)
		}
		runs, err := g.f.store.Runs(g.f.def.Name, 10)
		if stored := g.stored(t); err != nil || stored.GroomAttempts != 0 || stored.GroomedAt != "" || len(runs) != 0 {
			t.Fatalf("stored = attempts %d groomed_at %q, %d runs (%v), want it untouched", stored.GroomAttempts, stored.GroomedAt, len(runs), err)
		}
		g.localUntouched(t)
	}
	g.Stop()
	refused(g.URL)
	g.Run()
	garble(t, g.hostedTK)
	refused("the read is incomplete")
}
