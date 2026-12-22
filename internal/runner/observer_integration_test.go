package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"shuttle/internal/agentdef"
	"shuttle/internal/config"
	"shuttle/internal/deliver"
	"shuttle/internal/failure"
	"shuttle/internal/ledger"
	observercontract "shuttle/internal/observer"
	"shuttle/internal/output"
	"shuttle/internal/provider"
)

// notebookFaults are what a held notebook meets only when the process driving
// it dies, or another writer moves it, at a chosen moment. CrashOnce makes the
// next record commit and then fail, the uncertain outcome the runner replays;
// CrashClaim and FailSettle fail that many claims and settles (a claim commits
// before it fails, a settle does not); StaleClaim refuses that many claims as
// stale without committing, the notebook moving under the runner each time it
// re-reads the revision; RetireBeforeClaim and RetireAfterClaim retire the
// named entry just ahead of or just behind the next claim; TouchOnClaim
// appends to the named file while the claim is admitted, a worker editing the
// ticket between the runner's read and its write.
type notebookFaults struct {
	CrashOnce         bool
	CrashClaim        int
	StaleClaim        int
	FailSettle        int
	RetireBeforeClaim string
	RetireAfterClaim  string
	TouchOnClaim      string
}

var errNotebookCrashed = errors.New("notebook writer died before answering")

// faultyNotebook is a held notebook failing as its faults say. Every write
// still lands in, or is refused by, the held notebook itself.
type faultyNotebook struct {
	observercontract.Held
	faults *notebookFaults
}

func (n faultyNotebook) Record(ctx context.Context, req observercontract.Request, a *observercontract.Assessment) (*observercontract.Entry, error) {
	entry, err := n.Held.Record(ctx, req, a)
	if err == nil && n.faults.CrashOnce {
		n.faults.CrashOnce = false
		return nil, errNotebookCrashed
	}
	return entry, err
}

func (n faultyNotebook) Claim(ctx context.Context, req observercontract.Request, act *observercontract.Action) (*observercontract.Receipt, error) {
	if id := n.faults.RetireBeforeClaim; id != "" {
		n.faults.RetireBeforeClaim = ""
		if err := retireHeldEntry(ctx, n.Held, id, "retired ahead of the claim"); err != nil {
			return nil, err
		}
	}
	if n.faults.StaleClaim > 0 {
		n.faults.StaleClaim--
		return nil, observercontract.ErrStaleRevision
	}
	receipt, err := n.Held.Claim(ctx, req, act)
	if err != nil {
		return nil, err
	}
	if path := n.faults.TouchOnClaim; path != "" {
		n.faults.TouchOnClaim = ""
		f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, err
		}
		_, _ = f.WriteString("\n**" + time.Now().UTC().Format(time.RFC3339) + "**\n\nEdited by a worker while the observer decided.\n")
		_ = f.Close()
	}
	if id := n.faults.RetireAfterClaim; id != "" {
		n.faults.RetireAfterClaim = ""
		if err := retireHeldEntry(ctx, n.Held, id, "retired behind the claim"); err != nil {
			return nil, err
		}
	}
	if n.faults.CrashClaim > 0 {
		n.faults.CrashClaim--
		return nil, errNotebookCrashed
	}
	return receipt, nil
}

func (n faultyNotebook) Settle(ctx context.Context, req observercontract.Request, rec *observercontract.Receipt) (*observercontract.Receipt, error) {
	if n.faults.FailSettle > 0 {
		n.faults.FailSettle--
		return nil, errNotebookCrashed
	}
	return n.Held.Settle(ctx, req, rec)
}

// retireHeldEntry retires an entry at the notebook's current revision, a
// person's decision landing beside the run.
func retireHeldEntry(ctx context.Context, held observercontract.Held, entryID, reason string) error {
	revision, err := held.Revision(ctx)
	if err != nil {
		return err
	}
	_, err = held.Retire(ctx, observercontract.Request{
		Identity: held.Identity, Revision: revision, RequestID: "retire-by-hand",
	}, entryID, reason)
	return err
}

// observerFixture is one registered observer on a live fixture: its
// definition, the stand-in collector and the evidence it returns, and the
// notebook Shuttle holds for it with the faults a run meets there.
type observerFixture struct {
	name       string
	identity   observercontract.Identity
	evidence   string
	definition string
	held       observercontract.Held
	faults     *notebookFaults
}

func harnessAssessment(t *testing.T, file string) *observercontract.Assessment {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "observer", "testdata", "harness", file))
	if err != nil {
		t.Fatal(err)
	}
	assessment, err := observercontract.ValidateAssessment(data)
	if err != nil {
		t.Fatal(err)
	}
	return assessment
}

func helperCommand(root, mode string, args ...string) config.Command {
	return config.Command{
		Argv:       append([]string{os.Args[0], "-test.run=TestObserverRunnerHelper", "--", mode}, args...),
		WorkingDir: root,
	}
}

// registerObserver writes the definition and evidence for one observer under
// the fixture root and registers it in config.json's map, its notebook held by
// Shuttle. The collector returns every bundle in evidence as an observed
// collection. A run opens the notebook with the fixture's faults once any is
// armed, and as Shuttle holds it otherwise, so a run that arms none pushes it
// as a run does.
func registerObserver(t *testing.T, f *liveFixture, name string, identity observercontract.Identity, questions []string, evidence []*observercontract.Bundle) *observerFixture {
	t.Helper()
	dir, err := heldNotebookDir(f.root, identity)
	if err != nil {
		t.Fatal(err)
	}
	o := &observerFixture{
		name: name, identity: identity,
		evidence:   filepath.Join(f.root, name+"-evidence.json"),
		definition: filepath.Join(f.root, name+"-definition.json"),
		held:       observercontract.Held{Dir: dir, Identity: identity},
		faults:     &notebookFaults{},
	}
	writeJSONFixture(t, o.evidence, evidence)
	writeJSONFixture(t, o.definition, observerDefinition{
		ContractVersion: observerRunVersion, Revision: "fixture-r1",
		Identity: identity, Questions: questions,
		Instructions: "Assess the retained evidence and keep uncertainty explicit.",
	})
	if f.pipeline.Config.Observers == nil {
		f.pipeline.Config.Observers = map[string]config.Observer{}
	}
	f.pipeline.Config.Observers[name] = config.Observer{
		Definition: o.definition, Collector: helperCommand(f.root, "collector", o.evidence),
		HeldNotebook: true, DataPolicy: "cloud",
		DenyRead: []string{filepath.Join(f.root, name+"-domain-store")}, MaxModelInputBytes: 64 << 10, TimeoutSeconds: 10,
	}
	wrapped := f.pipeline.wrapNotebook
	f.pipeline.wrapNotebook = func(notebook observerNotebook) observerNotebook {
		if held, ok := notebook.(observercontract.Held); ok && held.Identity == identity {
			if *o.faults == (notebookFaults{}) {
				return held
			}
			return faultyNotebook{Held: held, faults: o.faults}
		}
		if wrapped != nil {
			return wrapped(notebook)
		}
		return notebook
	}
	return o
}

// seedQuestion registers a standing question in the observer's notebook, the
// way a person would have registered it. An experiment, when given, is
// attached as a worker would have activated it.
func seedQuestion(t *testing.T, o *observerFixture, question *observercontract.Question, experiment *observercontract.Experiment) {
	t.Helper()
	ctx := context.Background()
	if _, err := o.held.Register(ctx, heldRequest(t, o.held, question.Identity, "seed-"+question.ID), question); err != nil {
		t.Fatal(err)
	}
	if experiment != nil {
		if _, err := o.held.Activate(ctx, heldRequest(t, o.held, question.Identity, "seed-experiment-"+question.ID), experiment); err != nil {
			t.Fatal(err)
		}
	}
}

// heldRecords is how many observations the notebook holds across its entries.
func heldRecords(t *testing.T, held observercontract.Held) int {
	t.Helper()
	entries, err := held.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	records := 0
	for _, entry := range entries {
		records += len(entry.Observations)
	}
	return records
}

func heldRevision(t *testing.T, held observercontract.Held) int64 {
	t.Helper()
	revision, err := held.Revision(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return revision
}

func heldEntry(t *testing.T, held observercontract.Held, id string) *observercontract.Entry {
	t.Helper()
	entry, err := held.Entry(context.Background(), id)
	if err != nil {
		t.Fatalf("entry %s: %v", id, err)
	}
	return entry
}

// heldRequests is how many request ids the notebook has applied.
func heldRequests(t *testing.T, held observercontract.Held) int {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(held.Dir, "requests", "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	return len(files)
}

// installObserverModel replaces the fixture's stand-in claude with one that
// answers the auth probe, then writes the given observer.json manifest and
// optional report. It refuses to run if the full evidence is visible from its
// working directory while it executes.
func installObserverModel(t *testing.T, f *liveFixture, manifest any, report string) {
	t.Helper()
	data, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	writeReport := ""
	if report != "" {
		writeReport = fmt.Sprintf("printf '%%s\n' %q > out/report.md\n", report)
	}
	script := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "--version" ]; then exit 0; fi
cat >/dev/null
printf 'call\n' >> %q
calls=$(wc -l < %q)
if [ "$calls" -eq 1 ]; then
  printf '%%s\n' '{"type":"result","subtype":"success","is_error":false,"total_cost_usd":0.001}'
  exit 0
fi
if [ -e observer ]; then
  echo 'full observer evidence was visible during model execution' >&2
  exit 42
fi
mkdir -p out
printf '%%s\n' %q > out/observer.json
%sprintf '%%s\n' '{"type":"system","subtype":"init","session_id":"observer-session"}'
printf '%%s\n' '{"type":"result","subtype":"success","is_error":false,"session_id":"observer-session","num_turns":2,"total_cost_usd":0.02,"usage":{"input_tokens":17,"output_tokens":9}}'
`, f.calls, f.calls, string(data), writeReport)
	if err := os.WriteFile(f.pipeline.Config.Paths.ClaudeBin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
}

func readObserverResult(t *testing.T, runDir string) observerResultRecord {
	t.Helper()
	var result observerResultRecord
	readJSONFixture(t, filepath.Join(runDir, "observer-result.json"), &result)
	return result
}

func TestObserverPipelineRetainsAndAppliesDomainEvidence(t *testing.T) {
	f := newLiveFixture(t, "success")
	assessment := harnessAssessment(t, "assessment-unprompted.json")
	fixture := registerObserver(t, f, "fixture", assessment.Identity, []string{}, []*observercontract.Bundle{assessment.Evidence})
	f.pipeline.Config.Observers["local-other"] = config.Observer{
		DataPolicy: "local-only",
		DenyRead:   []string{filepath.Join(f.root, "other-domain-store")},
	}
	f.pipeline.Config.Email = config.Email{}
	f.def.Manifest.Observer = &agentdef.Observer{Config: "fixture"}
	f.def.Manifest.Inputs = nil
	f.def.Manifest.Outputs = agentdef.Outputs{
		File: &agentdef.FileOutput{Dir: "observer-fixture", Max: 1},
	}

	action := &observercontract.Action{
		Envelope: observercontract.Envelope{ContractVersion: observercontract.ContractVersion},
		Identity: assessment.Identity, ID: assessment.Identity.Qualify("proposed-action"),
		QuestionID: assessment.EntryID(), Kind: observercontract.ActionTicketOpen,
		Title:    "Investigate subject line drift",
		Body:     "Investigate the retained unexpected finding.",
		Evidence: []observercontract.Source{assessment.Evidence.Sources[0]},
	}
	report := "# Observer report\n\n" + strings.Repeat("The retained evidence supports a bounded, reviewable observation. ", 5)
	installObserverModel(t, f, map[string]any{
		"silent": false, "assessments": []any{assessment}, "actions": []any{action},
	}, report)

	run := f.claim(t, ledger.TriggerManual)
	result, err := f.pipeline.Run(context.Background(), f.def, run, Options{})
	if err != nil {
		t.Fatal(err)
	}
	row, err := f.store.Get(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if row.Status != ledger.StatusCompleted || row.Silent || row.DeliveryStatus.String != ledger.DeliverySkipped {
		t.Fatalf("row = %+v", row)
	}
	for _, name := range []string{
		"run.json", "prompt.md", "observer-result.json", "applied.json",
		filepath.Join("observer", "definition.json"),
		filepath.Join("observer", "notebook.json"),
		filepath.Join("observer", "evidence.json"),
		filepath.Join("observer", "validated.json"),
		filepath.Join("inputs", "observer.json"),
	} {
		if _, err := os.Stat(filepath.Join(result.RunDir, name)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	var record runRecord
	readJSONFixture(t, filepath.Join(result.RunDir, "run.json"), &record)
	if record.Observer == nil || record.Observer.Config != "fixture" || record.Observer.NotebookRevision != 0 ||
		record.Observer.DefinitionRevision != "fixture-r1" || record.Observer.DefinitionSHA256 == "" ||
		record.Observer.EvidenceStatus != "observed" {
		t.Fatalf("run.json observer = %+v", record.Observer)
	}
	var rawEvidence struct {
		Evidence []json.RawMessage `json:"evidence"`
	}
	readJSONFixture(t, filepath.Join(result.RunDir, "observer", "evidence.json"), &rawEvidence)
	if len(rawEvidence.Evidence) != 1 {
		t.Fatalf("retained evidence = %+v, want the collector's bundle verbatim", rawEvidence)
	}
	var validated persistedObserverOutput
	readJSONFixture(t, filepath.Join(result.RunDir, "observer", "validated.json"), &validated)
	if len(validated.Assessments) != 1 || len(validated.Actions) != 1 || validated.Silent {
		t.Fatalf("validated.json = %+v", validated)
	}
	if _, err := os.Stat(filepath.Join(result.RunDir, "out", observerOutputFile)); err != nil {
		t.Fatalf("raw model output not retained: %v", err)
	}
	outcome := readObserverResult(t, result.RunDir)
	if outcome.Collection != "observed" || outcome.AssessmentStatus != "validated" || outcome.AssessmentCount != 1 ||
		outcome.ActionCount != 1 || outcome.NotebookStatus != "applied" || outcome.NotebookRevision != 1 {
		t.Fatalf("observer-result.json = %+v", outcome)
	}
	if records, revision := heldRecords(t, fixture.held), heldRevision(t, fixture.held); records != 1 || revision != 1 {
		t.Fatalf("notebook holds %d observations at revision %d, want 1 at 1", records, revision)
	}
	var applied observerApplied
	readJSONFixture(t, filepath.Join(result.RunDir, "applied.json"), &applied)
	if len(applied.Observations) != 1 || len(applied.Actions) != 1 {
		t.Fatalf("applied = %+v", applied)
	}
	// No ticket scope is registered, so the proposal is retained and refused
	// with the reason rather than applied anywhere.
	if a := applied.Actions[0]; a.ActionID != action.ID || a.Stage != actionStageRefused ||
		a.Outcome != observercontract.ReceiptRefused || a.Reason != reasonTicketsNotConfigured {
		t.Fatalf("action record = %+v, want it refused for want of a ticket scope", a)
	}
	if outcome.ActionsRefused != 1 || outcome.ActionsApplied != 0 || outcome.ActionsFailed != 0 {
		t.Fatalf("observer-result.json action counts = %+v", outcome)
	}
	if applied.Observations[0].RequestID != run.ID+"-assessment-001" || applied.Observations[0].RevisionBefore != 0 ||
		applied.Observations[0].EntryID != assessment.EntryID() {
		t.Fatalf("observation receipt = %+v, want a request id derived from the run id", applied.Observations[0])
	}
	if _, err := os.Stat(filepath.Join(f.root, reportsDir, "observer-fixture", runWindowLabel(t, result.RunDir)+".md")); err != nil {
		t.Fatal(err)
	}
	settings, err := os.ReadFile(filepath.Join(result.RunDir, "settings.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(settings), filepath.Join(result.RunDir, "inputs")+"/**") ||
		strings.Contains(string(settings), `"Read(`+result.RunDir+`/**)"`) {
		t.Fatalf("observer read permissions expose more than bounded inputs: %s", settings)
	}
	profile, err := os.ReadFile(filepath.Join(result.RunDir, "srt.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(profile), observerStagingDir(result.RunDir)) ||
		!strings.Contains(string(profile), filepath.Join(f.root, "other-domain-store")) {
		t.Fatalf("sandbox profile does not deny staged full evidence: %s", profile)
	}
}

// observerAgent points the fixture's agent at one registration as a file-only
// observer with no mail configured.
func observerAgent(f *liveFixture, name string) {
	f.pipeline.Config.Email = config.Email{}
	f.def.Manifest.Observer = &agentdef.Observer{Config: name}
	f.def.Manifest.Inputs = nil
	f.def.Manifest.Outputs = agentdef.Outputs{File: &agentdef.FileOutput{Dir: name, Max: 1}}
}

// An hourly observer on a rolling window collects the 24 hours ending at each
// slot, and each slot's report is its own file rather than the next one's
// overwrite.
func TestObserverRollingWindowCollectsAndArchivesPerSlot(t *testing.T) {
	f := newLiveFixture(t, "success")
	assessment := harnessAssessment(t, "assessment-unprompted.json")
	fixture := registerObserver(t, f, "fixture", assessment.Identity, []string{}, []*observercontract.Bundle{assessment.Evidence})
	requestPath := filepath.Join(f.root, "collector-request.json")
	registration := f.pipeline.Config.Observers["fixture"]
	registration.Collector = helperCommand(f.root, "collector-request", fixture.evidence, requestPath)
	f.pipeline.Config.Observers["fixture"] = registration
	observerAgent(f, "fixture")
	f.def.Manifest.Triggers = []agentdef.Trigger{{Kind: "cron", Expression: "0 * * * *", Timezone: "UTC"}}
	f.def.Manifest.Window = provider.WindowRolling24h
	report := "# Hourly report\n\n" + strings.Repeat("Each hour reads the day that ends at its own slot. ", 5)

	first := f.slot.Truncate(time.Hour)
	var reports []string
	for _, slot := range []time.Time{first, first.Add(time.Hour)} {
		f.slot = slot
		installObserverModel(t, f, map[string]any{"silent": false, "assessments": []any{}, "actions": []any{}}, report)
		run := f.claim(t, ledger.TriggerManual)
		result, err := f.pipeline.Run(context.Background(), f.def, run, Options{})
		if err != nil {
			t.Fatalf("slot %s: %v", slot, err)
		}
		var request collectorRequest
		readJSONFixture(t, requestPath, &request)
		if want := slot.Add(-24 * time.Hour).Format(time.RFC3339); request.Window.Start != want {
			t.Errorf("slot %s: collector window start = %s, want %s", slot, request.Window.Start, want)
		}
		if want := slot.Format(time.RFC3339); request.Window.End != want {
			t.Errorf("slot %s: collector window end = %s, want %s", slot, request.Window.End, want)
		}
		var record runRecord
		readJSONFixture(t, filepath.Join(result.RunDir, "run.json"), &record)
		if record.Window != provider.WindowRolling24h {
			t.Errorf("slot %s: run.json window = %q, want %q", slot, record.Window, provider.WindowRolling24h)
		}
		reports = append(reports, filepath.Join(f.root, reportsDir, "fixture", slot.Format("2006-01-02T1504-0700")+".md"))
	}
	if reports[0] == reports[1] {
		t.Fatalf("both slots archive to %s", reports[0])
	}
	for _, path := range reports {
		if _, err := os.Stat(path); err != nil {
			t.Error(err)
		}
	}
	archived, err := filepath.Glob(filepath.Join(f.root, reportsDir, "fixture", "*.md"))
	if err != nil || len(archived) != 2 {
		t.Fatalf("archived reports = %v, %v, want one per slot", archived, err)
	}
}

// An observer that names no window kind still collects over the previous
// calendar day in its zone.
func TestObserverWithoutWindowCollectsThePreviousDay(t *testing.T) {
	f := newLiveFixture(t, "success")
	assessment := harnessAssessment(t, "assessment-unprompted.json")
	fixture := registerObserver(t, f, "fixture", assessment.Identity, []string{}, []*observercontract.Bundle{assessment.Evidence})
	requestPath := filepath.Join(f.root, "collector-request.json")
	registration := f.pipeline.Config.Observers["fixture"]
	registration.Collector = helperCommand(f.root, "collector-request", fixture.evidence, requestPath)
	f.pipeline.Config.Observers["fixture"] = registration
	observerAgent(f, "fixture")
	installObserverModel(t, f, map[string]any{"silent": true, "assessments": []any{}, "actions": []any{}}, "")
	run := f.claim(t, ledger.TriggerManual)
	if _, err := f.pipeline.Run(context.Background(), f.def, run, Options{}); err != nil {
		t.Fatal(err)
	}
	var request collectorRequest
	readJSONFixture(t, requestPath, &request)
	y, m, d := f.slot.Date()
	if want := time.Date(y, m, d-1, 0, 0, 0, 0, time.UTC).Format(time.RFC3339); request.Window.Start != want {
		t.Errorf("collector window start = %s, want %s", request.Window.Start, want)
	}
	if want := time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Format(time.RFC3339); request.Window.End != want {
		t.Errorf("collector window end = %s, want %s", request.Window.End, want)
	}
}

func TestObserverRunRecordsEachOutcomeDistinctly(t *testing.T) {
	assessment := harnessAssessment(t, "assessment-unprompted.json")
	silent := map[string]any{"silent": true, "assessments": []any{}, "actions": []any{}}
	for _, test := range []struct {
		name       string
		collector  string
		notebook   string
		model      map[string]any
		status     string
		class      string
		collection string
		assessed   string
		notebooked string
		detail     string
	}{
		{
			name: "empty but valid", collector: "collector-empty", model: silent,
			status: ledger.StatusCompleted, collection: "empty", assessed: "none", notebooked: "applied",
		},
		{
			name: "unavailable source", collector: "collector-unavailable", model: silent,
			status: ledger.StatusCompleted, collection: "unavailable", assessed: "none", notebooked: "applied",
		},
		{
			name: "invalid payload", collector: "collector-invalid", model: silent,
			status: ledger.StatusFailed, class: failure.Provider, collection: "invalid-payload",
			assessed: "not-run", notebooked: "not-run", detail: "collector payload",
		},
		{
			name: "failed collection", collector: "collector-fail", model: silent,
			status: ledger.StatusFailed, class: failure.Provider, collection: "collection-failed",
			assessed: "not-run", notebooked: "not-run", detail: "domain store is locked",
		},
		{
			name: "failed notebook snapshot", collector: "collector", notebook: "unreadable", model: silent,
			status: ledger.StatusFailed, class: failure.Provider, collection: "notebook-failed",
			assessed: "not-run", notebooked: "not-run", detail: "notebook snapshot",
		},
		{
			name: "deliberate silence", collector: "collector", model: silent,
			status: ledger.StatusCompleted, collection: "observed", assessed: "none", notebooked: "applied",
		},
		{
			name: "invalid model output", collector: "collector",
			model:  map[string]any{"silent": true, "assessments": []any{map[string]any{"contract_version": "observer/v1"}}, "actions": []any{}},
			status: ledger.StatusFailed, class: failure.Output, collection: "observed",
			assessed: "invalid", notebooked: "not-run", detail: "assessments[0]",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newLiveFixture(t, "success")
			fixture := registerObserver(t, f, "fixture", assessment.Identity, []string{}, []*observercontract.Bundle{assessment.Evidence})
			registration := f.pipeline.Config.Observers["fixture"]
			registration.Collector = helperCommand(f.root, test.collector, fixture.evidence)
			f.pipeline.Config.Observers["fixture"] = registration
			if test.notebook == "unreadable" {
				// A file where the notebook's directory belongs: no read of
				// the notebook can succeed.
				if err := os.MkdirAll(filepath.Dir(fixture.held.Dir), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(fixture.held.Dir, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			observerAgent(f, "fixture")
			installObserverModel(t, f, test.model, "")

			run := f.claim(t, ledger.TriggerManual)
			_, err := f.pipeline.Run(context.Background(), f.def, run, Options{})
			row, getErr := f.store.Get(run.ID)
			if getErr != nil {
				t.Fatal(getErr)
			}
			if row.Status != test.status || (err == nil) != (test.status == ledger.StatusCompleted) {
				t.Fatalf("row status = %s, err = %v; want %s", row.Status, err, test.status)
			}
			if test.class != "" && row.FailureClass.String != test.class {
				t.Fatalf("failure class = %q, want %q", row.FailureClass.String, test.class)
			}
			outcome := readObserverResult(t, row.RunDir.String)
			if outcome.Collection != test.collection || outcome.AssessmentStatus != test.assessed || outcome.NotebookStatus != test.notebooked {
				t.Fatalf("observer-result.json = %+v, want collection %s, assessments %s, notebook %s",
					outcome, test.collection, test.assessed, test.notebooked)
			}
			if test.detail != "" && !strings.Contains(outcome.Detail, test.detail) {
				t.Fatalf("detail = %q, want it to name %q", outcome.Detail, test.detail)
			}
			if test.status == ledger.StatusCompleted && (outcome.Silent == nil || !*outcome.Silent || !row.Silent) {
				t.Fatalf("silence not recorded: result %+v, row silent %t", outcome, row.Silent)
			}
			// No run turned what it did not read into an observation.
			if test.notebook == "" {
				if records := heldRecords(t, fixture.held); records != 0 {
					t.Fatalf("notebook holds %d observations, want none recorded", records)
				}
			}
			// The definition and whatever the collector returned stay with
			// the run whether or not the model ever ran.
			if _, err := os.Stat(filepath.Join(row.RunDir.String, "observer", "definition.json")); err != nil {
				t.Fatal(err)
			}
			if test.collection != "notebook-failed" && test.collection != "collection-failed" {
				if _, err := os.Stat(filepath.Join(row.RunDir.String, "observer", "evidence.json")); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestObserverRunCarriesStandingQuestionsAndUnpromptedFindings(t *testing.T) {
	f := newLiveFixture(t, "success")
	questionData, err := os.ReadFile(filepath.Join("..", "observer", "testdata", "harness", "question.json"))
	if err != nil {
		t.Fatal(err)
	}
	question, err := observercontract.ValidateQuestion(questionData)
	if err != nil {
		t.Fatal(err)
	}
	// The standing question's fixture assessment declares an absence, which
	// needs an experiment nobody registered; the same evidence read as an
	// observed effect answers the question on its own terms.
	answer := harnessAssessment(t, "assessment.json")
	answer.Outcome = observercontract.OutcomeEffectObserved
	answer.Interpretation = "Every one of the three nights repeated a headline, which is the effect the question asks about."
	unprompted := harnessAssessment(t, "assessment-unprompted.json")
	fixture := registerObserver(t, f, "fixture", question.Identity, []string{question.ID},
		[]*observercontract.Bundle{answer.Evidence, unprompted.Evidence})
	seedQuestion(t, fixture, question, nil)
	observerAgent(f, "fixture")
	installObserverModel(t, f, map[string]any{
		"silent": true, "assessments": []any{answer, unprompted}, "actions": []any{},
	}, "")

	run := f.claim(t, ledger.TriggerManual)
	result, err := f.pipeline.Run(context.Background(), f.def, run, Options{})
	if err != nil {
		t.Fatal(err)
	}
	var presentation observerPresentation
	readJSONFixture(t, filepath.Join(result.RunDir, "inputs", "observer.json"), &presentation)
	if presentation.NotebookRevision != 1 || len(presentation.Entries) != 1 || presentation.Entries[0].ID != question.ID ||
		presentation.Entries[0].Question == nil || len(presentation.Evidence) != 2 ||
		presentation.Exploration != "A bounded exploratory note." {
		t.Fatalf("model input = %+v, want the standing question, both bundles and the exploratory prose together", presentation)
	}
	var snapshot observerSnapshot
	readJSONFixture(t, filepath.Join(result.RunDir, "observer", "notebook.json"), &snapshot)
	if snapshot.Revision != 1 || len(snapshot.Entries) != 1 || snapshot.Entries[0].ID != question.ID {
		t.Fatalf("retained notebook snapshot = %+v", snapshot)
	}

	if records, revision := heldRecords(t, fixture.held), heldRevision(t, fixture.held); records != 2 || revision != 3 {
		t.Fatalf("notebook holds %d observations at revision %d, want both appended at 3", records, revision)
	}
	answered := heldEntry(t, fixture.held, question.ID)
	if answered.State != observercontract.StateAnswered || len(answered.Observations) != 1 {
		t.Fatalf("question entry = %+v, want it answered by one observation", answered)
	}
	opened := heldEntry(t, fixture.held, unprompted.EntryID())
	if opened.Finding == nil || opened.Question != nil || opened.State != observercontract.StateObserving || len(opened.Observations) != 1 {
		t.Fatalf("finding entry = %+v, want an entry opened by the finding itself", opened)
	}
	var applied observerApplied
	readJSONFixture(t, filepath.Join(result.RunDir, "applied.json"), &applied)
	if len(applied.Observations) != 2 || applied.NotebookRevision != 3 ||
		applied.Observations[0].RequestID != run.ID+"-assessment-001" || applied.Observations[0].RevisionBefore != 1 ||
		applied.Observations[1].RequestID != run.ID+"-assessment-002" || applied.Observations[1].RevisionBefore != 2 {
		t.Fatalf("applied = %+v, want two receipts under run-derived request ids and consecutive revisions", applied)
	}
}

func TestObserverRunReplaysAnUncertainRecordWithoutDuplicating(t *testing.T) {
	f := newLiveFixture(t, "success")
	assessment := harnessAssessment(t, "assessment-unprompted.json")
	fixture := registerObserver(t, f, "fixture", assessment.Identity, []string{}, []*observercontract.Bundle{assessment.Evidence})
	fixture.faults.CrashOnce = true
	observerAgent(f, "fixture")
	installObserverModel(t, f, map[string]any{
		"silent": true, "assessments": []any{assessment}, "actions": []any{},
	}, "")

	run := f.claim(t, ledger.TriggerManual)
	result, err := f.pipeline.Run(context.Background(), f.def, run, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if records, revision := heldRecords(t, fixture.held), heldRevision(t, fixture.held); records != 1 || revision != 1 || fixture.faults.CrashOnce {
		t.Fatalf("notebook holds %d observations at revision %d, want the one the crashed writer had already committed", records, revision)
	}
	if opened := heldEntry(t, fixture.held, assessment.EntryID()); len(opened.Observations) != 1 {
		t.Fatalf("entry = %+v, want exactly one observation after the replay", opened)
	}
	var applied observerApplied
	readJSONFixture(t, filepath.Join(result.RunDir, "applied.json"), &applied)
	if len(applied.Observations) != 1 || applied.NotebookRevision != 1 {
		t.Fatalf("applied = %+v", applied)
	}
	if outcome := readObserverResult(t, result.RunDir); outcome.NotebookStatus != "applied" {
		t.Fatalf("observer-result.json = %+v", outcome)
	}
}

func TestObserverRunSurfacesAConcurrentWorkerEditInsteadOfOverwriting(t *testing.T) {
	f := newLiveFixture(t, "success")
	assessment := harnessAssessment(t, "assessment-unprompted.json")
	fixture := registerObserver(t, f, "fixture", assessment.Identity, []string{}, []*observercontract.Bundle{assessment.Evidence})
	registration := f.pipeline.Config.Observers["fixture"]
	question, err := filepath.Abs(filepath.Join("..", "observer", "testdata", "harness", "question.json"))
	if err != nil {
		t.Fatal(err)
	}
	registration.Collector = helperCommand(f.root, "collector-bump", fixture.evidence,
		fixture.held.Dir, fixture.identity.Domain, fixture.identity.Observer, question)
	f.pipeline.Config.Observers["fixture"] = registration
	observerAgent(f, "fixture")
	installObserverModel(t, f, map[string]any{
		"silent": true, "assessments": []any{assessment}, "actions": []any{},
	}, "")

	run := f.claim(t, ledger.TriggerManual)
	_, err = f.pipeline.Run(context.Background(), f.def, run, Options{})
	if !errors.Is(err, observercontract.ErrStaleRevision) {
		t.Fatalf("err = %v, want the stale revision surfaced", err)
	}
	row, getErr := f.store.Get(run.ID)
	if getErr != nil {
		t.Fatal(getErr)
	}
	if row.Status != ledger.StatusFailed || row.FailureClass.String != failure.Output {
		t.Fatalf("row = %+v", row)
	}
	if records, revision := heldRecords(t, fixture.held), heldRevision(t, fixture.held); records != 0 || revision != 1 {
		t.Fatalf("notebook holds %d observations at revision %d, want the worker's revision untouched and nothing recorded over it", records, revision)
	}
	outcome := readObserverResult(t, row.RunDir.String)
	if outcome.NotebookStatus != "conflict-or-failure" || outcome.NotebookRevision != 0 ||
		outcome.AssessmentStatus != "validated" || !strings.Contains(outcome.Detail, run.ID+"-assessment-001") {
		t.Fatalf("observer-result.json = %+v, want the conflict named with its request id", outcome)
	}
	var applied observerApplied
	readJSONFixture(t, filepath.Join(row.RunDir.String, "applied.json"), &applied)
	if len(applied.Observations) != 0 {
		t.Fatalf("applied = %+v, want no receipt for a refused record", applied)
	}
	// The snapshot the decision was taken against, and the validated output,
	// stay with the run for a re-evaluation against the moved notebook.
	for _, name := range []string{
		filepath.Join("observer", "notebook.json"), filepath.Join("observer", "evidence.json"),
		filepath.Join("observer", "validated.json"),
	} {
		if _, err := os.Stat(filepath.Join(row.RunDir.String, name)); err != nil {
			t.Error(err)
		}
	}
}

func TestObserverDefinitionsKeepSeparateScopes(t *testing.T) {
	f := newLiveFixture(t, "success")
	template := harnessAssessment(t, "assessment-unprompted.json")
	// Two observers in the harness domain, each with its own registration,
	// notebook, denied store and report directory.
	scoped := func(observer string) *observercontract.Assessment {
		data, _ := json.Marshal(template)
		var out observercontract.Assessment
		if err := json.Unmarshal(data, &out); err != nil {
			t.Fatal(err)
		}
		out.Identity.Observer = observer
		out.Evidence.Identity.Observer = observer
		out.Finding.ID = out.Identity.Qualify("unprompted-pattern")
		return &out
	}
	alpha, beta := scoped("alpha"), scoped("beta")
	alphaFixture := registerObserver(t, f, "alpha", alpha.Identity, []string{}, []*observercontract.Bundle{alpha.Evidence})
	betaFixture := registerObserver(t, f, "beta", beta.Identity, []string{}, []*observercontract.Bundle{beta.Evidence})
	report := "# Scoped report\n\n" + strings.Repeat("Each observer archives under its own directory. ", 5)

	runObserver := func(name string, assessment *observercontract.Assessment) (*ledger.Run, error) {
		f.def.Name = name
		f.def.Manifest.Name = name
		observerAgent(f, name)
		installObserverModel(t, f, map[string]any{
			"silent": false, "assessments": []any{assessment}, "actions": []any{},
		}, report)
		run := f.claim(t, ledger.TriggerManual)
		_, err := f.pipeline.Run(context.Background(), f.def, run, Options{})
		return run, err
	}
	if _, err := runObserver("alpha", alpha); err != nil {
		t.Fatal(err)
	}
	if _, err := runObserver("beta", beta); err != nil {
		t.Fatal(err)
	}
	for _, o := range []struct {
		fixture *observerFixture
		entry   string
		other   string
	}{
		{fixture: alphaFixture, entry: alpha.EntryID(), other: beta.EntryID()},
		{fixture: betaFixture, entry: beta.EntryID(), other: alpha.EntryID()},
	} {
		entries, err := o.fixture.held.List(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if records := heldRecords(t, o.fixture.held); records != 1 || len(entries) != 1 {
			t.Fatalf("%s notebook = %d observations over %v, want exactly its own observation", o.fixture.name, records, entryIDs(entries))
		}
		if entries[0].ID != o.entry {
			t.Fatalf("%s notebook holds %s, want %s and not the other observer's %s", o.fixture.name, entries[0].ID, o.entry, o.other)
		}
		reports, err := filepath.Glob(filepath.Join(f.root, reportsDir, o.fixture.name, "*.md"))
		if err != nil || len(reports) != 1 {
			t.Fatalf("%s reports = %v, %v", o.fixture.name, reports, err)
		}
		runs, err := filepath.Glob(filepath.Join(f.root, "runs", o.fixture.name, "*", "observer", "validated.json"))
		if err != nil || len(runs) != 1 {
			t.Fatalf("%s retained runs = %v, %v", o.fixture.name, runs, err)
		}
	}
	// beta cannot write about alpha's entry: an assessment carrying the other
	// identity is refused before any notebook is touched.
	f.slot = f.slot.Add(-24 * time.Hour)
	run, err := runObserver("beta", alpha)
	if err == nil || !strings.Contains(err.Error(), "does not match configured observer") {
		t.Fatalf("cross-scope err = %v", err)
	}
	row, err := f.store.Get(run.ID)
	if err != nil || row.FailureClass.String != failure.Output {
		t.Fatalf("cross-scope row = %+v, %v", row, err)
	}
	if records := heldRecords(t, alphaFixture.held); records != 1 {
		t.Fatalf("alpha notebook holds %d observations after beta's refused output, want 1", records)
	}
	if records := heldRecords(t, betaFixture.held); records != 1 {
		t.Fatalf("beta notebook holds %d observations after its refused output, want 1", records)
	}
}

func TestObserverCollectionOutcomesRemainDistinct(t *testing.T) {
	identity := observercontract.Identity{Domain: "harness", Observer: "shuttle"}
	assessmentData, err := os.ReadFile(filepath.Join("..", "observer", "testdata", "harness", "assessment-unprompted.json"))
	if err != nil {
		t.Fatal(err)
	}
	assessment, err := observercontract.ValidateAssessment(assessmentData)
	if err != nil {
		t.Fatal(err)
	}
	evidence, _ := json.Marshal(assessment.Evidence)
	for _, test := range []struct {
		name string
		data string
		want string
		ok   bool
	}{
		{name: "empty", data: `{"status":"empty","evidence":[],"exploration":""}`, want: "empty", ok: true},
		{name: "observed", data: `{"status":"observed","evidence":[` + string(evidence) + `],"exploration":""}`, want: "observed", ok: true},
		{name: "unavailable", data: `{"status":"unavailable","evidence":[` + string(evidence) + `],"exploration":""}`, want: "unavailable", ok: true},
		{name: "unavailable without evidence", data: `{"status":"unavailable","evidence":[],"exploration":""}`},
		{name: "evidence omitted", data: `{"status":"empty","exploration":""}`},
		{name: "evidence null", data: `{"status":"empty","evidence":null,"exploration":""}`},
		{name: "exploration omitted", data: `{"status":"empty","evidence":[]}`},
		{name: "exploration null", data: `{"status":"empty","evidence":[],"exploration":null}`},
		{name: "invalid payload", data: `{"status":"empty","evidence":[],"unknown":true}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := validateCollection([]byte(test.data), identity)
			if test.ok {
				if err != nil || got.Status != test.want {
					t.Fatalf("collection = %+v, %v", got, err)
				}
			} else if err == nil {
				t.Fatal("invalid collection succeeded")
			}
		})
	}
}

func TestObserverEmptyArtifactsRetainJSONArrays(t *testing.T) {
	identity := observercontract.Identity{Domain: "harness", Observer: "empty"}
	collection, err := validateCollection([]byte(`{"status":"empty","evidence":[],"exploration":""}`), identity)
	if err != nil {
		t.Fatal(err)
	}
	presentation, err := boundPresentation(&observerDefinition{
		ContractVersion: observerRunVersion, Revision: "r1", Identity: identity,
		Instructions: "Observe.",
	}, observerSnapshot{Entries: []*observercontract.Entry{}}, collection, 4096)
	if err != nil {
		t.Fatal(err)
	}
	presentationJSON, _ := json.Marshal(presentation)
	if !strings.Contains(string(presentationJSON), `"entries":[]`) ||
		!strings.Contains(string(presentationJSON), `"evidence":[]`) {
		t.Fatalf("presentation arrays = %s", presentationJSON)
	}

	runDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(runDir, "out"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(runDir, "observer"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(runDir, "out", observerOutputFile), []byte(`{"silent":true,"assessments":[],"actions":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := validateObserverOutput(filepath.Join(runDir, "out"), &agentdef.Definition{}, &observerRunState{
		Definition: &observerDefinition{Identity: identity},
		Snapshot:   observerSnapshot{Entries: []*observercontract.Entry{}},
		Collection: collection,
	}); err != nil {
		t.Fatal(err)
	}
	validated, err := os.ReadFile(filepath.Join(runDir, "observer", "validated.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(validated), `"assessments": []`) ||
		!strings.Contains(string(validated), `"actions": []`) {
		t.Fatalf("validated arrays = %s", validated)
	}
}

func TestObserverPresentationIsBoundedWithoutMutatingRetainedEvidence(t *testing.T) {
	assessmentData, err := os.ReadFile(filepath.Join("..", "observer", "testdata", "harness", "assessment-unprompted.json"))
	if err != nil {
		t.Fatal(err)
	}
	assessment, err := observercontract.ValidateAssessment(assessmentData)
	if err != nil {
		t.Fatal(err)
	}
	definition := &observerDefinition{
		ContractVersion: observerRunVersion, Revision: "r1", Identity: assessment.Identity,
		Instructions: "Observe.",
	}
	collection := &validatedCollection{
		Status: "observed", Evidence: []*observercontract.Bundle{assessment.Evidence},
		Exploration: strings.Repeat("exploratory evidence ", 2000),
	}
	presentation, err := boundPresentation(definition, observerSnapshot{}, collection, 4096)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "observer.json")
	if err := writeJSON(path, presentation, 0o600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() > 4096 || !presentation.TruncatedExploration {
		t.Fatalf("presentation = %d bytes, truncated=%t", info.Size(), presentation.TruncatedExploration)
	}
	if len(collection.Evidence) != 1 || len(collection.Exploration) < 10000 {
		t.Fatal("bounding changed the retained collection")
	}
}

func TestObserverBoundingRemovesGloballyOldestHistory(t *testing.T) {
	entries := []*observercontract.Entry{
		{Observations: []*observercontract.Assessment{{At: "2026-09-02T00:00:00Z"}}},
		{Observations: []*observercontract.Assessment{
			{At: "2026-09-01T00:00:00Z"},
			{At: "2026-09-03T00:00:00Z"},
		}},
	}
	if !removeOldestObservation(entries) {
		t.Fatal("no observation removed")
	}
	if len(entries[0].Observations) != 1 || len(entries[1].Observations) != 2 ||
		entries[1].Observations[0] != nil || entries[1].Observations[1].At != "2026-09-03T00:00:00Z" {
		t.Fatalf("entries = %+v, want the oldest row null in its place", entries)
	}
}

func TestObserverBoundingKeepsCorrectedPositions(t *testing.T) {
	question := harnessQuestion(t)
	identity := question.Identity
	insufficient := harnessAssessment(t, "assessment.json")
	insufficient.Outcome = observercontract.OutcomeInsufficient
	person := harnessAssessment(t, "assessment-person.json")
	correction := harnessAssessment(t, "assessment-correction.json")
	correction.Corrects.Observation = 2
	correction.At = "2026-09-11T09:00:00-07:00"
	notebook := observercontract.NewMemory()
	if _, err := notebook.Register(observercontract.Request{Identity: identity, Revision: 0, RequestID: "ask"}, question); err != nil {
		t.Fatal(err)
	}
	// The observer's reading on 2026-09-08 is the oldest row; the person's
	// on 2026-09-10 is the one corrected, by the third.
	for i, row := range []*observercontract.Assessment{insufficient, person, correction} {
		if _, err := notebook.Record(observercontract.Request{Identity: identity, Revision: int64(i + 1), RequestID: fmt.Sprintf("record-%d", i)}, row); err != nil {
			t.Fatal(err)
		}
	}
	entry, err := notebook.Entry(question.ID)
	if err != nil {
		t.Fatal(err)
	}
	definition := &observerDefinition{ContractVersion: observerRunVersion, Revision: "r1", Identity: identity, Instructions: "Observe."}
	collection := &validatedCollection{Status: "empty", Evidence: []*observercontract.Bundle{}}
	snapshot := observerSnapshot{Revision: 4, Entries: []*observercontract.Entry{entry}}
	whole, err := boundPresentation(definition, snapshot, collection, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.MarshalIndent(whole, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	// One byte short of the whole history forces exactly one row out.
	presentation, err := boundPresentation(definition, snapshot, collection, len(data))
	if err != nil {
		t.Fatal(err)
	}
	if presentation.OmittedHistory != 1 {
		t.Fatalf("omitted %d rows, want 1", presentation.OmittedHistory)
	}
	presented := presentation.Entries[0]
	if len(presented.Observations) != 3 || presented.Observations[0] != nil {
		t.Fatalf("presented %d rows, first %+v; want three with the oldest null in its place", len(presented.Observations), presented.Observations[0])
	}
	named := presented.Observations[2].Corrects.Observation
	if !slices.Equal(presented.Corrected, []int{2}) || named != 2 {
		t.Fatalf("corrected = %v, the correction names %d; want both naming row 2", presented.Corrected, named)
	}
	if got := presented.Observations[named-1]; got == nil || got.Kind() != observercontract.ObservationPerson || got.At != person.At {
		t.Fatalf("row %d = %+v, want the person's observation the correction named", named, got)
	}
}

func TestObserverEmailOutputRequiresAndAcceptsSubject(t *testing.T) {
	assessmentData, err := os.ReadFile(filepath.Join("..", "observer", "testdata", "harness", "assessment-unprompted.json"))
	if err != nil {
		t.Fatal(err)
	}
	assessment, err := observercontract.ValidateAssessment(assessmentData)
	if err != nil {
		t.Fatal(err)
	}
	runDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(runDir, "out"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(runDir, "observer"), 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONFixture(t, filepath.Join(runDir, "out", observerOutputFile), map[string]any{
		"silent": false, "subject": "Observer finding",
		"assessments": []any{assessment}, "actions": []any{},
	})
	report := "# Observer finding\n\n" + strings.Repeat("Evidence-backed report content. ", 10)
	if err := os.WriteFile(filepath.Join(runDir, "out", "report.md"), []byte(report), 0o600); err != nil {
		t.Fatal(err)
	}
	def := &agentdef.Definition{Manifest: agentdef.Manifest{
		Outputs: agentdef.Outputs{Email: &agentdef.EmailOutput{Max: 1}},
	}}
	state := &observerRunState{
		Definition: &observerDefinition{Identity: assessment.Identity},
		Collection: &validatedCollection{Evidence: []*observercontract.Bundle{assessment.Evidence}},
	}
	out, err := validateObserverOutput(filepath.Join(runDir, "out"), def, state)
	if err != nil {
		t.Fatal(err)
	}
	if out.Subject != "Observer finding" {
		t.Fatalf("subject = %q", out.Subject)
	}
}

func TestObserverOutputCannotUpdateAnUnselectedQuestion(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "observer", "testdata", "harness", "assessment.json"))
	if err != nil {
		t.Fatal(err)
	}
	assessment, err := observercontract.ValidateAssessment(data)
	if err != nil {
		t.Fatal(err)
	}
	missing := *assessment
	missing.QuestionID = assessment.Identity.Qualify("not-in-notebook")
	for _, test := range []struct {
		name       string
		assessment *observercontract.Assessment
	}{
		{name: "existing but unselected", assessment: assessment},
		{name: "nonexistent", assessment: &missing},
	} {
		t.Run(test.name, func(t *testing.T) {
			runDir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(runDir, "out"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Join(runDir, "observer"), 0o755); err != nil {
				t.Fatal(err)
			}
			writeJSONFixture(t, filepath.Join(runDir, "out", observerOutputFile), map[string]any{
				"silent": true, "assessments": []any{test.assessment}, "actions": []any{},
			})
			state := &observerRunState{
				Definition: &observerDefinition{Identity: assessment.Identity},
				Snapshot:   observerSnapshot{Entries: []*observercontract.Entry{}},
				Collection: &validatedCollection{
					Evidence: []*observercontract.Bundle{assessment.Evidence},
				},
			}
			_, err := validateObserverOutput(filepath.Join(runDir, "out"), &agentdef.Definition{}, state)
			if err == nil || !strings.Contains(err.Error(), "selected notebook snapshot") {
				t.Fatalf("error = %v", err)
			}
		})
	}
}

func TestObserverOutputRejectsFindingIDCollisionsBeforeApply(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "observer", "testdata", "harness", "assessment-unprompted.json"))
	if err != nil {
		t.Fatal(err)
	}
	assessment, err := observercontract.ValidateAssessment(data)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name        string
		assessments []any
		entries     []*observercontract.Entry
	}{
		{
			name: "existing entry", assessments: []any{assessment},
			entries: []*observercontract.Entry{{ID: assessment.EntryID()}},
		},
		{
			name: "earlier finding in output", assessments: []any{assessment, assessment},
			entries: []*observercontract.Entry{},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			runDir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(runDir, "out"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Join(runDir, "observer"), 0o755); err != nil {
				t.Fatal(err)
			}
			writeJSONFixture(t, filepath.Join(runDir, "out", observerOutputFile), map[string]any{
				"silent": true, "assessments": test.assessments, "actions": []any{},
			})
			state := &observerRunState{
				Definition: &observerDefinition{Identity: assessment.Identity},
				Snapshot:   observerSnapshot{Entries: test.entries},
				Collection: &validatedCollection{
					Evidence: []*observercontract.Bundle{assessment.Evidence},
				},
			}
			_, err := validateObserverOutput(filepath.Join(runDir, "out"), &agentdef.Definition{}, state)
			if err == nil || !strings.Contains(err.Error(), "collides") {
				t.Fatalf("error = %v", err)
			}
		})
	}
}

func TestObserverOutputRejectsDuplicateActionIDs(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "observer", "testdata", "harness", "assessment-unprompted.json"))
	if err != nil {
		t.Fatal(err)
	}
	assessment, err := observercontract.ValidateAssessment(data)
	if err != nil {
		t.Fatal(err)
	}
	action := &observercontract.Action{
		Envelope: observercontract.Envelope{ContractVersion: observercontract.ContractVersion},
		Identity: assessment.Identity, ID: assessment.Identity.Qualify("duplicate-action"),
		QuestionID: assessment.EntryID(), Kind: observercontract.ActionTicketOpen,
		Title: "Investigate once", Body: "Investigate once.",
		Evidence: []observercontract.Source{assessment.Evidence.Sources[0]},
	}
	runDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(runDir, "out"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(runDir, "observer"), 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONFixture(t, filepath.Join(runDir, "out", observerOutputFile), map[string]any{
		"silent": true, "assessments": []any{assessment}, "actions": []any{action, action},
	})
	state := &observerRunState{
		Definition: &observerDefinition{Identity: assessment.Identity},
		Collection: &validatedCollection{Evidence: []*observercontract.Bundle{assessment.Evidence}},
	}
	_, err = validateObserverOutput(filepath.Join(runDir, "out"), &agentdef.Definition{}, state)
	if err == nil || !strings.Contains(err.Error(), "appears twice") {
		t.Fatalf("error = %v", err)
	}
}

func TestObserverOutputRequiresAssessmentAndActionArrays(t *testing.T) {
	for _, test := range []struct {
		name string
		body string
		want string
	}{
		{name: "assessments omitted", body: `{"silent":true,"actions":[]}`, want: "assessments"},
		{name: "assessments null", body: `{"silent":true,"assessments":null,"actions":[]}`, want: "assessments"},
		{name: "actions omitted", body: `{"silent":true,"assessments":[]}`, want: "actions"},
		{name: "actions null", body: `{"silent":true,"assessments":[],"actions":null}`, want: "actions"},
	} {
		t.Run(test.name, func(t *testing.T) {
			runDir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(runDir, "out"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(runDir, "out", observerOutputFile), []byte(test.body), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := validateObserverOutput(filepath.Join(runDir, "out"), &agentdef.Definition{}, &observerRunState{
				Definition: &observerDefinition{}, Collection: &validatedCollection{},
			})
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v", err)
			}
		})
	}
}

func TestObserverOutputRejectsReportWhenSilent(t *testing.T) {
	runDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(runDir, "out"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(runDir, "out", observerOutputFile), []byte(`{"silent":true,"assessments":[],"actions":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(runDir, "out", output.ReportFile), []byte("quiet"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := validateObserverOutput(filepath.Join(runDir, "out"), &agentdef.Definition{}, &observerRunState{
		Definition: &observerDefinition{}, Collection: &validatedCollection{},
	})
	if err == nil || !strings.Contains(err.Error(), "present while silent is true") {
		t.Fatalf("error = %v", err)
	}
}

func TestLoadObserverReportRevalidatesRetainedFile(t *testing.T) {
	dir := t.TempDir()
	valid := filepath.Join(dir, "valid.md")
	if err := os.WriteFile(valid, []byte(strings.Repeat("valid report ", 30)), 0o600); err != nil {
		t.Fatal(err)
	}
	short := filepath.Join(dir, "short.md")
	if err := os.WriteFile(short, []byte("short"), 0o600); err != nil {
		t.Fatal(err)
	}
	invalid := filepath.Join(dir, "invalid.md")
	if err := os.WriteFile(invalid, []byte{0xff, 0xfe}, 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link.md")
	if err := os.Symlink(valid, link); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		path string
		ok   bool
	}{
		{name: "valid", path: valid, ok: true},
		{name: "short", path: short},
		{name: "invalid utf8", path: invalid},
		{name: "symlink", path: link},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := loadObserverReport(test.path, false)
			if test.ok && err != nil {
				t.Fatal(err)
			}
			if !test.ok && err == nil {
				t.Fatal("invalid retained report succeeded")
			}
		})
	}
}

func TestObserverDryRunRejectsRelativeCollectorBeforeExecution(t *testing.T) {
	root := t.TempDir()
	definitionPath := filepath.Join(root, "definition.json")
	writeJSONFixture(t, definitionPath, observerDefinition{
		ContractVersion: observerRunVersion, Revision: "r1",
		Identity:  observercontract.Identity{Domain: "harness", Observer: "dry"},
		Questions: []string{}, Instructions: "Observe.",
	})
	marker := filepath.Join(root, "executed")
	relative := filepath.Join(root, "collector")
	if err := os.WriteFile(relative, []byte("#!/bin/sh\ntouch "+marker+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Observers: map[string]config.Observer{
		"dry": {
			Definition:   definitionPath,
			Collector:    config.Command{Argv: []string{"collector"}, WorkingDir: root},
			HeldNotebook: true, DataPolicy: "cloud", DenyRead: []string{root},
			MaxModelInputBytes: 4096, TimeoutSeconds: 10,
		},
	}}
	def := &agentdef.Definition{Name: "dry", Prompt: "Observe.", Manifest: agentdef.Manifest{
		Name: "dry", Observer: &agentdef.Observer{Config: "dry"},
		Runtime:  agentdef.Runtime{Kind: "claude"},
		Triggers: []agentdef.Trigger{{Kind: "cron", Expression: "0 4 * * *", Timezone: "UTC"}},
	}}
	t.Setenv("PATH", root+":"+os.Getenv("PATH"))
	_, err := DryRun(context.Background(), def, time.Now().UTC(), cfg, root, nil)
	if err == nil || !strings.Contains(err.Error(), "must be an absolute binary path") {
		t.Fatalf("error = %v", err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("relative collector executed: %v", err)
	}
}

func TestObserverDryRunSameSlotRetainsDistinctRuns(t *testing.T) {
	root := t.TempDir()
	data, err := os.ReadFile(filepath.Join("..", "observer", "testdata", "harness", "assessment-unprompted.json"))
	if err != nil {
		t.Fatal(err)
	}
	assessment, err := observercontract.ValidateAssessment(data)
	if err != nil {
		t.Fatal(err)
	}
	evidencePath := filepath.Join(root, "evidence.json")
	writeJSONFixture(t, evidencePath, []*observercontract.Bundle{assessment.Evidence})
	definitionPath := filepath.Join(root, "definition.json")
	writeJSONFixture(t, definitionPath, observerDefinition{
		ContractVersion: observerRunVersion, Revision: "r1",
		Identity: assessment.Identity, Questions: []string{}, Instructions: "Observe.",
	})
	command := func(mode, path string) config.Command {
		return config.Command{
			Argv:       []string{os.Args[0], "-test.run=TestObserverRunnerHelper", "--", mode, path},
			WorkingDir: root,
		}
	}
	cfg := &config.Config{Observers: map[string]config.Observer{
		"dry": {
			Definition: definitionPath, Collector: command("collector", evidencePath),
			HeldNotebook: true, DataPolicy: "cloud",
			DenyRead: []string{root}, MaxModelInputBytes: 4096, TimeoutSeconds: 10,
		},
	}}
	def := &agentdef.Definition{Name: "dry", Prompt: "Observe.", Manifest: agentdef.Manifest{
		Name: "dry", Observer: &agentdef.Observer{Config: "dry"},
		Runtime:  agentdef.Runtime{Kind: "claude"},
		Triggers: []agentdef.Trigger{{Kind: "cron", Expression: "0 4 * * *", Timezone: "UTC"}},
	}}
	slot := time.Date(2026, 9, 18, 4, 0, 0, 0, time.UTC)
	first, err := DryRun(context.Background(), def, slot, cfg, root, nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := DryRun(context.Background(), def, slot, cfg, root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if first.Dir == second.Dir {
		t.Fatalf("same-slot dry runs reused %s", first.Dir)
	}
	for _, dir := range []string{first.Dir, second.Dir} {
		if _, err := os.Stat(filepath.Join(dir, "observer", "evidence.json")); err != nil {
			t.Fatalf("%s: %v", dir, err)
		}
	}
}

func TestObserverCollectorBoundsInheritedPipeWait(t *testing.T) {
	command := config.Command{
		Argv:       []string{os.Args[0], "-test.run=TestObserverRunnerHelper", "--", "held-pipe", "unused"},
		WorkingDir: t.TempDir(),
	}
	start := time.Now()
	if _, err := runDomainCommand(context.Background(), command, []string{}, 100*time.Millisecond, map[string]any{"operation": "collect"}); err == nil {
		t.Fatal("held pipe returned no error")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("held pipe took %s, want bounded by WaitDelay", elapsed)
	}
}

func TestObserverRetryDeliveryHonorsEligibilityAndClearsFailures(t *testing.T) {
	for _, test := range []struct {
		name           string
		silent         bool
		email          bool
		retryEmail     bool
		report         bool
		wantSend       bool
		priorError     string
		removeSelector bool
		sendErr        error
	}{
		{name: "silent", silent: true, email: true},
		{name: "historical file-only", report: true, retryEmail: true},
		{name: "no-deliver retry", email: true, report: true, wantSend: true},
		{name: "failed retry", email: true, report: true, wantSend: true, priorError: "temporary failure"},
		{name: "selector removed", email: true, report: true, wantSend: true, removeSelector: true},
		{name: "auth rejected", email: true, report: true, wantSend: true, priorError: "temporary failure",
			sendErr: &deliver.Error{Status: 401, Detail: "10000 Authentication error"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newLiveFixture(t, "success")
			f.def.Manifest.Observer = &agentdef.Observer{Config: "fixture"}
			f.def.Manifest.Outputs.Email = nil
			if test.email {
				f.def.Manifest.Outputs.Email = &agentdef.EmailOutput{Max: 1}
			}
			run := f.claim(t, ledger.TriggerManual)
			runDir := filepath.Join(f.root, "runs", f.def.Name, run.ID)
			if err := os.MkdirAll(filepath.Join(runDir, "observer"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Join(runDir, "out"), 0o755); err != nil {
				t.Fatal(err)
			}
			subject := "Observer retry"
			if test.retryEmail {
				subject = ""
			}
			persisted := persistedObserverOutput{
				Silent: test.silent, Subject: subject,
				Assessments: []*observercontract.Assessment{}, Actions: []*observercontract.Action{},
			}
			if err := writeJSON(filepath.Join(runDir, "observer", "validated.json"), persisted, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := writeJSON(filepath.Join(runDir, "run.json"), runRecord{
				RunID: run.ID, Agent: f.def.Name, Outputs: f.def.Manifest.Outputs,
				Observer: &observerRecord{Config: "fixture"},
			}, 0o600); err != nil {
				t.Fatal(err)
			}
			if test.report {
				report := "# Observer retry\n\n" + strings.Repeat("Retained report content. ", 10)
				if err := os.WriteFile(filepath.Join(runDir, "out", "report.md"), []byte(report), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			status := ledger.DeliverySkipped
			if test.priorError != "" {
				status = ledger.DeliveryFailed
			}
			applied := &observerApplied{
				DeliveryStatus: status, DeliveryError: test.priorError,
				Report: &output.Applied{
					DeliveryStatus: status, DeliveryError: test.priorError,
				},
			}
			if err := f.store.SetRunDir(run.ID, runDir); err != nil {
				t.Fatal(err)
			}
			if err := f.store.MarkRunning(run.ID, os.Getpid(), runDir); err != nil {
				t.Fatal(err)
			}
			if err := f.store.Complete(run.ID, ledger.Result{Silent: test.silent}); err != nil {
				t.Fatal(err)
			}
			if err := writeObserverApplied(f.pipeline, run.ID, runDir, applied); err != nil {
				t.Fatal(err)
			}
			if err := f.store.SetDelivery(run.ID, status, test.priorError); err != nil {
				t.Fatal(err)
			}
			sender := &recordingSender{err: test.sendErr}
			f.pipeline.Sender = sender
			if test.retryEmail {
				f.def.Manifest.Outputs.Email = &agentdef.EmailOutput{Max: 1}
			}
			if test.removeSelector {
				f.def.Manifest.Observer = nil
			}
			row, _ := f.store.Get(run.ID)
			if err := f.pipeline.RetryDelivery(context.Background(), f.def, row); !errors.Is(err, test.sendErr) {
				t.Fatalf("retry = %v, want %v", err, test.sendErr)
			}
			if got := len(sender.messages); got != boolInt(test.wantSend) {
				t.Fatalf("sent %d messages, want %t", got, test.wantSend)
			}
			if test.sendErr != nil {
				row, _ := f.store.Get(run.ID)
				incidents, err := f.store.OpenIncidents()
				if row.Status != ledger.StatusCompleted || row.DeliveryStatus.String != ledger.DeliveryFailed ||
					!strings.Contains(row.DeliveryError.String, "HTTP 401") ||
					err != nil || len(incidents) != 1 || !strings.HasPrefix(incidents[0].Signature, ledger.IncidentDeliveryAuth) {
					t.Fatalf("row = %+v, incidents = %+v, %v", row, incidents, err)
				}
				return
			}
			if test.priorError != "" {
				var after observerApplied
				readJSONFixture(t, filepath.Join(runDir, "applied.json"), &after)
				if after.DeliveryError != "" || after.Report == nil || after.Report.DeliveryError != "" {
					t.Fatalf("stale delivery error retained: %+v", after)
				}
			}
		})
	}
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func TestObserverRunnerHelper(t *testing.T) {
	args := helperArgsAfterDash()
	if len(args) == 0 {
		return
	}
	request, err := io.ReadAll(os.Stdin)
	if err != nil {
		os.Exit(81)
	}
	mode, args := args[0], args[1:]
	switch {
	case mode == "collector-request" && len(args) == 2:
		// The observed collector that also keeps the request it was sent, so
		// a test can read the window the harness asked it to collect over.
		if os.WriteFile(args[1], request, 0o600) != nil {
			os.Exit(84)
		}
		evidence, err := os.ReadFile(args[0])
		if err != nil {
			os.Exit(82)
		}
		fmt.Printf(`{"status":"observed","evidence":%s,"exploration":"A bounded exploratory note."}`+"\n", evidence)
	case mode == "collector" && len(args) == 1:
		evidence, err := os.ReadFile(args[0])
		if err != nil {
			os.Exit(82)
		}
		fmt.Printf(`{"status":"observed","evidence":%s,"exploration":"A bounded exploratory note."}`+"\n", evidence)
	case mode == "collector-unavailable" && len(args) == 1:
		evidence, err := os.ReadFile(args[0])
		if err != nil {
			os.Exit(82)
		}
		fmt.Printf(`{"status":"unavailable","evidence":%s,"exploration":"One source could not be read."}`+"\n", evidence)
	case mode == "collector-empty":
		fmt.Print(`{"status":"empty","evidence":[],"exploration":"Nothing moved in the window."}` + "\n")
	case mode == "collector-fail":
		fmt.Fprint(os.Stderr, "domain store is locked\n")
		os.Exit(1)
	case mode == "collector-invalid":
		fmt.Print(`{"status":"observed","evidence":[{"not":"a bundle"}],"exploration":""}` + "\n")
	case mode == "collector-bump" && len(args) == 5:
		// A worker edits the notebook after the runner took its snapshot and
		// before the model's assessment is recorded.
		held := helperHeld(args[1], args[2], args[3])
		data, err := os.ReadFile(args[4])
		if err != nil {
			os.Exit(85)
		}
		question, err := observercontract.ValidateQuestion(data)
		if err != nil {
			os.Exit(85)
		}
		if _, err := held.Register(context.Background(), observercontract.Request{
			Identity: held.Identity, Revision: 0, RequestID: "worker-edit",
		}, question); err != nil {
			os.Exit(85)
		}
		evidence, err := os.ReadFile(args[0])
		if err != nil {
			os.Exit(82)
		}
		fmt.Printf(`{"status":"observed","evidence":%s,"exploration":"A bounded exploratory note."}`+"\n", evidence)
	case mode == "collector-retire" && len(args) == 5:
		// A person retires the question after the runner took its snapshot
		// and before anything about it is recorded or claimed.
		if err := retireHeldEntry(context.Background(), helperHeld(args[1], args[2], args[3]), args[4], "retired by hand during the run"); err != nil {
			os.Exit(85)
		}
		evidence, err := os.ReadFile(args[0])
		if err != nil {
			os.Exit(82)
		}
		fmt.Printf(`{"status":"observed","evidence":%s,"exploration":"A bounded exploratory note."}`+"\n", evidence)
	case mode == "held-pipe":
		cmd := exec.Command("/bin/sh", "-c", "sleep 10")
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if cmd.Start() != nil {
			os.Exit(90)
		}
		fmt.Print(`{"status":"empty","evidence":[],"exploration":""}`)
	default:
		os.Exit(83)
	}
	os.Exit(0)
}

// helperHeld is the notebook a stand-in collector writes to as another
// process: a worker or a person beside the run.
func helperHeld(dir, domain, observer string) observercontract.Held {
	return observercontract.Held{Dir: dir, Identity: observercontract.Identity{Domain: domain, Observer: observer}}
}

func helperArgsAfterDash() []string {
	for i, arg := range os.Args {
		if arg == "--" {
			return os.Args[i+1:]
		}
	}
	return nil
}

func writeJSONFixture(t *testing.T, path string, value any) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func readJSONFixture(t *testing.T, path string, value any) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, value); err != nil {
		t.Fatal(err)
	}
}

func runWindowLabel(t *testing.T, runDir string) string {
	t.Helper()
	var record runRecord
	readJSONFixture(t, filepath.Join(runDir, "run.json"), &record)
	// All runner fixtures use UTC. The manual slot reports the previous day.
	slot, err := time.Parse(time.RFC3339, record.Slot)
	if err != nil {
		t.Fatal(err)
	}
	return slot.AddDate(0, 0, -1).Format("2006-01-02")
}
