package weftremote

import (
	"encoding/json"
	"maps"
	"reflect"
	"strings"
	"testing"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"
)

// stageLine is the last event of lines reporting stage in state.
func stageLine(t *testing.T, lines workerLines, stage, state string) (int, map[string]any) {
	t.Helper()
	for i := len(lines) - 1; i >= 0; i-- {
		if ev := lines[i]; ev != nil && ev["event"] == "stage" && ev["stage"] == stage && ev["state"] == state {
			return i, ev
		}
	}
	t.Fatalf("no %s stage event for %s", state, stage)
	return 0, nil
}

func stageRow(t *testing.T, run map[string]any, stage string) map[string]any {
	t.Helper()
	for _, row := range run["stages"].([]any) {
		if row := row.(map[string]any); row["stage"] == stage {
			return row
		}
	}
	t.Fatalf("no %s row in %v", stage, run["stages"])
	return nil
}

// stageRowsSince are the stage rows the run's stage events carried after seq.
func (h *queueHost) stageRowsSince(seq int64, runID string) []map[string]any {
	h.t.Helper()
	var rows []map[string]any
	for _, ev := range h.eventsSince(seq) {
		if ev.Type == "stage" && ev.RunID == runID {
			rows = append(rows, decode(h.t, ev.Payload).(map[string]any)["stage"].(map[string]any))
		}
	}
	return rows
}

// v1Unverified holds the run's weft-remote/v1 resource to carrying no
// verification: its clients decode strictly and v1 declares no such key.
func (h *queueHost) v1Unverified(runID string) {
	h.t.Helper()
	run := h.get("/v1/runs/" + runID)["run"].(map[string]any)
	stageRow(h.t, run, verifyStage)
	for _, row := range run["stages"].([]any) {
		if _, ok := row.(map[string]any)["verification"]; ok {
			h.t.Errorf("v1 stage row = %v", row)
		}
	}
}

// The fixture's landed segment is served with its verify stage's verification
// as run-landed.json has it, on the run and on the stage event that settled
// it; the row carries none while the job runs, no other row ever does, and
// weft-remote/v1 serves none.
func TestLandedRunServesItsVerification(t *testing.T) {
	h := newLandingHost(t)
	id := "weft/example-second-4c2d"
	h.ticket(id, ticket.StatusReady, 2)
	lines := h.landingSegment(id, "worker-segment.ndjson")
	running, _ := stageLine(t, lines, verifyStage, "running")
	h.script(id, 1, splice(lines, running+1, nil))
	before := asOf(t, h.store)
	runID := h.waitDispatched(entryOf(h.launch(id, "land-verified"))["entry_id"].(string))

	waitFor(t, func() bool {
		stages := h.run(runID).Stages
		return len(stages) > 0 && stages[len(stages)-1].Stage == verifyStage
	})
	held := stageRow(t, h.get("/v2/runs/" + runID)["run"].(map[string]any), verifyStage)
	if _, ok := held["verification"]; ok || held["state"] != "running" {
		t.Fatalf("running verify row = %v", held)
	}
	h.release(id)
	h.waitReaped(runID)

	doc := h.get("/v2/runs/" + runID)
	runShapeOf(t).check(t, "run", doc)
	run := doc["run"].(map[string]any)
	landed := decode(t, fixtureBytes(t, "run-landed.json")).(map[string]any)["run"].(map[string]any)
	if !reflect.DeepEqual(run["stages"], landed["stages"]) {
		t.Errorf("stages = %v\nrun-landed.json has %v", run["stages"], landed["stages"])
	}
	want := stageRow(t, landed, verifyStage)["verification"]
	carried := 0
	for _, row := range h.stageRowsSince(before, runID) {
		got, ok := row["verification"]
		if settled := row["stage"] == verifyStage && row["state"] == "done"; ok != settled {
			t.Errorf("stage event row = %v", row)
		}
		if ok {
			carried++
			if !reflect.DeepEqual(got, want) {
				t.Errorf("stage event verification = %v, want %v", got, want)
			}
		}
	}
	if want == nil || carried != 1 {
		t.Errorf("%d stage events carried a verification, want run-landed.json's %v on one", carried, want)
	}
	h.v1Unverified(runID)
}

// A verification that did not end in a recorded report, and a recorded one a
// criterion failed, are served as the worker reported them, never as passed;
// so is a verify stage that failed before its job started, with none.
func TestUnpassedVerificationsAreServedAsReported(t *testing.T) {
	h := newLandingHost(t)
	id := "weft/example-second-4c2d"
	h.ticket(id, ticket.StatusReady, 2)
	lines := h.halted(id)
	settledAt, settled := stageLine(t, lines, verifyStage, "done")
	runningAt, running := stageLine(t, lines, verifyStage, "running")
	const detail = "tk's words for it"
	var attempts workerLines
	var want []map[string]any
	for i, tt := range []struct {
		state, outcome string
		edit           func(v map[string]any, first map[string]any)
	}{
		{"stopped", verificationCancelled, nil},
		{"failed", verificationCancelled, nil},
		{"failed", verificationRefused, nil},
		{"failed", verificationFailed, nil},
		{"failed", verificationUnrecorded, func(v, _ map[string]any) { v["detail"] = detail }},
		{"failed", verificationRecorded, func(_, first map[string]any) { first["status"], first["exit_code"] = "fail", float64(1) }},
		{"failed", "", nil},
	} {
		start, end := maps.Clone(running), decode(t, mustJSON(t, settled)).(map[string]any)
		start["attempt"], end["attempt"], end["state"] = float64(i+1), float64(i+1), tt.state
		v := end["verification"].(map[string]any)
		criteria := v["criteria"].([]any)
		v["outcome"] = tt.outcome
		switch {
		case tt.outcome == "":
			delete(end, "verification")
		case tt.edit != nil:
			tt.edit(v, criteria[0].(map[string]any))
		default:
			v["dir"], v["detail"] = nil, detail
			for _, c := range criteria {
				c.(map[string]any)["status"], c.(map[string]any)["exit_code"] = criterionNotRun, nil
			}
		}
		attempts, want = append(attempts, start, end), append(want, end)
	}
	lines = append(append(append(workerLines{}, lines[:runningAt]...), attempts...), lines[settledAt+1:]...)
	h.script(id, 1, lines)
	before := asOf(t, h.store)
	runID := h.waitDispatched(entryOf(h.launch(id, "unpassed"))["entry_id"].(string))
	h.waitReaped(runID)

	served := func(from string, rows []map[string]any) {
		t.Helper()
		if len(rows) != len(want) {
			t.Fatalf("%s: %d settled verify rows, want %d", from, len(rows), len(want))
		}
		for i, row := range rows {
			got, ok := row["verification"]
			reported, carried := want[i]["verification"]
			if row["state"] != want[i]["state"] || ok != carried || !reflect.DeepEqual(got, reported) {
				t.Errorf("%s: attempt %d = %v\nwant %v", from, i+1, row, want[i])
			}
		}
	}
	var rows []map[string]any
	for _, row := range h.get("/v2/runs/" + runID)["run"].(map[string]any)["stages"].([]any) {
		if row := row.(map[string]any); row["stage"] == verifyStage {
			rows = append(rows, row)
		}
	}
	served("run", rows)
	rows = nil
	for _, row := range h.stageRowsSince(before, runID) {
		if _, ok := row["verification"]; row["state"] == "running" && ok {
			t.Errorf("running stage event = %v", row)
		}
		if row["stage"] == verifyStage && row["state"] != "running" {
			rows = append(rows, row)
		}
	}
	served("event", rows)
	h.v1Unverified(runID)
}

// A verification that breaks §8.4 is refused by the field that breaks it,
// quoting nothing the worker wrote, and a weft-remote/v1 segment carrying any
// is refused.
func TestVerificationRefusals(t *testing.T) {
	const sentinel = "SENTINEL-CRITERION-TEXT-2b9e"
	f := newSupervisorFixture(t)
	run := f.claim(t, "demo/worker")
	_, line := stageLine(t, fixtureLines(t, "worker-segment.ndjson"), verifyStage, "done")
	read := func(contract string, ev map[string]any) error {
		r := &segmentStream{
			s: f.supervisor, run: run, segment: run.Segments[0], contract: contract,
			seq: int(ev["seq"].(float64)), workerID: fixtureWorkerRun,
		}
		handlers := r.v2Handlers()
		if contract == ContractVersion {
			handlers = r.v1Handlers()
		}
		ev["contract_version"], ev["run_id"] = contract, run.ID
		return handlers["stage"](mustJSON(t, ev))
	}
	event := func() (ev, v, first map[string]any) {
		ev = decode(t, mustJSON(t, line)).(map[string]any)
		v = ev["verification"].(map[string]any)
		return ev, v, v["criteria"].([]any)[0].(map[string]any)
	}
	ev, _, _ := event()
	if err := read(WorkerContractV2, ev); err != nil {
		t.Fatalf("the fixture's own event: %v", err)
	}
	ev, _, _ = event()
	if err := read(ContractVersion, ev); err == nil || err.Error() != "stage carries an undeclared key" {
		t.Fatalf("a v1 segment's verification: %v", err)
	}
	delete(ev, "verification")
	if err := read(ContractVersion, ev); err != nil {
		t.Fatalf("a v1 segment's stage: %v", err)
	}

	// notRun makes v a verification whose job produced no report.
	notRun := func(v map[string]any, outcome string) {
		v["outcome"], v["detail"] = outcome, sentinel
		for _, c := range v["criteria"].([]any) {
			c.(map[string]any)["status"] = criterionNotRun
		}
	}
	for _, tt := range []struct {
		name string
		edit func(ev, v, first map[string]any)
		want string
	}{
		{"null", func(ev, _, _ map[string]any) { ev["verification"] = nil }, "outcome is not one"},
		{"not an object", func(ev, _, _ map[string]any) { ev["verification"] = sentinel }, "has the wrong type"},
		{"undeclared key", func(_, v, _ map[string]any) { v[sentinel] = true }, "stage verification carries an undeclared key"},
		{"undeclared criterion key", func(_, _, c map[string]any) { c[sentinel] = true }, "stage verification carries an undeclared key"},
		{"mistyped candidate", func(_, v, _ map[string]any) { v["candidate"] = []any{sentinel} }, "field candidate has the wrong type"},
		{"undeclared outcome", func(_, v, _ map[string]any) { v["outcome"] = sentinel }, "outcome is not one"},
		{"no outcome", func(_, v, _ map[string]any) { delete(v, "outcome") }, "outcome is not one"},
		{"no dir", func(_, v, _ map[string]any) { delete(v, "dir") }, "lacks a required field"},
		{"no detail", func(_, v, _ map[string]any) { delete(v, "detail") }, "lacks a required field"},
		{"no candidate", func(_, v, _ map[string]any) { delete(v, "candidate") }, "lacks a required field"},
		{"null candidate", func(_, v, _ map[string]any) { v["candidate"] = nil }, "lacks a required field"},
		{"null acceptance_id", func(_, v, _ map[string]any) { v["acceptance_id"] = nil }, "lacks a required field"},
		{"null criteria", func(_, v, _ map[string]any) { v["criteria"] = nil }, "lacks a required field"},
		{"detail of a recorded report", func(_, v, _ map[string]any) { v["detail"] = sentinel }, "detail must be null exactly"},
		{"unrecorded without detail", func(ev, v, _ map[string]any) { ev["state"], v["outcome"] = "failed", verificationUnrecorded },
			"detail must be null exactly"},
		{"index from 0", func(_, _, c map[string]any) { c["index"] = 0 }, "criteria[0].index"},
		{"indexes out of order", func(_, v, _ map[string]any) {
			criteria := v["criteria"].([]any)
			criteria[1], criteria[2] = criteria[2], criteria[1]
		}, "criteria[1].index"},
		{"no text", func(_, _, c map[string]any) { delete(c, "text") }, "criteria[0] lacks a required field"},
		{"no exit_code", func(_, _, c map[string]any) { delete(c, "exit_code") }, "criteria[0] lacks a required field"},
		{"undeclared kind", func(_, _, c map[string]any) { c["kind"] = sentinel }, "criteria[0].kind"},
		{"undeclared status", func(_, _, c map[string]any) { c["status"] = sentinel }, "criteria[0].status is not one"},
		{"not_run in a recorded report", func(_, _, c map[string]any) { c["status"] = criterionNotRun }, "criteria[0].status must be"},
		{"a pass in a refusal", func(ev, v, c map[string]any) {
			notRun(v, verificationRefused)
			ev["state"], c["status"] = "failed", "pass"
		}, "criteria[0].status must be"},
		{"running", func(ev, _, _ map[string]any) { ev["state"] = "running" }, "a stage that has not ended"},
		{"needs_input", func(ev, _, _ map[string]any) { ev["state"] = "needs_input" }, "a stage that has not ended"},
		{"done and unrecorded", func(_, v, _ map[string]any) { v["outcome"], v["detail"] = verificationUnrecorded, sentinel },
			"a done stage is not recorded"},
		{"done and cancelled", func(_, v, _ map[string]any) { notRun(v, verificationCancelled) }, "a done stage is not recorded"},
		// The manifest's negatives: a run resource's stage row, as its event.
		{"negative/run-verification-unrecorded-pass", func(ev, _, _ map[string]any) {
			ev["verification"] = negativeRow(t, "run-verification-unrecorded-pass.json", verifyStage)["verification"]
		}, "criteria[0].status must be"},
		{"negative/run-verification-off-verify", func(ev, _, _ map[string]any) {
			row := negativeRow(t, "run-verification-off-verify.json", "review")
			ev["stage"], ev["verification"] = row["stage"], row["verification"]
		}, "a stage other than verify"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ev, v, first := event()
			tt.edit(ev, v, first)
			err := read(WorkerContractV2, ev)
			if err == nil || !strings.HasPrefix(err.Error(), "stage verification ") || !strings.Contains(err.Error(), tt.want) ||
				strings.Contains(err.Error(), sentinel) {
				t.Fatalf("refusal = %v, want %q", err, tt.want)
			}
		})
	}
}

func negativeRow(t *testing.T, name, stage string) map[string]any {
	t.Helper()
	row := stageRow(t, decode(t, fixtureBytes(t, "negative/"+name)).(map[string]any)["run"].(map[string]any), stage)
	if row["verification"] == nil {
		t.Fatalf("%s: the %s row carries no verification", name, stage)
	}
	return row
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	doc, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return doc
}
