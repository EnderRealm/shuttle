package weftremote

import (
	"encoding/json"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/failure"
	"shuttle/internal/ledger"
)

const (
	// deliveryHead is the graded head the extensions fixtures land, for
	// deliveryTicket.
	deliveryHead   = "a588003f560dc609e92edf74f5006d521ae6cf6c"
	deliveryTicket = "warp/example-lens-2b3c"
)

// newDeliveryHost is a landing host whose worker offers the extensions named,
// as extensions/worker-version.json lists them.
func newDeliveryHost(t *testing.T, extensions ...string) *queueHost {
	t.Helper()
	h := newWorkerHost(t)
	version := decode(t, fixtureBytes(t, "extensions/worker-version.json")).(map[string]any)
	h.capabilities = slices.DeleteFunc(version["capabilities"].([]any), func(c any) bool {
		return slices.Contains(workerExtensions, c.(string)) && !slices.Contains(extensions, c.(string))
	})
	version["capabilities"] = h.capabilities
	h.writeControl("extensions.json", mustJSON(t, version))
	h.service.segments.refreshWorker()
	h.ticket(deliveryTicket, ticket.StatusReady, 2)
	return h
}

// withAcks is lines with the worker reading the host's answer to each intent.
func withAcks(lines workerLines) workerLines {
	var out workerLines
	for _, ev := range lines {
		out = append(out, ev)
		if ev["event"] == "land_intent" {
			out = append(out, ackLine)
		}
	}
	return out
}

// installReconcile is a reconcile of deliveryHead: observed with the install
// and mark_done as given — "" reports no install — each step of take under a
// fresh intent, and reconciled landed.
func installReconcile(t *testing.T, install, markDone string, take ...string) workerLines {
	t.Helper()
	base := fixtureLines(t, "extensions/worker-reconcile-install.ndjson")[1]["base"].(string)
	lines := reconcileLines(t, [3]string{"done", "done", markDone}, deliveryHead, base, take...)
	if install != "" {
		lines[0]["install"] = install
	}
	return lines
}

func ackCommands(steps ...string) []any {
	var out []any
	for _, step := range steps {
		out = append(out, map[string]any{"contract_version": WorkerContractV2, "command": "ack_land_intent",
			"step": step, "commit": deliveryHead})
	}
	return out
}

func settledSteps(run map[string]any) []string {
	var out []string
	for _, step := range run["settlement"].(map[string]any)["steps"].([]any) {
		out = append(out, step.(map[string]any)["step"].(string))
	}
	return out
}

func (h *queueHost) launchDelivery() string {
	h.t.Helper()
	return h.waitDispatched(entryOf(h.launch(deliveryTicket, "deliver"))["entry_id"].(string))
}

// waitSegments waits for the run's segment'th segment to be reaped with the
// run over.
func (h *queueHost) waitSegments(runID string, segment int) *ledger.WeftRun {
	h.t.Helper()
	waitFor(h.t, func() bool {
		run := h.run(runID)
		return len(run.Segments) == segment && run.Phase == ledger.WeftPhaseEnded && h.reaped(run)
	})
	return h.run(runID)
}

// served is the run as GET /v2/runs/{id} answers it, held to the fixtures.
func (h *queueHost) served(runID string) map[string]any {
	h.t.Helper()
	doc := h.get("/v2/runs/" + runID)
	runShapeOf(h.t).check(h.t, "run", doc)
	return doc["run"].(map[string]any)
}

func (h *queueHost) retryReconcile(runID, key string) {
	h.t.Helper()
	h.send(http.MethodPost, "/v2/runs/"+runID+"/reconcile", key, revisionBody(h.run(runID).Revision)).
		expect(h.t, http.StatusAccepted, "reconcile-response.json")
}

// heldAtInstall holds a run to a landing that pushed and did not install.
func (h *queueHost) heldAtInstall(run *ledger.WeftRun, reason string) {
	h.t.Helper()
	if run.SettlementState != ledger.WeftSettlementNotLanded || run.SettlementStep.String != ledger.WeftStepInstall ||
		run.SettlementReason.String != reason || run.SettlementCommit.String != deliveryHead ||
		run.ActionRequired.String != ledger.WeftActionLandingUnsettled || h.repositoryOf("warp")["dispatch"] != "paused" {
		h.t.Fatalf("run = %+v, want it held at the install, %s", run, reason)
	}
}

func (h *queueHost) logged(want string) {
	h.t.Helper()
	if !strings.Contains(h.logs.String(), want) {
		h.t.Fatalf("log lacks %q:\n%s", want, h.logs.String())
	}
}

func handoffOf(t *testing.T, lines workerLines) map[string]any {
	t.Helper()
	return lines[indexOf(lines, "handoff")]["handoff"].(map[string]any)
}

// A worker that predates the extensions exits 64 on the flag: it is probed
// again without it, and neither its segments nor its reconciles are passed it.
func TestWorkerWithoutExtensionsIsAskedForNone(t *testing.T) {
	h := newLandingHost(t)
	id := "weft/example-ready-a0b1"
	h.ticket(id, ticket.StatusReady, 2)
	probes, err := os.ReadFile(filepath.Join(h.control, "version.log"))
	if err != nil || string(probes) != "version --json --extensions install,handoff\nversion --json\n" {
		t.Fatalf("probes = %q %v", probes, err)
	}
	h.script(id, 1, append(through(t, h.landingSegment(id, "worker-segment.ndjson"), "land_step_result", "push"), dieLine))
	h.script(id, 2, reconcileLines(t, [3]string{"done", "done", "not_done"}, fixtureHead, fixtureBase, "mark_done"))
	runID := h.waitDispatched(entryOf(h.launch(id, "old"))["entry_id"].(string))
	if run := h.waitSegments(runID, 2); run.SettlementState != ledger.WeftSettlementLanded || len(run.Steps) != 3 {
		t.Fatalf("run = %+v", run)
	}
	if argv := h.argv(); strings.Contains(argv, extensionsFlag) || !strings.Contains(argv, "reconcile --contract") {
		t.Fatalf("argv = %s", argv)
	}
	if _, ok := h.served(runID)["handoff"]; ok {
		t.Fatal("a run that handed nothing over serves a handoff")
	}
}

// Only the exit of an unknown argument falls back: any other failure of the
// probe with the flag is the probe's.
func TestProbeFallsBackOnlyOnUsageExit(t *testing.T) {
	for _, tt := range []struct {
		name, flagged, failure string
		probes                 int
		unanswered             bool
	}{
		{"usage", "exit 64", "", 2, false},
		{"failed", "exit 1", "exited 1", 1, false},
		{"killed", "kill -9 $$", "did not exit cleanly", 1, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "version.json"), fixtureBytes(t, "worker-version.json"), 0o600); err != nil {
				t.Fatal(err)
			}
			bin := filepath.Join(dir, "weft-worker")
			script := "#!/bin/sh\necho \"$*\" >> '" + dir + "/log'\ncase \"$*\" in *--extensions*) " + tt.flagged +
				" ;; esac\ncat '" + dir + "/version.json'\n"
			if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
				t.Fatal(err)
			}
			info := probeWorker(bin)
			log, err := os.ReadFile(filepath.Join(dir, "log"))
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(info.Failure, tt.failure) || (info.Failure == "") != (tt.failure == "") ||
				info.unanswered != tt.unanswered || strings.Count(string(log), "\n") != tt.probes || info.extensionArgs() != nil {
				t.Fatalf("probe = %+v after %q", info, log)
			}
		})
	}
}

// A landing that owes an install takes it between the push and the ticket
// step under an acknowledged intent, and the finished run serves what its
// review closed on, from its grade on and never before.
func TestLandingInstallsAndHandsOver(t *testing.T) {
	h := newDeliveryHost(t, workerExtensions...)
	lines := h.landingSegment(deliveryTicket, "extensions/worker-segment.ndjson")
	want := handoffOf(t, lines)
	handed := indexOf(lines, "handoff")
	h.script(deliveryTicket, 1, splice(splice(lines, handed+2, nil), handed+1, nil))
	runID := h.launchDelivery()

	waitFor(t, func() bool { return h.run(runID).Handoff != nil })
	if _, ok := h.served(runID)["handoff"]; ok {
		t.Fatal("an ungraded run serves a handoff")
	}
	h.release(deliveryTicket)
	waitFor(t, func() bool { return h.run(runID).Phase == ledger.WeftPhaseSettling })
	if got := h.served(runID)["handoff"]; !reflect.DeepEqual(got, want) {
		t.Fatalf("handoff of a settling run = %v, want %v", got, want)
	}
	h.release(deliveryTicket)
	h.waitReaped(runID)

	run := h.served(runID)
	settlement := run["settlement"].(map[string]any)
	if settlement["state"] != "landed" || settlement["commit"] != deliveryHead || run["action_required"] != nil ||
		!reflect.DeepEqual(settledSteps(run), ledger.WeftInstallLandSteps) {
		t.Fatalf("settlement = %v", settlement)
	}
	for _, step := range settlement["steps"].([]any) {
		if step := step.(map[string]any); step["result"] != "done" || step["acked_at"] == nil {
			t.Fatalf("step = %v", step)
		}
	}
	if got, want := h.commands(deliveryTicket, 1), ackCommands(ledger.WeftInstallLandSteps...); !reflect.DeepEqual(got, want) {
		t.Fatalf("acknowledgements = %v, want %v", got, want)
	}
	if !reflect.DeepEqual(run["handoff"], want) {
		t.Fatalf("handoff = %v, want %v", run["handoff"], want)
	}
	learn(decode(t, fixtureBytes(t, "run-result.json"))).check(t, "result", h.get("/v2/runs/"+runID+"/result"))
	if _, ok := h.get("/v1/runs/" + runID)["run"].(map[string]any)["handoff"]; ok {
		t.Fatal("weft-remote/v1 serves a handoff")
	}
	if !strings.Contains(h.argv(), "--extensions install,handoff") {
		t.Fatalf("argv = %s", h.argv())
	}
}

// A failed install leaves the pushed commit recorded and the run held, as
// run-handoff.json has it; the retry installs and lands without pushing again.
func TestFailedInstallIsRetriedWithoutPushing(t *testing.T) {
	h := newDeliveryHost(t, workerExtensions...)
	h.script(deliveryTicket, 1, h.landingSegment(deliveryTicket, "extensions/worker-install-failed.ndjson"))
	runID := h.launchDelivery()
	h.heldAtInstall(h.waitSegments(runID, 1), ledger.WeftLandFailed)

	run := h.served(runID)
	want := decode(t, fixtureBytes(t, "run-handoff.json")).(map[string]any)["run"].(map[string]any)
	// The acknowledgements are stamped by this host's clock.
	for _, r := range []map[string]any{run, want} {
		for _, step := range r["settlement"].(map[string]any)["steps"].([]any) {
			if step := step.(map[string]any); step["acked_at"] == nil {
				t.Fatalf("step = %v", step)
			} else {
				delete(step, "acked_at")
			}
		}
	}
	for _, key := range []string{"settlement", "handoff", "outcome", "phase", "state", "failed", "head", "base"} {
		if !reflect.DeepEqual(run[key], want[key]) {
			t.Errorf("%s = %v\nrun-handoff.json has %v", key, run[key], want[key])
		}
	}

	h.script(deliveryTicket, 2, withAcks(fixtureLines(t, "extensions/worker-reconcile-install.ndjson")))
	h.retryReconcile(runID, "retry")
	if run := h.waitSegments(runID, 2); run.SettlementState != ledger.WeftSettlementLanded || run.ActionRequired.Valid {
		t.Fatalf("retried run = %+v", run)
	}
	if got, want := h.commands(deliveryTicket, 2), ackCommands("install", "mark_done"); !reflect.DeepEqual(got, want) {
		t.Fatalf("the retry was acknowledged %v, want %v", got, want)
	}
	run = h.served(runID)
	if !reflect.DeepEqual(settledSteps(run), ledger.WeftInstallLandSteps) || !reflect.DeepEqual(run["handoff"], want["handoff"]) {
		t.Fatalf("landed run = %v", run)
	}
	if h.repositoryOf("warp")["dispatch"] != "open" || strings.Count(h.argv(), "--extensions install,handoff") != 2 {
		t.Fatalf("repository = %v, argv = %s", h.repositoryOf("warp"), h.argv())
	}
}

// A landing lost behind its push is reconciled by what the reconcile reads of
// the install: absent it is taken, on a ticket already landed alone; done it
// is not taken again; not required it is no step at all.
func TestLostLandingReconcilesItsInstall(t *testing.T) {
	installed := ledger.WeftInstallLandSteps
	for _, tt := range []struct {
		name      string
		reconcile func(t *testing.T) workerLines
		take      []string
		steps     []string
	}{
		{"not done", func(t *testing.T) workerLines {
			return withAcks(fixtureLines(t, "extensions/worker-reconcile-install.ndjson"))
		}, []string{"install", "mark_done"}, installed},
		{"not done under a landed ticket", func(t *testing.T) workerLines {
			return withAcks(fixtureLines(t, "extensions/worker-reconcile-install-landed.ndjson"))
		}, []string{"install"}, installed},
		{"done", func(t *testing.T) workerLines { return installReconcile(t, "done", "not_done", "mark_done") },
			[]string{"mark_done"}, installed},
		{"not required", func(t *testing.T) workerLines { return installReconcile(t, "not_required", "not_done", "mark_done") },
			[]string{"mark_done"}, ledger.WeftLandSteps},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newDeliveryHost(t, workerExtensions...)
			h.script(deliveryTicket, 1, append(through(t, h.landingSegment(deliveryTicket, "extensions/worker-segment.ndjson"),
				"land_step_result", "push"), dieLine))
			h.script(deliveryTicket, 2, tt.reconcile(t))
			runID := h.launchDelivery()
			if run := h.waitSegments(runID, 2); run.SettlementState != ledger.WeftSettlementLanded || run.Segments[1].Failure.Valid {
				t.Fatalf("reconciled run = %+v\n%s", run, h.logs.String())
			}
			if got, want := h.commands(deliveryTicket, 2), ackCommands(tt.take...); !reflect.DeepEqual(got, want) {
				t.Fatalf("the reconcile was acknowledged %v, want %v", got, want)
			}
			if got := settledSteps(h.served(runID)); !reflect.DeepEqual(got, tt.steps) {
				t.Fatalf("steps = %v, want %v", got, tt.steps)
			}
		})
	}
}

// An install whose end is unknown is never taken again: each reconcile holds
// the landing there until it reads what the operator settled.
func TestUnknownInstallWaitsForTheOperator(t *testing.T) {
	h := newDeliveryHost(t, workerExtensions...)
	h.script(deliveryTicket, 1, append(through(t, h.landingSegment(deliveryTicket, "extensions/worker-segment.ndjson"),
		"land_intent", "install"), dieLine))
	h.script(deliveryTicket, 2, fixtureLines(t, "extensions/worker-reconcile-install-unknown.ndjson"))
	runID := h.launchDelivery()
	h.heldAtInstall(h.waitSegments(runID, 2), ledger.WeftLandUnreconciled)
	if got := h.commands(deliveryTicket, 2); got != nil {
		t.Fatalf("the reconcile was acknowledged %v", got)
	}
	if got, want := settledSteps(h.served(runID)), ledger.WeftInstallLandSteps[:3]; !reflect.DeepEqual(got, want) {
		t.Fatalf("steps = %v, want %v", got, want)
	}
	h.script(deliveryTicket, 3, installReconcile(t, "done", "not_done", "mark_done"))
	h.retryReconcile(runID, "settled")
	if run := h.waitSegments(runID, 3); run.SettlementState != ledger.WeftSettlementLanded {
		t.Fatalf("settled run = %+v", run)
	}
}

// A landing that breaks the install's order fails its segment, the step it
// may not take unacknowledged, and is held at the first step still absent.
func TestInstallOutOfOrderIsRefused(t *testing.T) {
	for _, tt := range []struct {
		name  string
		lines func(t *testing.T) workerLines
		log   string
		step  string
	}{
		{"unknown retaken", func(t *testing.T) workerLines {
			return withAcks(fixtureLines(t, "negative/worker-install-retaken-unknown.ndjson"))
		}, "land_intent install, which the reconcile observed unknown", "install"},
		{"mark_done ahead of an owed install", func(t *testing.T) workerLines {
			return installReconcile(t, "not_done", "not_done", "mark_done")
		}, "land_intent mark_done before install was done", "install"},
		{"mark_done ahead of an unknown install", func(t *testing.T) workerLines {
			return installReconcile(t, "unknown", "not_done", "mark_done")
		}, "land_intent mark_done before install was done", "install"},
		{"landed with the install absent", func(t *testing.T) workerLines {
			return installReconcile(t, "not_done", "done")
		}, "landing reported landed with install not done", "install"},
		{"an install not required", func(t *testing.T) workerLines {
			return installReconcile(t, "not_required", "not_done", "install")
		}, "land_intent install, which the reconcile observed not_required", "mark_done"},
		{"no install reported", func(t *testing.T) workerLines {
			return installReconcile(t, "", "not_done", "mark_done")
		}, "observed must report the install exactly when", "mark_done"},
		{"lost with the install absent", func(t *testing.T) workerLines {
			return append(installReconcile(t, "not_done", "done")[:1], dieLine)
		}, "ended without reconciling", "install"},
		{"lost with none required", func(t *testing.T) workerLines {
			return append(installReconcile(t, "not_required", "not_done")[:1], dieLine)
		}, "ended without reconciling", "mark_done"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newDeliveryHost(t, workerExtensions...)
			h.script(deliveryTicket, 1, append(through(t, h.landingSegment(deliveryTicket, "extensions/worker-segment.ndjson"),
				"land_step_result", "push"), dieLine))
			h.script(deliveryTicket, 2, tt.lines(t))
			runID := h.launchDelivery()
			run := h.waitSegments(runID, 2)
			if run.SettlementState != ledger.WeftSettlementNotLanded || run.SettlementReason.String != ledger.WeftLandUnreconciled ||
				run.SettlementStep.String != tt.step || !run.Segments[1].Failure.Valid || run.SettlementCommit.String != deliveryHead {
				t.Fatalf("run = %+v", run)
			}
			if got := h.commands(deliveryTicket, 2); got != nil {
				t.Fatalf("the reconcile was acknowledged %v", got)
			}
			if run.Segments[1].Failure.String == failure.Protocol {
				h.logged(tt.log)
			}
			h.served(runID)
		})
	}
}

// A landing segment that landed the ticket itself takes no install behind it,
// one takes no install ahead of its push, and one that was not asked for the
// step may not name it.
func TestLandingSegmentInstallRefusals(t *testing.T) {
	for _, tt := range []struct {
		name       string
		extensions []string
		lines      func(h *queueHost) workerLines
		acked      []string
		log        string
	}{
		{"behind its own mark_done", workerExtensions, func(h *queueHost) workerLines {
			return h.landingSegment(deliveryTicket, "negative/worker-mark-done-before-install.ndjson")
		}, ledger.WeftLandSteps, "land_intent install after the segment intended mark_done"},
		{"ahead of the push", workerExtensions, func(h *queueHost) workerLines {
			lines := h.landingSegment(deliveryTicket, "extensions/worker-segment.ndjson")
			install := slices.IndexFunc(lines, func(ev map[string]any) bool { return ev["event"] == "land_intent" && ev["step"] == "install" })
			return append(through(h.t, lines, "land_step_result", "fast_forward"), lines[install:]...)
		}, []string{"fast_forward"}, "land_intent install before push was done"},
		{"not asked for", []string{extensionHandoff}, func(h *queueHost) workerLines {
			return h.landingSegment(deliveryTicket, "extensions/worker-segment.ndjson")
		}, []string{"fast_forward", "push"}, "land_intent names the install step from a segment launched without --extensions install"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newDeliveryHost(t, tt.extensions...)
			h.script(deliveryTicket, 1, tt.lines(h))
			h.script(deliveryTicket, 2, workerLines{dieLine})
			runID := h.launchDelivery()
			run := h.waitSegments(runID, 2)
			if run.Segments[0].Failure.String != failure.Protocol || run.SettlementState != ledger.WeftSettlementNotLanded {
				t.Fatalf("run = %+v", run)
			}
			if got, want := h.commands(deliveryTicket, 1), ackCommands(tt.acked...); !reflect.DeepEqual(got, want) {
				t.Fatalf("the segment was acknowledged %v, want %v", got, want)
			}
			h.logged(tt.log)
		})
	}
}

// A handoff is read once, ahead of the finished grade it belongs to, and only
// from a worker asked for one. A refused segment's run never serves one it
// was not asked for.
func TestHandoffOutOfPlaceIsRefused(t *testing.T) {
	segment := func(h *queueHost) (workerLines, int) {
		lines := h.landingSegment(deliveryTicket, "extensions/worker-segment.ndjson")
		return lines, indexOf(lines, "handoff")
	}
	for _, tt := range []struct {
		name       string
		extensions []string
		lines      func(h *queueHost) workerLines
		log        string
	}{
		{"not asked for", []string{extensionInstall}, func(h *queueHost) workerLines {
			return h.landingSegment(deliveryTicket, "negative/worker-handoff-not-asked.ndjson")
		}, "handoff from a segment launched without --extensions handoff"},
		{"twice", workerExtensions, func(h *queueHost) workerLines {
			lines, at := segment(h)
			return splice(lines, at, lines[at])
		}, "handoff twice in one segment"},
		{"after graded", workerExtensions, func(h *queueHost) workerLines {
			lines, at := segment(h)
			lines[at], lines[at+1] = lines[at+1], lines[at]
			return lines
		}, "handoff after graded"},
		{"ahead of another grade", workerExtensions, func(h *queueHost) workerLines {
			lines, at := segment(h)
			lines[at+1]["outcome"] = "failed"
			return lines[:at+2]
		}, "graded failed after a handoff"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newDeliveryHost(t, tt.extensions...)
			h.script(deliveryTicket, 1, tt.lines(h))
			h.script(deliveryTicket, 2, workerLines{dieLine})
			runID := h.launchDelivery()
			if run := h.waitSegments(runID, 2); run.Segments[0].Failure.String != failure.Protocol {
				t.Fatalf("run = %+v", run)
			}
			h.logged(tt.log)
			if _, ok := h.served(runID)["handoff"]; ok {
				t.Fatal("a run with no accepted handoff serves one")
			}
			if tt.name == "not asked for" && !strings.Contains(h.argv(), "--extensions install\n") {
				t.Fatalf("argv = %s", h.argv())
			}
		})
	}
}

// What a lost segment handed over, and what its reconcile read of an install,
// are not the resumed run's: it lands three steps and serves no handoff.
func TestResumeStartsWithoutTheLostSegmentsDelivery(t *testing.T) {
	h := newDeliveryHost(t, workerExtensions...)
	lines := h.landingSegment(deliveryTicket, "extensions/worker-segment.ndjson")
	h.script(deliveryTicket, 1, append(through(t, lines, "handoff", ""), dieLine))
	reconcile := installReconcile(t, "not_done", "not_done")
	reconcile[0]["outcome"] = nil
	reconcile[1]["landing"] = map[string]any{"state": "not_applicable", "step": nil, "reason": nil,
		"detail": "the run was never graded", "branch": nil, "commit": nil}
	h.script(deliveryTicket, 2, reconcile)
	var resume workerLines
	for _, ev := range lines {
		if ev["event"] == nil || ev["event"] == "handoff" || ev["step"] == "install" {
			continue
		}
		ev = maps.Clone(ev)
		if ev["event"] == "hello" {
			ev["resumed"] = ev["worker_run_id"]
		}
		ev["worker_run_id"] = "20261002T101500Z-3d4e5f60"
		resume = append(resume, ev)
	}
	runID := h.launchDelivery()
	run := h.waitSegments(runID, 2)
	if run.Outcome.String != "failed" || run.Handoff == nil {
		t.Fatalf("ungraded run = %+v", run)
	}
	if _, ok := h.served(runID)["handoff"]; ok {
		t.Fatal("a run that did not finish serves a handoff")
	}
	admin := filepath.Join(h.repository("warp"), ".git", "worktrees", slugOf(deliveryTicket))
	for _, dir := range []string{admin, run.Worktree} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(run.Worktree, ".git"), []byte("gitdir: "+admin+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	h.script(deliveryTicket, 3, withAcks(resume))
	h.send(http.MethodPost, "/v2/runs/"+runID+"/resume", "resume", revisionBody(run.Revision)).
		expect(t, http.StatusAccepted, "resume-response.json", "launch-response.json")
	if run = h.waitSegments(runID, 3); run.SettlementState != ledger.WeftSettlementLanded || len(run.Steps) != 3 {
		t.Fatalf("resumed run = %+v\n%s", run, h.logs.String())
	}
	if _, ok := h.served(runID)["handoff"]; ok {
		t.Fatal("the resumed run serves the lost segment's handoff")
	}
}

// Every extensions fixture and run-handoff.json is read by the rules the
// supervisor holds a worker to, and run-handoff.json's document survives being
// read and stored.
func TestExtensionFixturesDecode(t *testing.T) {
	paths, err := eventFixtures(contractDir(t))
	if err != nil {
		t.Fatal(err)
	}
	want, err := filepath.Glob(filepath.Join(contractDir(t), extensionFixtures, "worker-*.ndjson"))
	if err != nil || len(want) == 0 {
		t.Fatalf("extensions fixtures = %v %v", want, err)
	}
	c := &WorkerCheck{}
	for _, path := range want {
		if !slices.Contains(paths, path) {
			t.Errorf("worker-check does not read %s", path)
		}
		c.read(path)
	}
	if len(c.Refused) > 0 || len(c.Unchecked) > 0 || c.Fixtures != len(want) {
		t.Errorf("extensions fixtures: %+v", c)
	}

	bin := filepath.Join(t.TempDir(), "weft-worker")
	version := filepath.Join(contractDir(t), extensionFixtures, "worker-version.json")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n[ \"$*\" = 'version --json --extensions install,handoff' ] || exit 64\ncat '"+version+"'\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	if info := probeWorker(bin); info.Failure != "" || !reflect.DeepEqual(info.extensionArgs(), []string{"--extensions", "install,handoff"}) {
		t.Errorf("probe = %+v", info)
	}

	served := decode(t, fixtureBytes(t, "run-handoff.json")).(map[string]any)["run"].(map[string]any)["handoff"]
	var h handoff
	if err := decodeEvent(mustJSON(t, served), &h, "handoff"); err != nil {
		t.Fatal(err)
	}
	if err := h.check(); err != nil {
		t.Fatal(err)
	}
	if got := decode(t, mustJSON(t, h)); !reflect.DeepEqual(got, served) {
		t.Errorf("handoff = %v\nrun-handoff.json has %v", got, served)
	}
}

// A handoff off the contract's shape is refused by the position that breaks
// it, quoting nothing the worker wrote; the length of a text is no reason.
func TestHandoffShapeRefusals(t *testing.T) {
	const sentinel = "SENTINEL-HANDOFF-TEXT-7c1e"
	read := func(edit func(h map[string]any)) error {
		lines := fixtureLines(t, "extensions/worker-segment.ndjson")
		ev := lines[indexOf(lines, "handoff")]
		edit(ev["handoff"].(map[string]any))
		var event handoffEvent
		if err := decodeEvent(mustJSON(t, ev), &event, "handoff"); err != nil {
			return err
		}
		return event.check()
	}
	first := func(h map[string]any, key string) map[string]any { return h[key].([]any)[0].(map[string]any) }
	if err := read(func(h map[string]any) { first(h, "rulings")["reason"] = strings.Repeat(sentinel, 100) }); err != nil {
		t.Fatalf("a long text: %v", err)
	}
	for _, key := range []string{"candidate", "policy", "acceptance_id", "checks", "review", "rulings", "answers", "deferrals", "failed_test", "picture"} {
		if err := read(func(h map[string]any) { delete(h, key) }); err == nil || err.Error() != "handoff lacks a required field" {
			t.Errorf("no %s: %v", key, err)
		}
		if err := read(func(h map[string]any) { h[key] = nil }); (err == nil) != oneOf(key, "failed_test", "picture") {
			t.Errorf("null %s: %v", key, err)
		}
	}
	for _, tt := range []struct {
		name string
		edit func(h map[string]any)
		want string
	}{
		{"undeclared key", func(h map[string]any) { h[sentinel] = true }, "undeclared key"},
		{"undeclared check key", func(h map[string]any) { first(h, "checks")[sentinel] = true }, "undeclared key"},
		{"undeclared failed test key", func(h map[string]any) { h["failed_test"].(map[string]any)[sentinel] = true }, "undeclared key"},
		{"mistyped policy", func(h map[string]any) { h["policy"] = []any{sentinel} }, "policy has the wrong type"},
		{"candidate without an id", func(h map[string]any) { delete(h["candidate"].(map[string]any), "id") }, "candidate lacks"},
		{"candidate off a commit", func(h map[string]any) { h["candidate"].(map[string]any)["commit"] = sentinel }, "not a commit"},
		{"candidate with no base", func(h map[string]any) { h["candidate"].(map[string]any)["base"] = nil }, "not a commit"},
		{"check kind", func(h map[string]any) { first(h, "checks")["kind"] = sentinel }, "checks[0].kind"},
		{"check status", func(h map[string]any) { first(h, "checks")["status"] = sentinel }, "checks[0].status"},
		{"check criterion", func(h map[string]any) { delete(first(h, "checks"), "criterion") }, "checks[0] lacks"},
		{"review round", func(h map[string]any) { h["review"].(map[string]any)["round"] = nil }, "review lacks"},
		{"lens model", func(h map[string]any) { delete(first(h["review"].(map[string]any), "lenses"), "model") }, "review.lenses[0] lacks"},
		{"lens received null", func(h map[string]any) {
			first(h["review"].(map[string]any), "lenses")["received"] = []any{nil}
		}, "review.lenses[0] lacks"},
		{"ruling finding", func(h map[string]any) { first(h, "rulings")["finding"] = nil }, "rulings[0] lacks"},
		{"answer stage", func(h map[string]any) { delete(first(h, "answers"), "stage") }, "answers[0] lacks"},
		{"deferral ticket", func(h map[string]any) { delete(first(h, "deferrals"), "ticket") }, "deferrals[0] lacks"},
		{"deferral ticket id", func(h map[string]any) { first(h, "deferrals")["ticket"] = sentinel }, "deferrals[0].ticket"},
		{"failed test note", func(h map[string]any) { h["failed_test"].(map[string]any)["note"] = nil }, "failed_test lacks"},
	} {
		if err := read(tt.edit); err == nil || !strings.Contains(err.Error(), tt.want) || strings.Contains(err.Error(), sentinel) {
			t.Errorf("%s: %v, want %q", tt.name, err, tt.want)
		}
	}
	var event handoffEvent
	if err := json.Unmarshal([]byte(`{"event":"handoff"}`), &event); err != nil || event.check() == nil {
		t.Errorf("an event with no handoff was read")
	}
}
