package cmd

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"shuttle/internal/config"
	"shuttle/internal/launchd"
	"shuttle/internal/ledger"
	"shuttle/internal/runner"
)

// dailyManifest is the smallest §4.1-valid agent.json. These tests only need it
// to load; agentdef's own tests cover the schema.
const dailyManifest = `{
  "name": "daily",
  "runtime": {
    "kind": "claude",
    "auth": "api_key",
    "model": "sonnet",
    "max_turns": 1,
    "max_budget_usd": 0.5,
    "timeout_seconds": 60,
    "tools": ["Read"]
  },
  "triggers": [
    { "kind": "cron", "expression": "30 4 * * *", "timezone": "America/Los_Angeles" }
  ],
  "sandbox": { "kind": "srt", "allowed_domains": [] }
}`

// shuttleEnv points this process at a temp state root and a temp agents dir,
// the two overrides §13's launchd plist carries, and returns the agents dir.
// status reads a processless daemon rather than the real launchd job.
func shuttleEnv(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	agents := t.TempDir()
	t.Setenv("SHUTTLE_HOME", home)
	t.Setenv("SHUTTLE_AGENTS_DIR", agents)
	original := statusProcess
	statusProcess = func(string) (launchd.Process, bool, error) { return launchd.Process{}, false, nil }
	t.Cleanup(func() { statusProcess = original })
	return agents
}

func writeAgentDir(t *testing.T, agents, name, manifest string) {
	t.Helper()
	dir := filepath.Join(agents, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "agent.json"), []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "AGENT.md"), []byte("body\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func writeConfig(t *testing.T, body string) {
	t.Helper()
	home := os.Getenv("SHUTTLE_HOME")
	if err := os.WriteFile(filepath.Join(home, "config.json"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestNewSchedulerWithoutConfig(t *testing.T) {
	agents := shuttleEnv(t)
	writeAgentDir(t, agents, "daily", dailyManifest)
	// A checkout before `shuttle install` has written config.json: agents_dir
	// has its own default and the limits are simply unset.
	store, err := openLedger()
	if err != nil {
		t.Fatalf("open ledger: %v", err)
	}
	defer store.Close()
	var logs bytes.Buffer
	sched, err := newScheduler(store, log.New(&logs, "", 0))
	if err != nil {
		t.Fatalf("newScheduler: %v", err)
	}
	if len(sched.Defs) != 1 || sched.Defs[0].Name != "daily" {
		t.Fatalf("defs = %v, want the one agent", sched.Defs)
	}
	if sched.Loc != time.Local {
		t.Fatalf("zone = %v, want the host zone", sched.Loc)
	}
	if sched.MaxRunsPerDay != 0 || sched.MaxSpendUSD != 0 {
		t.Fatalf("limits = (%d, %v), want them unset", sched.MaxRunsPerDay, sched.MaxSpendUSD)
	}
	if logs.Len() != 0 {
		t.Fatalf("newScheduler logged over a clean load:\n%s", logs.String())
	}
}

func TestNewSchedulerRejectsABadConfigTimezone(t *testing.T) {
	shuttleEnv(t)
	// The zone is the day boundary the daily limits are measured from, so an
	// unresolvable one is fatal rather than silently the host's.
	writeConfig(t, `{"timezone": "Mars/Olympus"}`)
	store, err := openLedger()
	if err != nil {
		t.Fatalf("open ledger: %v", err)
	}
	defer store.Close()
	_, err = newScheduler(store, log.New(&bytes.Buffer{}, "", 0))
	if err == nil || !strings.Contains(err.Error(), "config timezone") {
		t.Fatalf("err = %v, want one naming the config timezone", err)
	}
}

func TestNewSchedulerCarriesConfigAndReportsABrokenDefinition(t *testing.T) {
	agents := shuttleEnv(t)
	writeConfig(t, `{"timezone": "America/Los_Angeles",
		"limits": {"daily_runs_per_agent": 3, "daily_spend_usd": 5}}`)
	writeAgentDir(t, agents, "daily", dailyManifest)
	writeAgentDir(t, agents, "broken", `{"name": "broken"`)
	store, err := openLedger()
	if err != nil {
		t.Fatalf("open ledger: %v", err)
	}
	defer store.Close()
	var logs bytes.Buffer
	sched, err := newScheduler(store, log.New(&logs, "", 0))
	// One broken manifest must not stop the estate: it is reported and the
	// agents that did load still run.
	if err != nil {
		t.Fatalf("newScheduler: %v", err)
	}
	if len(sched.Defs) != 1 || sched.Defs[0].Name != "daily" {
		t.Fatalf("defs = %v, want only the agent that loaded", sched.Defs)
	}
	if !strings.Contains(logs.String(), "broken") {
		t.Fatalf("newScheduler logged %q, want the broken definition named", logs.String())
	}
	if sched.MaxRunsPerDay != 3 || sched.MaxSpendUSD != 5 {
		t.Fatalf("limits = (%d, %v), want (3, 5) from config.json", sched.MaxRunsPerDay, sched.MaxSpendUSD)
	}
	if sched.Loc.String() != "America/Los_Angeles" {
		t.Fatalf("zone = %v, want the configured one", sched.Loc)
	}
}

func TestDaemonReapsBeforePipelineConstructionCanFail(t *testing.T) {
	agents := shuttleEnv(t)
	writeAgentDir(t, agents, "daily", dailyManifest)
	store, err := openLedger()
	if err != nil {
		t.Fatal(err)
	}
	run, ok, err := store.Claim("daily", time.Now().Add(-time.Hour), ledger.TriggerCron)
	if err != nil || !ok {
		t.Fatalf("claim = (%t, %v)", ok, err)
	}
	store.Close()

	original := buildPipeline
	buildPipeline = func(*ledger.Store, *log.Logger) (claimedPipeline, error) {
		return nil, fmt.Errorf("pipeline configuration failed")
	}
	t.Cleanup(func() { buildPipeline = original })
	var logs bytes.Buffer
	daemonCmd.SetErr(&logs)
	t.Cleanup(func() { daemonCmd.SetErr(nil) })
	if err := daemonCmd.RunE(daemonCmd, nil); err == nil || !strings.Contains(err.Error(), "pipeline configuration failed") {
		t.Fatalf("daemon error = %v", err)
	}

	store, err = openLedger()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	got, err := store.Get(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != ledger.StatusUnknown {
		t.Fatalf("status = %s, want restart reconciliation before the pipeline failure", got.Status)
	}
}

func TestDaemonReapsInFlightRunsBeforeTheFirstTick(t *testing.T) {
	// The pass only signals a pid whose identity it can read from the kernel
	// (kern.proc.pid, kern.procargs2, kern.proc.pgrp), which is darwin only;
	// everywhere else the lookups establish nothing, so it kills nothing and
	// leaves the row in flight. This one runs at the production grace period,
	// since the daemon owns it.
	if runtime.GOOS != "darwin" {
		t.Skip("process identity is readable on darwin only")
	}
	agents := shuttleEnv(t)
	writeAgentDir(t, agents, "daily", dailyManifest)
	var scheduled bool
	stubPipeline(t, func(run *ledger.Run, opts runner.Options) {
		scheduled = run.TriggerKind == ledger.TriggerCron && opts.Auth != nil
	})
	// A run the previous daemon left behind: the row is running and its
	// process is alive, in its own group as the runtime launches one and
	// carrying --settings <run_dir>/settings.json as the runtime puts it there
	// (§7.4), which is what the pass identifies it by. The script is more than one
	// command so the shell does not exec over itself and drop that argv.
	runDir := t.TempDir()
	claimedAt := time.Now()
	settings := filepath.Join(runDir, "settings.json")
	child := exec.Command("sh", "-c", "sleep 300 & wait", "sh", "--settings", settings)
	child.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := child.Start(); err != nil {
		t.Fatalf("start sleep: %v", err)
	}
	pid := child.Process.Pid
	// Captured before the reaping goroutine can free the pid: once the pass
	// kills this process the pid is available again, so cleanup has to recheck
	// the identity the leader started with rather than that something is alive
	// on that pid.
	start, startErr := procStart(pid)
	// Reaped in the background: the real target is an orphan reaped by init,
	// while this one is this process's own child and would stay a zombie.
	go child.Wait()
	// The whole group, or a descendant that ignored the pass's SIGTERM, outlives
	// the test — but only while the leader this test started still holds the pid.
	defer func() {
		if startErr != nil {
			t.Logf("start time of pid %d is unreadable (%v); killing nothing", pid, startErr)
			return
		}
		if now, err := procStart(pid); err == nil && now.Equal(start) {
			syscall.Kill(-pid, syscall.SIGKILL)
		}
	}()
	// Start returned after the fork, and the pass identifies a run by the argv
	// the exec has still to publish. A pid caught in that window answers with the
	// argument space it inherited from this test binary, which does not carry the
	// settings pair, so the pass establishes it as foreign and closes the row
	// unsignalled — not the outcome under test. Waited for after the cleanup
	// above is installed, so giving up here still leaves the group something to
	// reap it. The window this deliberately leaves open is the one the test is
	// for: the shell forks its own `sleep` child later still.
	argvBy := time.Now().Add(5 * time.Second)
	for !procArgvCarries(pid, settings) {
		if time.Now().After(argvBy) {
			t.Fatalf("the argv of pid %d never carried %s", pid, settings)
		}
		time.Sleep(5 * time.Millisecond)
	}

	store, err := openLedger()
	if err != nil {
		t.Fatalf("open ledger: %v", err)
	}
	// Stamped from before the launch, as production's is: the pass only
	// establishes a process that started after the run was claimed.
	store.SetClock(func() time.Time { return claimedAt })
	// A slot in the past, so the tick after the pass has one to fire.
	run, ok, err := store.Claim("daily", time.Now().Add(-48*time.Hour), ledger.TriggerCron)
	if err != nil || !ok {
		t.Fatalf("claim = (%t, %v), want the row", ok, err)
	}
	if err := store.MarkRunning(run.ID, pid, runDir); err != nil {
		t.Fatalf("mark running: %v", err)
	}
	store.Close()

	var logs bytes.Buffer
	daemonCmd.SetErr(&logs)
	t.Cleanup(func() {
		daemonCmd.SetErr(nil)
		daemonCmd.SetContext(context.Background())
	})
	// Cancelled up front: the loop runs one tick and returns on ctx.Done.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	daemonCmd.SetContext(ctx)
	if err := daemonCmd.RunE(daemonCmd, nil); err != nil {
		t.Fatalf("daemon: %v", err)
	}
	if !scheduled {
		t.Fatal("the scheduled claim did not execute through the shared pipeline with its tick auth scope")
	}

	reaped := strings.Index(logs.String(), fmt.Sprintf("restart: run=%s agent=daily pid=%d action=killed", run.ID, pid))
	ticked := strings.Index(logs.String(), "agent=daily slot=")
	if reaped < 0 || ticked < 0 || reaped > ticked {
		t.Fatalf("want the run reaped before the first tick, log:\n%s", logs.String())
	}
	// The tick claimed rather than skipping on overlap, which is the point of
	// the pass running first: the stale row is no longer in flight.
	if !strings.Contains(logs.String(), "action=claim run=") {
		t.Fatalf("the first tick did not claim, log:\n%s", logs.String())
	}
	// Polled: the killed process can still be an unreaped zombie for a moment
	// after the signal.
	deadline := time.Now().Add(5 * time.Second)
	for syscall.Kill(pid, 0) == nil {
		if time.Now().After(deadline) {
			t.Fatalf("pid %d survived the restart pass", pid)
		}
		time.Sleep(20 * time.Millisecond)
	}

	store, err = openLedger()
	if err != nil {
		t.Fatalf("reopen ledger: %v", err)
	}
	defer store.Close()
	got, err := store.Get(run.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status != ledger.StatusUnknown {
		t.Fatalf("status = %s, want %s", got.Status, ledger.StatusUnknown)
	}
	// The daemon never resumed it, and the run it claimed on the tick has no
	// runner behind it yet (§7), so the only row left in flight is that one.
	rows, err := store.InFlight()
	if err != nil {
		t.Fatalf("in flight: %v", err)
	}
	for _, row := range rows {
		if row.ID == run.ID {
			t.Fatalf("run %s is in flight again after the pass", run.ID)
		}
	}
}

// A door that cannot take its socket ends the start before the weft restart
// pass touches the queue, as a weft address that cannot be bound does;
// otherwise every launchd retry of the failing start repeats that pass.
func TestDaemonDoorBindFailsBeforeWeftRestart(t *testing.T) {
	shuttleEnv(t)
	home := os.Getenv("SHUTTLE_HOME")
	token := weftToken
	t.Cleanup(func() { weftToken = token })
	weftToken = func(*config.Config) (string, error) { return "token", nil }
	// os.TempDir() rather than t.TempDir(): the socket path has to fit the
	// 104-byte sun_path limit.
	root, err := os.MkdirTemp("", "door-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	socket := filepath.Join(root, "observer", "door.sock")
	t.Setenv(config.EnvObserverSocket, socket)
	definition := filepath.Join(home, "definition.json")
	if err := os.WriteFile(definition, []byte(`{
  "contract_version": "observer-run/v1",
  "revision": "door-r1",
  "identity": {"domain": "harness", "observer": "shuttle"},
  "questions": [],
  "instructions": "Report only what the retained evidence supports."
}`), 0o600); err != nil {
		t.Fatal(err)
	}
	// nobody stands in for an agent user: an account outside admin and staff
	// that is not the operator, which is all the loader checks.
	writeConfig(t, fmt.Sprintf(`{
  "paths": {"tk_config": %q},
  "weft": {"listen": "127.0.0.1:0", "worker_bin": %q, "weft_root": %q, "segment_timeout_seconds": 60, "agent_users": ["nobody"]},
  "observers": {"fixture": {"definition": %q, "held_notebook": true}}
}`, filepath.Join(t.TempDir(), "config.yaml"), fakeWorker(t, "exit 1"), filepath.Join(t.TempDir(), "weft"), definition))

	// An open terminal session is what the restart pass's first step
	// interrupts (weft-service/v2 §12 step 3).
	store, err := openLedger()
	if err != nil {
		t.Fatal(err)
	}
	var terminal *ledger.WeftTerminal
	if err := store.WeftTx(func(tx *ledger.WeftTx) error {
		terminal, err = tx.OpenTerminal(ledger.WeftTerminalOpen{Kind: "shell", TargetKind: ledger.WeftTargetFolder,
			TargetID: "h-1", Path: "/tmp", Cols: 80, Rows: 24})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	store.Close()
	state := func() string {
		t.Helper()
		store, err := openLedger()
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		got, err := store.WeftTerminal(terminal.ID)
		if err != nil {
			t.Fatal(err)
		}
		return got.State
	}

	logs := &syncBuffer{}
	daemonCmd.SetErr(logs)
	t.Cleanup(func() {
		daemonCmd.SetErr(nil)
		daemonCmd.SetContext(context.Background())
	})
	// Another daemon serving the door is what holds its socket.
	if err := os.MkdirAll(filepath.Dir(socket), 0o750); err != nil {
		t.Fatal(err)
	}
	held, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	daemonCmd.SetContext(context.Background())
	if err := daemonCmd.RunE(daemonCmd, nil); err == nil || !strings.Contains(err.Error(), "already served") {
		t.Fatalf("daemon error = %v, want the door's socket already served\n%s", err, logs.String())
	}
	if got := state(); got != ledger.WeftTerminalStarting {
		t.Fatalf("terminal is %s after the failed start, want %s untouched\n%s", got, ledger.WeftTerminalStarting, logs.String())
	}
	held.Close()

	// Cancelled up front: the loop runs one tick and returns on ctx.Done.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	daemonCmd.SetContext(ctx)
	if err := daemonCmd.RunE(daemonCmd, nil); err != nil {
		t.Fatalf("daemon: %v\n%s", err, logs.String())
	}
	if got := state(); got != ledger.WeftTerminalInterrupted {
		t.Fatalf("terminal is %s after the start, want %s\n%s", got, ledger.WeftTerminalInterrupted, logs.String())
	}
	if n := strings.Count(logs.String(), "terminal "+terminal.ID+" pid=0 action="); n != 1 {
		t.Fatalf("the restart pass interrupted the terminal %d times, want once\n%s", n, logs.String())
	}
}
