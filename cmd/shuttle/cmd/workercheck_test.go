package cmd

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"shuttle/internal/weftfixtures"
)

// runWorkerCheck drives `shuttle worker-check` under an empty state root,
// which it must leave empty: the check writes no ledger.
func runWorkerCheck(t *testing.T, args ...string) (string, error) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("SHUTTLE_HOME", home)
	var out bytes.Buffer
	rootCmd.SetOut(&out)
	rootCmd.SetArgs(append([]string{"worker-check"}, args...))
	defer func() {
		rootCmd.SetOut(nil)
		rootCmd.SetArgs(nil)
	}()
	err := rootCmd.Execute()
	left, readErr := os.ReadDir(home)
	if readErr != nil || len(left) != 0 {
		t.Fatalf("worker-check left %v in the state root (%v)", left, readErr)
	}
	return out.String(), err
}

// versionWorker is a worker whose version document is weft's fixture with old
// replaced by new.
func versionWorker(t *testing.T, old, new string) string {
	t.Helper()
	doc, err := os.ReadFile(filepath.Join(weftfixtures.Dir(t, "."), "worker-version.json"))
	if err != nil {
		t.Fatal(err)
	}
	edited := strings.Replace(string(doc), old, new, 1)
	if old != new && edited == string(doc) {
		t.Fatalf("worker-version.json has no %s", old)
	}
	path := filepath.Join(t.TempDir(), "version.json")
	if err := os.WriteFile(path, []byte(edited), 0o644); err != nil {
		t.Fatal(err)
	}
	return fakeWorker(t, "[ \"$*\" = 'version --json' ] || exit 64\ncat '"+path+"'")
}

// editedSegment is a copy of weft's worker-segment.ndjson with old replaced by
// new on line, counted from 1.
func editedSegment(t *testing.T, line int, old, new string) string {
	t.Helper()
	doc, err := os.ReadFile(filepath.Join(weftfixtures.Dir(t, "."), "worker-segment.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(doc), "\n")
	edited := strings.Replace(lines[line-1], old, new, 1)
	if edited == lines[line-1] {
		t.Fatalf("worker-segment.ndjson:%d has no %s", line, old)
	}
	lines[line-1] = edited
	return writeFixture(t, "worker-segment.ndjson", strings.Join(lines, "\n"))
}

func writeFixture(t *testing.T, name, doc string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(doc), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func wantWorkerCheck(t *testing.T, err error, code int, want ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("worker-check exited 0, want %d", code)
	}
	if got := exitCode(err); got != code {
		t.Fatalf("worker-check exited %d, want %d: %v", got, code, err)
	}
	for _, text := range want {
		if !strings.Contains(err.Error(), text) {
			t.Errorf("worker-check said %q, want %q in it", err, text)
		}
	}
}

func TestWorkerCheckAcceptsReadableWorker(t *testing.T) {
	fixtures := weftfixtures.Dir(t, ".")
	single, err := filepath.Glob(filepath.Join(fixtures, "worker-parked*.json"))
	if err != nil || len(single) == 0 {
		t.Fatalf("parked fixtures = %v, %v", single, err)
	}
	args := append([]string{versionWorker(t, "", ""), fixtures,
		// A caller's glob reaches the host's own commands, which are no event.
		filepath.Join(fixtures, "worker-commands.ndjson"),
		filepath.Join(fixtures, "worker-hello-trial.json"),
		filepath.Join(fixtures, "worker-stale-base.json"),
		filepath.Join(fixtures, "worker-maintained-archive.json"),
		filepath.Join(fixtures, "worker-maintained-cleanup.json"),
	}, single...)
	out, err := runWorkerCheck(t, args...)
	if err != nil {
		t.Fatalf("worker-check: exit %d: %v", exitCode(err), err)
	}
	if !strings.Contains(out, "weft-worker 0.2.0 (weft@dev) is readable: ") {
		t.Fatalf("worker-check printed %q", out)
	}
}

// Build 187's break was a key on the completed verify stage; 1ecc88f's was a
// stage state. Every refused event is reported, not the first alone.
func TestWorkerCheckRefusesUndeclaredEventKey(t *testing.T) {
	worker := versionWorker(t, "", "")
	const verifyDone = 15
	key := editedSegment(t, verifyDone, `"verification":`, `"lenses":[],"verification":`)
	state := editedSegment(t, 2, `"state":"running"`, `"state":"warming"`)
	_, err := runWorkerCheck(t, worker, key, state)
	wantWorkerCheck(t, err, exitWorkerIncompatible,
		key+`:15: event "stage": stage carries an undeclared key`,
		state+`:2: event "stage": invalid stage transition`)
	if lines := strings.Split(err.Error(), "\n"); len(lines) != 2 {
		t.Fatalf("worker-check refused %q, want the two edited events alone", lines)
	}
}

// A directory's extensions subdirectory is read with it, its handoff held to
// the contract's shape.
func TestWorkerCheckReadsExtensionFixtures(t *testing.T) {
	doc, err := os.ReadFile(filepath.Join(weftfixtures.Dir(t, "."), "extensions", "worker-segment.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	edited := strings.Replace(string(doc), `"kind":"suite"`, `"kind":"other"`, 1)
	if edited == string(doc) {
		t.Fatal("extensions/worker-segment.ndjson has no suite check")
	}
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "extensions"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "extensions", "worker-segment.ndjson"), []byte(edited), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = runWorkerCheck(t, versionWorker(t, "", ""), dir)
	wantWorkerCheck(t, err, exitWorkerIncompatible, "handoff checks[0].kind is not one the contract declares")
}

func TestWorkerCheckRefusesUnknownCapability(t *testing.T) {
	fixtures := weftfixtures.Dir(t, ".")
	for _, tt := range []struct{ name, old, new, want string }{
		{"capability", `"segment"`, `"segment","teleport"`, "capabilities names an undeclared"},
		{"contract", `"weft-worker/v2"
  ]`, `"weft-worker/v2","weft-worker/v3"]`, "contracts names one this host does not speak"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := runWorkerCheck(t, versionWorker(t, tt.old, tt.new), fixtures)
			wantWorkerCheck(t, err, exitWorkerIncompatible, tt.want)
		})
	}
	t.Run("no v2", func(t *testing.T) {
		_, err := runWorkerCheck(t, versionWorker(t, `"weft-remote/v1",
    "weft-worker/v2"`, `"weft-remote/v1"`), fixtures)
		wantWorkerCheck(t, err, exitWorkerIncompatible, "does not speak weft-worker/v2")
	})
	t.Run("v1 worker", func(t *testing.T) {
		_, err := runWorkerCheck(t, fakeWorker(t, "exit 64"), fixtures)
		wantWorkerCheck(t, err, exitWorkerIncompatible, "exited 64")
	})
}

func TestWorkerCheckCouldNotRun(t *testing.T) {
	fixtures := weftfixtures.Dir(t, ".")
	worker := versionWorker(t, "", "")
	missing := filepath.Join(t.TempDir(), "absent")
	empty := writeFixture(t, "worker-segment.ndjson", "")
	for _, tt := range []struct {
		name string
		args []string
		want string
	}{
		{"missing worker", []string{missing, fixtures}, "could not start"},
		{"killed worker", []string{fakeWorker(t, "kill -9 $$"), fixtures}, "did not exit cleanly"},
		{"missing fixture", []string{worker, fixtures, missing}, missing},
		{"empty fixture", []string{worker, empty}, empty + ": holds no worker events"},
		{"directory without events", []string{worker, t.TempDir()}, "holds no worker-*.ndjson"},
		{"commands alone", []string{worker, filepath.Join(fixtures, "worker-commands.ndjson")}, "holds worker events"},
		{"no fixtures", []string{worker}, "requires at least 2 arg"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := runWorkerCheck(t, tt.args...)
			wantWorkerCheck(t, err, 1, tt.want)
		})
	}
	t.Run("incompatible besides", func(t *testing.T) {
		_, err := runWorkerCheck(t, worker, missing, editedSegment(t, 2, `"state":"running"`, `"state":"warming"`))
		wantWorkerCheck(t, err, exitWorkerIncompatible, "not checked: ", "invalid stage transition")
	})
}
