package cmd

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"shuttle/internal/ledger"
	"shuttle/internal/version"
	tracked "shuttle/release"
)

// trackedManifest puts a fixed manifest in place of release/manifest.json, so
// that raising the tracked minimum changes no expectation here.
func trackedManifest(t *testing.T) {
	t.Helper()
	original := tracked.Manifest
	t.Cleanup(func() { tracked.Manifest = original })
	tracked.Manifest = []byte(`{"min_worker_version":"0.2.0"}`)
}

func TestClientsListsAndForgets(t *testing.T) {
	shuttleEnv(t)
	trackedManifest(t)
	weftConfig(t, fakeWorker(t, `echo '`+workerVersionDoc+`'`))
	// pflag keeps a parsed value across in-process executions.
	t.Cleanup(func() { clientsJSON = false })
	list := func(args ...string) string {
		t.Helper()
		clientsJSON = false
		out, err := execStdout(t, append([]string{"clients"}, args...)...)
		if err != nil {
			t.Fatalf("clients %v: %v", args, err)
		}
		return out
	}
	if out := list(); out != "" {
		t.Fatalf("clients of a new host = %q, want none", out)
	}
	if out := list("--json"); !strings.HasSuffix(out, "  \"clients\": []\n}\n") {
		t.Fatalf("clients --json of a new host = %q, want an empty list", out)
	}

	store, err := openLedger()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	now := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
	store.SetClock(func() time.Time { return now })
	for _, report := range []ledger.WeftClientReport{
		{Name: "100.64.0.3", Platform: "iOS", IP: "100.64.0.3"},
		{Device: "device-1", Name: "Steve’s\x1b[2J MacBook", Platform: "macOS", Build: "142", IP: "100.64.0.2"},
	} {
		if err := store.RecordWeftClient(report); err != nil {
			t.Fatal(err)
		}
		now = now.Add(time.Minute)
	}

	want := `Steve’s\x1b[2J MacBook  macOS  build 142      last seen 2026-12-28T09:01:00Z  device-1` + "\n" +
		`100.64.0.3              iOS    build unknown  last seen 2026-12-28T09:00:00Z  iOS@100.64.0.3` + "\n"
	if out := list(); out != want {
		t.Fatalf("clients =\n%swant\n%s", out, want)
	}
	// This build is a dev one, so it knows no minimum for clients.
	wantJSON := `{
  "host": {
    "build": "` + version.String() + `",
    "min_client_build": null,
    "min_worker_version": "0.2.0"
  },
  "waiting": null,
  "worker": {
    "version": "weft-worker 0.2.0 (weft@237566d)\u001b[2J",
    "error": null,
    "host": {
      "compatible": true,
      "needs": "0.2.0"
    },
    "waiting": null
  },
  "clients": [
    {
      "device": "device-1",
      "name": "Steve’s\u001b[2J MacBook",
      "platform": "macOS",
      "build": "142",
      "last_seen": "2026-12-28T09:01:00Z",
      "host": {
        "compatible": null,
        "needs": null
      },
      "waiting": null
    },
    {
      "device": "iOS@100.64.0.3",
      "name": "100.64.0.3",
      "platform": "iOS",
      "build": null,
      "last_seen": "2026-12-28T09:00:00Z",
      "host": {
        "compatible": null,
        "needs": null
      },
      "waiting": null
    }
  ]
}
`
	if out := list("--json"); out != wantJSON {
		t.Fatalf("clients --json =\n%swant\n%s", out, wantJSON)
	}

	if out, err := execStdout(t, "clients", "forget", "iOS@100.64.0.3"); err != nil || out != "" {
		t.Fatalf("forget = %q, %v", out, err)
	}
	if out := list(); strings.Contains(out, "iOS") || !strings.Contains(out, "device-1") {
		t.Fatalf("clients after forget =\n%s", out)
	}
	if _, err := execStdout(t, "clients", "forget", "iOS@100.64.0.3"); err == nil || !strings.Contains(err.Error(), "not listed") {
		t.Fatalf("forget of a device not listed = %v, want an error", err)
	}
}

func TestClientsJSONHoldsEachToTheHostAndAWaitingRelease(t *testing.T) {
	shuttleEnv(t)
	trackedManifest(t)
	current, minimum := version.Current, version.MinClientBuild
	t.Cleanup(func() { clientsJSON, version.Current, version.MinClientBuild = false, current, minimum })
	version.Current, version.MinClientBuild = "v1.0.0", "140"
	weftConfig(t, fakeWorker(t, `echo '`+workerVersionDoc+`'`))
	store, err := openLedger()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for _, report := range []ledger.WeftClientReport{
		{Device: "new", Build: "200"}, {Device: "old", Build: "142"}, {Device: "older", Build: "99"}, {Device: "unknown"},
	} {
		if err := store.RecordWeftClient(report); err != nil {
			t.Fatal(err)
		}
	}
	// read is every verdict as "<compatible> <needs>", the host's then the
	// waiting release's.
	read := func() map[string][2]string {
		t.Helper()
		out, err := execStdout(t, "clients", "--json")
		if err != nil {
			t.Fatal(err)
		}
		type verdict struct{ Compatible, Needs any }
		type entry struct {
			Device        string
			Error         any
			Host, Waiting *verdict
		}
		var doc struct {
			Worker  entry
			Clients []entry
		}
		if err := json.Unmarshal([]byte(out), &doc); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		say := func(v *verdict) string {
			if v == nil {
				return "none"
			}
			return fmt.Sprint(v.Compatible, " ", v.Needs)
		}
		got := map[string][2]string{"worker error": {fmt.Sprint(doc.Worker.Error)}}
		for _, e := range append(doc.Clients, doc.Worker) {
			got[e.Device] = [2]string{say(e.Host), say(e.Waiting)}
		}
		return got
	}
	want := func(when string, want map[string][2]string) {
		t.Helper()
		got := read()
		for device, verdicts := range want {
			if got[device] != verdicts {
				t.Errorf("%s: %q = %q, want %q", when, device, got[device], verdicts)
			}
		}
	}

	needs := int64(200)
	if err := store.RecordWaitingRelease(ledger.WaitingRelease{Release: "v1.1.0", MinClientBuild: &needs, MinWorkerVersion: "0.3.0"}); err != nil {
		t.Fatal(err)
	}
	want("a waiting release", map[string][2]string{
		"new": {"true 140", "true 200"}, "old": {"true 140", "false 200"},
		"older": {"false 140", "false 200"}, "unknown": {"false 140", "false 200"},
		"": {"true 0.2.0", "false 0.3.0"}, "worker error": {"<nil>"},
	})

	if err := store.RecordWaitingRelease(ledger.WaitingRelease{Release: "v1.1.0", MinWorkerVersion: "0.2.0"}); err != nil {
		t.Fatal(err)
	}
	want("one with no client minimum", map[string][2]string{
		"old": {"true 140", "<nil> <nil>"}, "": {"true 0.2.0", "true 0.2.0"},
	})

	version.Current = "v1.1.0"
	want("the release already running", map[string][2]string{"old": {"true 140", "none"}, "": {"true 0.2.0", "none"}})

	weftConfig(t, fakeWorker(t, `exit 64`))
	want("a worker that will not probe", map[string][2]string{"": {"false 0.2.0", "none"}, "worker error": {"exited 64"}})

	version.MinClientBuild = "14x"
	if _, err := execStdout(t, "clients", "--json"); err == nil || !strings.Contains(err.Error(), `"14x"`) {
		t.Fatalf("clients --json of a malformed stamp = %v, want an error naming it", err)
	}
}
