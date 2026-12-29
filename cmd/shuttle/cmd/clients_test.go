package cmd

import (
	"strings"
	"testing"
	"time"

	"shuttle/internal/ledger"
)

func TestClientsListsAndForgets(t *testing.T) {
	shuttleEnv(t)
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
	if out := list("--json"); out != "{\n  \"clients\": []\n}\n" {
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
	wantJSON := `{
  "clients": [
    {
      "device": "device-1",
      "name": "Steve’s\u001b[2J MacBook",
      "platform": "macOS",
      "build": "142",
      "last_seen": "2026-12-28T09:01:00Z"
    },
    {
      "device": "iOS@100.64.0.3",
      "name": "100.64.0.3",
      "platform": "iOS",
      "build": null,
      "last_seen": "2026-12-28T09:00:00Z"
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
