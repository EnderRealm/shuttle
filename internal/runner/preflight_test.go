package runner

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"shuttle/internal/agentdef"
	"shuttle/internal/config"
	"shuttle/internal/export"
	"shuttle/internal/failure"
	"shuttle/internal/ledger"
	"shuttle/internal/observer"
)

// preflightFixture roots under /tmp rather than t.TempDir() or os.TempDir():
// the sandbox preflight checks that srt's mux socket under the run directory
// fits the 103-byte unix socket path limit even against a stand-in srt, and
// macOS's os.TempDir() (49–57 bytes) leaves no room for it.
func preflightFixture(t *testing.T) (Preflight, *agentdef.Definition, string, string) {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "pf-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	calls := filepath.Join(root, "calls")
	claude := filepath.Join(root, "claude")
	script := fmt.Sprintf(`#!/bin/sh
if [ "$1" = --version ]; then exit 0; fi
printf 'model\n' >> '%s'
cat >/dev/null
printf '%%s\n' '{"type":"result","subtype":"success","total_cost_usd":0.001}'
`, calls)
	if err := os.WriteFile(claude, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	srt := filepath.Join(root, "srt")
	if err := os.WriteFile(srt, []byte(`#!/bin/sh
shift 2
if [ "$1" = -c ]; then exit 0; fi
shift
exec "$@"
`), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "reports"), 0700); err != nil {
		t.Fatal(err)
	}
	p := Preflight{Home: root, HomeDir: root, PATH: "/usr/bin:/bin", Config: &config.Config{
		Paths: config.Paths{ClaudeBin: claude, SRTBin: srt}, Anthropic: config.Anthropic{KeychainItem: "model"},
	}, findKey: func(item string) (string, error) {
		if item != "model" && item != "mail" {
			return "", fmt.Errorf("missing keychain item %q", item)
		}
		return "fixture-secret", nil
	}}
	def := &agentdef.Definition{Name: "observer", Manifest: agentdef.Manifest{
		Runtime: agentdef.Runtime{Kind: "claude", Auth: "api_key", Model: "haiku", MaxTurns: 1, MaxBudgetUSD: 0.05, TimeoutSeconds: 60, Tools: []string{"Read"}},
		Sandbox: agentdef.Sandbox{Kind: "srt"},
		Inputs:  []agentdef.Input{{Provider: "prior-reports", Args: map[string]any{"agent": "observer"}}},
		Outputs: agentdef.Outputs{File: &agentdef.FileOutput{Dir: "observer", Max: 1}},
	}}
	return p, def, root, calls
}

func TestPreflightFollowsDeclaredRequirementsBeforeSpend(t *testing.T) {
	ctx := context.Background()
	p, def, dir, calls := preflightFixture(t)
	names, err := p.Check(ctx, def, dir)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.Join(names, ","), "email") {
		t.Fatalf("unrelated checks: %v", names)
	}
	if _, err := os.Stat(calls); !os.IsNotExist(err) {
		t.Fatalf("local checks called model: %v", err)
	}
	tick := &AuthTick{}
	for i := 0; i < 2; i++ {
		if _, err := tick.Check(ctx, p, def, dir); err != nil {
			t.Fatal(err)
		}
	}
	data, err := os.ReadFile(calls)
	if err != nil || string(data) != "model\n" {
		t.Fatalf("calls %q, %v", data, err)
	}
	if _, err := (&AuthTick{}).Check(ctx, p, def, dir); err != nil {
		t.Fatal(err)
	}
	data, _ = os.ReadFile(calls)
	if string(data) != "model\nmodel\n" {
		t.Fatalf("new tick did not recheck: %q", data)
	}
}

// A subscription agent's probe carries the weft OAuth token and no API key,
// and the tick caches each credential's result apart: the api_key agent's pass
// says nothing about the subscription token.
func TestAuthProbeReadsTheCredentialTheAgentsAuthNames(t *testing.T) {
	ctx := context.Background()
	p, def, dir, calls := preflightFixture(t)
	if err := os.WriteFile(p.Config.Paths.ClaudeBin, []byte(fmt.Sprintf(`#!/bin/sh
if [ "$1" = --version ]; then exit 0; fi
printf '%%s|%%s\n' "${CLAUDE_CODE_OAUTH_TOKEN-unset}" "${ANTHROPIC_API_KEY-unset}" >> '%s'
cat >/dev/null
printf '%%s\n' '{"type":"result","subtype":"success","total_cost_usd":0.001}'
`, calls)), 0o700); err != nil {
		t.Fatal(err)
	}
	p.Config.Weft.OAuthKeychainItem = "oauth"
	p.findKey = func(item string) (string, error) {
		switch item {
		case "model":
			return "api-secret", nil
		case "oauth":
			return "oauth-secret", nil
		}
		return "", fmt.Errorf("missing keychain item %q", item)
	}
	subscription := *def
	subscription.Name = "groomer"
	subscription.Manifest.Runtime.Auth = "subscription"

	tick := &AuthTick{}
	for _, d := range []*agentdef.Definition{def, &subscription, &subscription} {
		names, err := tick.Check(ctx, p, d, dir)
		if err != nil {
			t.Fatalf("%s: %v", d.Manifest.Runtime.Auth, err)
		}
		want := "anthropic.keychain_item"
		if d.Manifest.Runtime.Auth == "subscription" {
			want = "weft.oauth_keychain_item"
		}
		if !slices.Contains(names, want) {
			t.Errorf("%s checks = %v, want %s", d.Manifest.Runtime.Auth, names, want)
		}
	}
	data, err := os.ReadFile(calls)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(data), "unset|api-secret\noauth-secret|unset\n"; got != want {
		t.Fatalf("probes saw (oauth|api key)\n%s\nwant\n%s", got, want)
	}
}

func TestPreflightMissingRequirementsNeverProbeAuth(t *testing.T) {
	tests := []struct {
		name   string
		change func(Preflight, *agentdef.Definition)
	}{
		{"claude", func(p Preflight, d *agentdef.Definition) { p.Config.Paths.ClaudeBin = "/missing/claude" }},
		{"srt", func(p Preflight, d *agentdef.Definition) { p.Config.Paths.SRTBin = "/missing/srt" }},
		{"runtime", func(p Preflight, d *agentdef.Definition) { d.Manifest.Runtime.Auth = "oauth" }},
		{"anthropic.keychain_item", func(p Preflight, d *agentdef.Definition) { p.Config.Anthropic.KeychainItem = "missing" }},
		// The fixture's Keychain holds no weft-claude-oauth-token, the default.
		{"weft.oauth_keychain_item", func(p Preflight, d *agentdef.Definition) { d.Manifest.Runtime.Auth = "subscription" }},
		{"input.loom-sessions", func(p Preflight, d *agentdef.Definition) {
			d.Manifest.Inputs = []agentdef.Input{{Provider: "loom-sessions"}}
		}},
		{"input.loom-workreport", func(p Preflight, d *agentdef.Definition) {
			d.Manifest.Inputs = []agentdef.Input{{Provider: "loom-workreport"}}
		}},
		{"input.tk-journal", func(p Preflight, d *agentdef.Definition) {
			d.Manifest.Inputs = []agentdef.Input{{Provider: "tk-journal"}}
		}},
		{"input.tk-tickets", func(p Preflight, d *agentdef.Definition) {
			d.Manifest.Inputs = []agentdef.Input{{Provider: "tk-tickets"}}
		}},
		{"input.git-log", func(p Preflight, d *agentdef.Definition) { d.Manifest.Inputs = []agentdef.Input{{Provider: "git-log"}} }},
		{"input.prior-reports", func(p Preflight, d *agentdef.Definition) { d.Manifest.Inputs[0].Args["agent"] = "../private" }},
		{"output.email", func(p Preflight, d *agentdef.Definition) { d.Manifest.Outputs.Email = &agentdef.EmailOutput{Max: 1} }},
		{"output.file", func(p Preflight, d *agentdef.Definition) { os.Remove(filepath.Join(p.Home, "reports")) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, d, dir, calls := preflightFixture(t)
			tt.change(p, d)
			_, err := (&AuthTick{}).Check(context.Background(), p, d, dir)
			var check *CheckError
			if !errors.As(err, &check) || check.Name != tt.name {
				t.Fatalf("error %v, want %s", err, tt.name)
			}
			if _, err := os.Stat(calls); !os.IsNotExist(err) {
				t.Fatalf("model spent before %s: %v", tt.name, err)
			}
		})
	}
}

func TestUnsafeRunDoesNotRequireOrLaunchSRT(t *testing.T) {
	p, def, dir, calls := preflightFixture(t)
	if err := os.Remove(p.Config.Paths.SRTBin); err != nil {
		t.Fatal(err)
	}
	p.UnsafeNoSandbox = true
	if _, err := (&AuthTick{}).Check(context.Background(), p, def, dir); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(calls)
	if err != nil || string(data) != "model\n" {
		t.Fatalf("direct auth probe calls = %q, %v", data, err)
	}
}

func TestObserverPreflightRefusesLocalOnlyDataBeforeCloudAuth(t *testing.T) {
	p, def, dir, calls := preflightFixture(t)
	def.Manifest.Inputs = nil
	def.Manifest.Observer = &agentdef.Observer{Config: "local"}
	definition := observerDefinition{
		ContractVersion: observerRunVersion, Revision: "r1",
		Identity: observerIdentity("harness", "local"), Questions: []string{},
		Instructions: "Keep local evidence local.",
	}
	definitionPath := filepath.Join(dir, "definition.json")
	if err := writeJSON(definitionPath, definition, 0o600); err != nil {
		t.Fatal(err)
	}
	command := config.Command{Argv: []string{p.Config.Paths.ClaudeBin}, WorkingDir: dir}
	p.Config.Observers = map[string]config.Observer{
		"local": {
			Definition: definitionPath, Collector: command, HeldNotebook: true,
			DataPolicy: "local-only", DenyRead: []string{dir + "-domain-store"},
			MaxModelInputBytes: 4096, TimeoutSeconds: 10,
		},
	}
	_, err := (&AuthTick{}).Check(context.Background(), p, def, dir)
	var check *CheckError
	if !errors.As(err, &check) || check.Name != "observer" || !strings.Contains(err.Error(), "local-only") {
		t.Fatalf("error = %v", err)
	}
	if _, err := os.Stat(calls); !os.IsNotExist(err) {
		t.Fatalf("cloud auth probe ran for local-only observer: %v", err)
	}
}

func TestObserverPreflightValidatesEveryRegistrationsDenyRead(t *testing.T) {
	p, def, dir, calls := preflightFixture(t)
	def.Manifest.Inputs = nil
	def.Manifest.Observer = &agentdef.Observer{Config: "selected"}
	definition := observerDefinition{
		ContractVersion: observerRunVersion, Revision: "r1",
		Identity: observerIdentity("harness", "selected"), Questions: []string{},
		Instructions: "Observe the harness.",
	}
	definitionPath := filepath.Join(dir, "definition.json")
	if err := writeJSON(definitionPath, definition, 0o600); err != nil {
		t.Fatal(err)
	}
	command := config.Command{Argv: []string{p.Config.Paths.ClaudeBin}, WorkingDir: dir}
	registration := func(policy string, denyRead []string) config.Observer {
		return config.Observer{
			Definition: definitionPath, Collector: command, HeldNotebook: true,
			DataPolicy: policy, DenyRead: denyRead,
			MaxModelInputBytes: 4096, TimeoutSeconds: 10,
		}
	}
	for _, test := range []struct {
		name      string
		policy    string
		denyRead  []string
		wantField string
		want      string
	}{
		{name: "relative", policy: "cloud", denyRead: []string{"relative/store"}, wantField: "deny_read[0]", want: "absolute clean path"},
		{name: "unclean", policy: "cloud", denyRead: []string{dir + "-other-store/../store"}, wantField: "deny_read[0]", want: "absolute clean path"},
		{name: "inside run dir", policy: "cloud", denyRead: []string{filepath.Join(dir, "inputs")}, wantField: "deny_read[0]", want: "inside run dir"},
		{name: "local-only omitted", policy: "local-only", denyRead: nil, wantField: "deny_read:", want: "at least one domain store root"},
		{name: "local-only empty", policy: "local-only", denyRead: []string{}, wantField: "deny_read:", want: "at least one domain store root"},
	} {
		t.Run(test.name, func(t *testing.T) {
			p.Config.Observers = map[string]config.Observer{
				"selected":  registration("cloud", []string{dir + "-domain-store"}),
				"unrelated": registration(test.policy, test.denyRead),
			}
			_, err := (&AuthTick{}).Check(context.Background(), p, def, dir)
			var check *CheckError
			if !errors.As(err, &check) || check.Name != "observer" ||
				!strings.Contains(err.Error(), "observers.unrelated."+test.wantField) || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v", err)
			}
			if _, err := os.Stat(calls); !os.IsNotExist(err) {
				t.Fatalf("cloud auth probe ran for invalid observer configuration: %v", err)
			}
		})
	}
}

func observerIdentity(domain, name string) observer.Identity {
	return observer.Identity{Domain: domain, Observer: name}
}

func TestDailyPreflightSchemaConfigAndMail(t *testing.T) {
	p, d, dir, _ := preflightFixture(t)
	p.Config.Paths.LoomHome = dir
	db, err := sql.Open("sqlite", filepath.Join(dir, "summaries.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE schema_meta(key TEXT PRIMARY KEY, value TEXT); INSERT INTO schema_meta VALUES('schema_version','4');
		CREATE TABLE sessions(agent, session_id, project, cwd, cwd_raw, git_remote, start_time,
			turn_count, tool_call_count, error_count, input_tokens, output_tokens, cache_read_tokens);
		CREATE TABLE turns(agent, session_id, idx, user_message);
		CREATE TABLE commits(committed_at, git_remote, cwd, commit_hash, branch, subject)`); err != nil {
		t.Fatal(err)
	}
	p.Config.Paths.LoomBin = p.Config.Paths.ClaudeBin
	p.Config.Paths.TKConfig = filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(p.Config.Paths.TKConfig, []byte("central_root: "+dir+"\nprojects: {}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	d.Manifest.Inputs = nil
	for _, name := range []string{"loom-sessions", "loom-workreport", "tk-journal", "tk-tickets", "git-log"} {
		d.Manifest.Inputs = append(d.Manifest.Inputs, agentdef.Input{Provider: name})
	}
	d.Manifest.Outputs.Email = &agentdef.EmailOutput{Max: 1}
	p.Config.Email = config.Email{Provider: "cloudflare", AccountID: "account", From: "from@example.test", To: []string{"to@example.test"}, KeychainItem: "mail"}
	if _, err := p.Check(context.Background(), d, dir); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE schema_meta SET value='3'`); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Check(context.Background(), d, dir); err == nil || !strings.Contains(err.Error(), "input.loom-sessions") {
		t.Fatalf("schema guard: %v", err)
	}
	if _, err := db.Exec(`UPDATE schema_meta SET value='4'`); err != nil {
		t.Fatal(err)
	}
	p.Config.Email.KeychainItem = "missing-mail"
	if _, err := p.Check(context.Background(), d, dir); err == nil || !strings.Contains(err.Error(), "output.email") {
		t.Fatalf("mail check: %v", err)
	}
	d.Manifest.Outputs.Email.Max = 0
	if _, err := p.Check(context.Background(), d, dir); err != nil {
		t.Fatal(err)
	}
}

// A rejected subscription token pauses its agent as a rejected key does (§7.5),
// whether the CLI retried it or reported it on the assistant line alone, and
// the incident names the rejection.
func TestAuthRejectionUsesExistingPausePolicy(t *testing.T) {
	retried := `{"type":"system","subtype":"api_retry","error":"authentication_failed"}`
	notRetried := `{"type":"assistant","error":"authentication_failed","message":{"role":"assistant","content":[{"type":"text","text":"Invalid API key"}]}}
{"type":"result","subtype":"success","is_error":true,"result":"Invalid API key","total_cost_usd":0}`
	for _, tt := range []struct {
		name, auth, stdout string
	}{
		{"api_key", "api_key", retried},
		{"subscription", "subscription", retried},
		{"api_key without retry", "api_key", notRetried},
		{"subscription without retry", "subscription", notRetried},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p, d, dir, _ := preflightFixture(t)
			if err := os.WriteFile(p.Config.Paths.ClaudeBin, []byte(`#!/bin/sh
if [ "$1" = --version ]; then exit 0; fi
cat >/dev/null
printf '%s\n' '`+tt.stdout+`'
exit 1
`), 0700); err != nil {
				t.Fatal(err)
			}
			d.Manifest.Runtime.Auth = tt.auth
			p.Config.Weft.OAuthKeychainItem = "model"
			_, err := (&AuthTick{}).Check(context.Background(), p, d, dir)
			var check *CheckError
			if !errors.As(err, &check) || check.Class != failure.Auth {
				t.Fatalf("auth: %v", err)
			}
			store, err := ledger.Open(filepath.Join(dir, "runs.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			run, ok, err := store.Claim(d.Name, time.Now(), ledger.TriggerManual)
			if err != nil || !ok {
				t.Fatalf("claim: %v", err)
			}
			if err := store.Fail(run.ID, check.Class, check.Error(), ledger.Result{}); err != nil {
				t.Fatal(err)
			}
			agent, err := store.Agent(d.Name)
			if err != nil {
				t.Fatal(err)
			}
			if !agent.Paused || agent.PausedReason.String != ledger.PauseAuth || agent.FailureStreak != 1 {
				t.Fatalf("agent: %+v", agent)
			}
			incidents, err := store.OpenIncidents()
			if err != nil {
				t.Fatal(err)
			}
			if len(incidents) != 1 || !strings.Contains(incidents[0].Signature, "credential rejected") {
				t.Fatalf("incidents = %+v, want one saying the credential was rejected", incidents)
			}
		})
	}
}

func TestWorkreportAloneRequiresDatabaseBeforeAuth(t *testing.T) {
	p, d, dir, calls := preflightFixture(t)
	p.Config.Paths.LoomHome = dir
	p.Config.Paths.LoomBin = p.Config.Paths.ClaudeBin
	d.Manifest.Inputs = []agentdef.Input{{Provider: "loom-workreport"}}
	_, err := (&AuthTick{}).Check(context.Background(), p, d, dir)
	var check *CheckError
	if !errors.As(err, &check) || check.Name != "input.loom-workreport" {
		t.Fatalf("missing database: %v", err)
	}
	if _, err := os.Stat(calls); !os.IsNotExist(err) {
		t.Fatalf("model call before database check: %v", err)
	}
}

func TestAuthSetupFailureDoesNotPoisonAnotherAgent(t *testing.T) {
	p, d, root, calls := preflightFixture(t)
	first := filepath.Join(root, "first")
	if err := os.MkdirAll(filepath.Join(first, "auth"), 0700); err != nil {
		t.Fatal(err)
	}
	// Block the retained transcript in either layout without touching runtime
	// credentials or the second agent's directory.
	for _, file := range []string{filepath.Join(first, "auth", "transcript.ndjson"), filepath.Join(first, "auth-transcript.ndjson")} {
		if err := os.Mkdir(file, 0700); err != nil {
			t.Fatal(err)
		}
	}
	tick := &AuthTick{}
	if _, err := tick.Check(context.Background(), p, d, first); err == nil {
		t.Fatal("local setup unexpectedly succeeded")
	}
	second := *d
	second.Name = "second"
	if _, err := tick.Check(context.Background(), p, &second, root); err != nil {
		t.Fatalf("valid agent inherited local failure: %v", err)
	}
	data, err := os.ReadFile(calls)
	if err != nil || string(data) != "model\n" {
		t.Fatalf("second agent did not probe: %q/%v", data, err)
	}
}

func TestAuthFitsRunDirectoryAcceptedByPreflight(t *testing.T) {
	p, d, root, _ := preflightFixture(t)
	dir := filepath.Join(root, strings.Repeat("x", 77-len(root)-1))
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Check(context.Background(), d, dir); err != nil {
		t.Fatalf("local check: %v", err)
	}
	if _, err := (&AuthTick{}).Check(context.Background(), p, d, dir); err != nil {
		t.Fatalf("auth rejected an accepted run directory: %v", err)
	}
}

// The export's copy holds every run's directory, so the model may not read it
// any more than it may read the state root: by the configured path and by the
// path it resolves to. Nor the directory under the state root the export
// stages the ledger in, whatever the state root is.
func TestSandboxDeniesTheExportDestination(t *testing.T) {
	ctx := context.Background()
	p, def, dir, _ := preflightFixture(t)
	// A state root of its own, apart from the run directory, as it is in
	// production; the fixture shares one.
	p.Home = t.TempDir()
	if err := os.Mkdir(filepath.Join(p.Home, reportsDir), 0o700); err != nil {
		t.Fatal(err)
	}
	share := t.TempDir()
	link := filepath.Join(t.TempDir(), "share")
	if err := os.Symlink(share, link); err != nil {
		t.Fatal(err)
	}
	resolved, err := filepath.EvalSymlinks(link)
	if err != nil {
		t.Fatal(err)
	}
	p.Config.Export.Destination = link
	if _, err := p.Check(ctx, def, dir); err != nil {
		t.Fatal(err)
	}
	profile, err := os.ReadFile(filepath.Join(dir, "srt.json"))
	if err != nil {
		t.Fatal(err)
	}
	var parsed struct {
		Filesystem struct {
			DenyRead []string `json:"denyRead"`
		} `json:"filesystem"`
	}
	if err := json.Unmarshal(profile, &parsed); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{link, resolved, filepath.Join(p.Home, export.StagingDir)} {
		if !slices.Contains(parsed.Filesystem.DenyRead, want) {
			t.Errorf("denyRead = %v, want %s", parsed.Filesystem.DenyRead, want)
		}
	}
}
