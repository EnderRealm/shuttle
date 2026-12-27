package claude

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// The runtime.auth values a launch speaks (§7.4). Both run the same argv and
// settings document; they differ only in the one credential variable the
// environment carries.
const (
	AuthAPIKey       = "api_key"
	AuthSubscription = "subscription"
)

// credentialVars is the environment variable each runtime.auth hands its
// credential in: the metered API key, or the long-lived `claude setup-token`
// token weft's hosted runs use.
var credentialVars = map[string]string{
	AuthAPIKey:       "ANTHROPIC_API_KEY",
	AuthSubscription: "CLAUDE_CODE_OAUTH_TOKEN",
}

// minBudgetUSD is the smallest cap the argv can carry: the budget is rendered
// to two decimals (§7.4), so anything under a cent would reach the CLI as
// --max-budget-usd 0.00 and stop the run before its first turn.
const minBudgetUSD = 0.01

// denyTools is the fixed deny list of §7.4: the tools no phase 1 agent may
// reach, whatever its manifest asks for.
var denyTools = []string{"Bash", "WebFetch", "WebSearch", "Agent", "Task"}

// Options is one model launch. Every path is absolute and every environment
// value is passed in: nothing here reads the ambient process environment,
// because a daemon-launched run must not inherit a login session (§7.4).
type Options struct {
	Bin            string   // absolute path to the claude binary (config paths.claude_bin)
	Launcher       []string // optional prefix the argv is launched through, e.g. the §11 srt invocation; empty is a direct launch (§12's --unsafe-no-sandbox)
	RunDir         string   // the run directory (§7.2), absolute
	Auth           string   // agentdef Runtime.Auth
	Model          string
	MaxTurns       int
	MaxBudgetUSD   float64
	Tools          []string
	ReadRoots      []string // optional tool-visible roots; defaults to RunDir
	ExtraReadRoots []string // optional absolute roots outside RunDir the read tools also reach, e.g. the repositories a groom run reads
	TimeoutSeconds int
	Credential     string // the API key for api_key, the OAuth token for subscription
	Prompt         string // the rendered prompt.md text
	PATH           string // the baked PATH for the child
	HomeDir        string // HOME for the child
	Timezone       string // TZ for the child
	// Started is called after the process group exists and before prompt bytes
	// are sent. The live runner uses it to move the claimed ledger row to
	// running with the pid that restart reconciliation authenticates.
	Started func(pid int) error
}

// The run-directory subpaths this package owns (§7.2). The argv names the
// settings file and the environment names the other three, so they are
// derived in one place rather than joined at each use.
func (o Options) SettingsPath() string { return filepath.Join(o.RunDir, "settings.json") }
func (o Options) ConfigDir() string    { return filepath.Join(o.RunDir, "claude-home") }
func (o Options) TmpDir() string       { return filepath.Join(o.RunDir, "tmp") }
func (o Options) OutDir() string       { return filepath.Join(o.RunDir, "out") }

// Argv is the §7.4 command line, behind Launcher when one is set: srt takes it
// as argv after a `--`, so it is exec'd rather than written to a file.
//
// No --bare: it sets CLAUDE_CODE_SIMPLE, which shrinks the built-in tool set
// to Bash, Edit and Read before --tools filters it, so a manifest asking for
// Glob, Grep or Write got Read alone. Its isolation is rebuilt here instead:
// --strict-mcp-config drops every MCP server, and an empty --setting-sources
// loads no user, project or local settings — and with them no CLAUDE.md, which
// the CLI otherwise discovers by walking up from the run directory into $HOME
// (§7.4). The --settings file still applies.
func Argv(o Options) ([]string, error) {
	if err := requireLaunchable(o); err != nil {
		return nil, err
	}
	return append(append([]string{}, o.Launcher...),
		o.Bin,
		"-p",
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--verbose",
		"--model", o.Model,
		"--max-turns", strconv.Itoa(o.MaxTurns),
		"--max-budget-usd", strconv.FormatFloat(o.MaxBudgetUSD, 'f', 2, 64),
		"--strict-mcp-config",
		"--setting-sources", "",
		"--permission-mode", "dontAsk",
		"--tools", strings.Join(o.Tools, ","),
		"--settings", o.SettingsPath(),
		"--no-session-persistence",
	), nil
}

// Environ is the child's whole environment, built from scratch (§7.4): these
// nine variables and nothing else. weft inherits the login session and strips
// three git variables; a scheduled run has no reason to carry SSH_AUTH_SOCK or
// anything else from a login shell into a model run.
func Environ(o Options) ([]string, error) {
	if err := requireLaunchable(o); err != nil {
		return nil, err
	}
	return []string{
		"PATH=" + o.PATH,
		"HOME=" + o.HomeDir,
		"TMPDIR=" + o.TmpDir(),
		// srt rewrites the child's TMPDIR to CLAUDE_CODE_TMPDIR, or to
		// /tmp/claude when it is unset (§11), so without this the model's temp
		// writes would land outside the run directory and be refused.
		"CLAUDE_CODE_TMPDIR=" + o.TmpDir(),
		// Every file the CLI writes (session files, todos, debug, statsig
		// cache) lands under the run directory, and therefore inside what the
		// sandbox allows (§11).
		"CLAUDE_CONFIG_DIR=" + o.ConfigDir(),
		// The one credential, under the variable its auth reads: a run never
		// carries both, so which account pays is never the CLI's choice.
		credentialVars[o.Auth] + "=" + o.Credential,
		"DISABLE_TELEMETRY=1",
		"CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1",
		"TZ=" + o.Timezone,
	}, nil
}

// settings is the §7.4 permission document that makes --permission-mode
// dontAsk mean "only this".
type settings struct {
	Permissions permissions `json:"permissions"`
	// Always false: auto-memory is on by default and adds a memory directory
	// under CLAUDE_CONFIG_DIR, and instructions to use it, to every run (§7.4).
	AutoMemoryEnabled bool `json:"autoMemoryEnabled"`
	// The daemon's own hooks would otherwise run inside the model's turns;
	// the empty --setting-sources already loads no settings file that could
	// define one, so this is belt for the case where one is honoured anyway.
	DisableAllHooks bool `json:"disableAllHooks"`
}

type permissions struct {
	Allow []string `json:"allow"`
	Deny  []string `json:"deny"`
}

// SettingsJSON renders the document the argv points --settings at. The allow
// list is derived from the manifest's tools rather than hardcoded, so a tool
// the agent does not ask for gets no rule; a tool with no rule to derive is
// refused by requireLaunchable, before any of the three entry points emits it.
func SettingsJSON(o Options) ([]byte, error) {
	// Guarded like the other two entry points, and for a sharper reason: this
	// is the document that makes --permission-mode dontAsk mean "only this",
	// and an empty RunDir would render its allow rules as Read(//**).
	if err := requireLaunchable(o); err != nil {
		return nil, err
	}
	s := settings{Permissions: permissions{Deny: denyTools}, DisableAllHooks: true}
	for _, tool := range o.Tools {
		// requireLaunchable refused every tool without a rule above, so the
		// allow list is complete or the launch never happened.
		rules, _ := toolRules(o, tool)
		for _, rule := range rules {
			// Read, Glob and Grep share one rule, so it is emitted once.
			if !slices.Contains(s.Permissions.Allow, rule) {
				s.Permissions.Allow = append(s.Permissions.Allow, rule)
			}
		}
	}
	return json.MarshalIndent(s, "", "  ")
}

// toolRules is the settings.json allow rules for one manifest tool, and with
// them the set of tools phase 1 knows: a tool with no rule is one --tools would
// name with nothing allowing it, which fails mid-run rather than at launch.
//
// The CLI checks file access against Read and Edit rules only (§7.4): a path
// rule spelled Write, Glob or Grep is accepted and never consulted, so Glob and
// Grep are governed by the Read rule and Write by an Edit rule. Every pattern
// is `//` + an absolute path, because a single leading slash anchors at the
// --settings file's directory rather than the filesystem root.
func toolRules(o Options, tool string) ([]string, bool) {
	switch tool {
	case "Read", "Glob", "Grep":
		roots := o.ReadRoots
		if len(roots) == 0 {
			roots = []string{o.RunDir}
		}
		roots = append(slices.Clone(roots), o.ExtraReadRoots...)
		rules := make([]string, 0, len(roots))
		for _, root := range roots {
			rules = append(rules, fmt.Sprintf("Read(/%s/**)", root))
		}
		return rules, true
	case "Write":
		// out/ only: it is the one directory the model may write (§7.2).
		return []string{fmt.Sprintf("Edit(/%s/**)", o.OutDir())}, true
	}
	return nil, false
}

// requireLaunchable is the contract the argv, the environment and the settings
// document are built against: the auth is one credentialVars names, the two paths
// every other path is derived from must be absolute — a relative or empty
// RunDir would put the run's directories, and the child's cwd, wherever the
// daemon happens to be running — and every value the argv or the environment
// carries must be usable, since this package reads nothing ambient to fill a
// gap.
func requireLaunchable(o Options) error {
	if _, ok := credentialVars[o.Auth]; !ok {
		return fmt.Errorf("runtime.auth %q: must be %q or %q", o.Auth, AuthAPIKey, AuthSubscription)
	}
	if !filepath.IsAbs(o.Bin) {
		return fmt.Errorf("bin %q is not an absolute path", o.Bin)
	}
	if !filepath.IsAbs(o.RunDir) {
		return fmt.Errorf("run dir %q is not an absolute path", o.RunDir)
	}
	// The launcher is exec'd as argv[0], so a relative one would resolve
	// against the daemon's own PATH rather than the path the caller named.
	if len(o.Launcher) > 0 && !filepath.IsAbs(o.Launcher[0]) {
		return fmt.Errorf("launcher %q is not an absolute path", o.Launcher[0])
	}
	if o.Model == "" {
		return fmt.Errorf("model is empty: the argv interpolates it")
	}
	if len(o.Tools) == 0 {
		return fmt.Errorf("tools is empty: --tools with no value allows the model nothing")
	}
	// Checked here rather than in SettingsJSON alone, so the three entry points
	// agree on what a valid Options is: an argv naming a tool the permission
	// document cannot express is not a launchable one.
	for _, tool := range o.Tools {
		if _, ok := toolRules(o, tool); !ok {
			return fmt.Errorf("tools: %q has no permission rule in phase 1", tool)
		}
	}
	for _, root := range o.ReadRoots {
		if !filepath.IsAbs(root) {
			return fmt.Errorf("read root %q is not absolute", root)
		}
		rel, err := filepath.Rel(o.RunDir, root)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return fmt.Errorf("read root %q is outside run dir %q", root, o.RunDir)
		}
	}
	for _, root := range o.ExtraReadRoots {
		if !filepath.IsAbs(root) || filepath.Clean(root) != root {
			return fmt.Errorf("extra read root %q is not an absolute clean path", root)
		}
	}
	if o.MaxTurns <= 0 {
		return fmt.Errorf("max_turns %d: a run must carry a positive turn cap", o.MaxTurns)
	}
	if o.MaxBudgetUSD < minBudgetUSD {
		return fmt.Errorf("max_budget_usd %v is below the %v the two-decimal argv can express", o.MaxBudgetUSD, minBudgetUSD)
	}
	// The child's environment is built, not inherited, so an empty value here
	// reaches it as empty rather than falling back to the daemon's own. An
	// empty credential in particular buys a full launch that ends in the same
	// §7.6 auth class a revoked one produces, which §6.3 auto-pauses the agent on.
	if o.Credential == "" {
		return fmt.Errorf("credential is empty: the run would launch and fail as if it were rejected")
	}
	if o.PATH == "" {
		return fmt.Errorf("path is empty: the child inherits nothing to fall back on")
	}
	if o.HomeDir == "" {
		return fmt.Errorf("home dir is empty: the child inherits nothing to fall back on")
	}
	if o.Timezone == "" {
		return fmt.Errorf("timezone is empty: the child inherits nothing to fall back on")
	}
	return nil
}
