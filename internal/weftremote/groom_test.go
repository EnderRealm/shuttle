package weftremote

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/agentdef"
	"shuttle/internal/failure"
	"shuttle/internal/ledger"
	"shuttle/internal/runner"
	"shuttle/internal/schedule"
)

// groomFixture is a groom of the example report: the faint tab selector.
const groomFixture = `{
  "title": "Selected tab highlight is too faint in dark mode on the board",
  "why": "TabSelector in Sources/Shared/TabSelector.swift fills the selected tab at 12% opacity, which dark appearance barely shows.",
  "criteria": [
    {"text": "In dark appearance the selected tab in TabSelector is clearly distinguishable.", "test": "On an iPhone in dark mode, switch between the board's tabs."},
    {"text": "The TabSelector tests pass.", "verify": "swift test --filter TabSelectorTests"},
    {"text": "TabSelector's selected fill is defined per appearance."}
  ],
  "assumptions": [
    "TabSelector draws the highlight in the picture.",
    "Only the dark appearance needs a stronger highlight."
  ]
}`

// groomHost is an intake host whose filed reports are groomed through the
// real pipeline and the repository's groomer definition, with a stand-in
// claude that writes out/groom.json from the fixture file, when there is one,
// and a stand-in srt that runs its command.
type groomHost struct {
	*intakeHost
	runs     string
	fixture  string
	repo     string
	def      *agentdef.Definition
	pipeline *runner.Pipeline
	// claim is the §5 gate the daemon and shuttle groom claim through.
	claim runner.GroomClaim
}

// newGroomHost roots the pipeline's state under /tmp: the runner holds srt's
// mux socket under the run directory to the 103-byte unix socket path limit,
// which a run directory under t.TempDir() on macOS exceeds.
func newGroomHost(t *testing.T) *groomHost {
	t.Helper()
	h := &groomHost{intakeHost: newIntakeHost(t)}
	runs, err := os.MkdirTemp("/tmp", "shuttle-groom-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(runs) })
	h.runs, h.fixture, h.repo = runs, filepath.Join(runs, "groom-fixture.json"), filepath.Join(h.root, "code", "weft")
	if err := os.MkdirAll(filepath.Join(h.repo, "Sources", "Shared"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(h.repo, "Sources", "Shared", "TabSelector.swift"), []byte("struct TabSelector {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	claude := filepath.Join(runs, "claude")
	if err := os.WriteFile(claude, []byte(fmt.Sprintf(`#!/bin/sh
if [ "$1" = "--version" ]; then
  exit 0
fi
cat >/dev/null
case " $* " in
*" haiku "*)
  printf '%%s\n' '{"type":"result","subtype":"success","is_error":false,"total_cost_usd":0.001}'
  exit 0
  ;;
esac
if [ -f %q ]; then
  cp %q out/groom.json
fi
printf '%%s\n' '{"type":"result","subtype":"success","is_error":false,"session_id":"groom-session","num_turns":3,"total_cost_usd":0.05,"usage":{"input_tokens":10,"output_tokens":5}}'
`, h.fixture, h.fixture)), 0o700); err != nil {
		t.Fatal(err)
	}
	srt := filepath.Join(runs, "srt")
	if err := os.WriteFile(srt, []byte("#!/bin/sh\nif [ \"$3\" = \"-c\" ]; then\n  exit 0\nfi\nshift 3\nexec \"$@\"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	h.cfg.Paths.ClaudeBin, h.cfg.Paths.SRTBin = claude, srt
	// The groomer runs on the weft OAuth token (agents/groomer/agent.json).
	oauth := h.cfg.WeftOAuthKeychainItem()
	if h.def, err = agentdef.Load(filepath.Join("..", "..", "agents", "groomer")); err != nil {
		t.Fatal(err)
	}
	h.pipeline = &runner.Pipeline{
		Ledger: h.store, Config: h.cfg, Home: runs, HomeDir: runs, PATH: "/usr/bin:/bin",
		Logger: h.service.log,
		FindKey: func(item string) (string, error) {
			if item != oauth {
				return "", fmt.Errorf("missing key %q", item)
			}
			return "fixture-secret", nil
		},
	}
	h.claim = (&schedule.Scheduler{Ledger: h.store, Loc: time.UTC}).Claim
	h.service.SetGroomer(func(ctx context.Context, reportID string) (string, error) {
		return h.pipeline.GroomReport(ctx, h.def, reportID, ledger.TriggerReport, h.claim)
	})
	return h
}

func (h *groomHost) writeFixture(doc string) {
	h.t.Helper()
	if err := os.WriteFile(h.fixture, []byte(doc), 0o600); err != nil {
		h.t.Fatal(err)
	}
}

// filed files the example report and is its ticket as filed.
func (h *groomHost) filed() *ticket.Ticket {
	h.t.Helper()
	expectAccepted(h.t, h.report(reportNew), reportID)
	if !h.service.fileStoredReports() {
		h.t.Fatalf("the report was left to retry: %s", h.logs.String())
	}
	return h.ticket()
}

func (h *groomHost) ticket() *ticket.Ticket {
	h.t.Helper()
	tickets := h.tickets("weft")
	if len(tickets) != 1 {
		h.t.Fatalf("tickets in weft = %d, want 1", len(tickets))
	}
	return tickets[0]
}

// serialized is t as tk writes it, which a write of any field changes.
func serialized(t *testing.T, tk *ticket.Ticket) string {
	t.Helper()
	data, err := ticket.Serialize(tk)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func (h *groomHost) groomRuns() []*ledger.Run {
	h.t.Helper()
	runs, err := h.store.Runs(h.def.Name, 100)
	if err != nil {
		h.t.Fatal(err)
	}
	return runs
}

var groomedAtFormat = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$`)

// A filed report wakes the groom worker, whose run reads the picture, the
// words and fields and the app's repository, and rewrites the ticket: the
// title, the why as its description, the criteria with their test and verify
// lines as its acceptance, the assumptions as its design, and report-state
// groomed with when. The ticket stays a backlog bug with its attachment, and
// the run is a completed, costed ledger row.
func TestGroomRewritesTicketAndLeavesItInBacklog(t *testing.T) {
	h := newGroomHost(t)
	h.writeFixture(groomFixture)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go h.service.fileReports(ctx)
	go h.service.groomReports(ctx)
	expectAccepted(t, h.report(reportNew), reportID)
	h.service.reportWake <- struct{}{}
	waitFor(t, func() bool {
		r, err := h.store.SnagReport(reportID)
		return err == nil && r.GroomedAt != ""
	})

	got := h.ticket()
	if got.Status != ticket.StatusBacklog || got.Type != ticket.TypeBug || got.Priority != 2 {
		t.Fatalf("groomed ticket is a %s in %s at priority %d, want a bug still in backlog at 2", got.Type, got.Status, got.Priority)
	}
	if got.Title != "Selected tab highlight is too faint in dark mode on the board" {
		t.Fatalf("title = %q, want the groom's", got.Title)
	}
	why, design, acceptance, _ := ticket.BodySections(got.Body)
	if !strings.Contains(why, "TabSelector in Sources/Shared/TabSelector.swift") || strings.Contains(why, "Ready list") {
		t.Fatalf("description = %q, want the why in place of the words", why)
	}
	if design != "- TabSelector draws the highlight in the picture.\n- Only the dark appearance needs a stronger highlight." {
		t.Fatalf("design = %q, want the assumptions as a list", design)
	}
	criteria := ticket.ParseCriteria(acceptance)
	if len(criteria) != 3 || !criteria[0].Test || criteria[0].TestText != "On an iPhone in dark mode, switch between the board's tabs." ||
		criteria[1].Command != "swift test --filter TabSelectorTests" || criteria[2].Test || criteria[2].Command != "" {
		t.Fatalf("criteria = %+v, want the three with their test and verify lines", criteria)
	}
	if got.Extra[reportField] != reportID || got.Extra[reportStateField] != reportStateGroomed || !groomedAtFormat.MatchString(got.Extra[runner.ReportGroomedAtField]) {
		t.Fatalf("marks = %v, want the report's id, %s and a groomed-at in sent_at's format", got.Extra, reportStateGroomed)
	}
	if attachments := ticket.Attachments(got); len(attachments) != 1 || attachments[0].Role != ticket.AttachmentBefore {
		t.Fatalf("attachments = %+v, want the before picture kept", attachments)
	}

	stored := h.stored(reportID)
	if stored.GroomAttempts != 1 || stored.GroomedAt != got.Extra[runner.ReportGroomedAtField] {
		t.Fatalf("stored = attempts %d groomed_at %q, want one attempt at the ticket's groomed-at", stored.GroomAttempts, stored.GroomedAt)
	}
	runs := h.groomRuns()
	if len(runs) != 1 {
		t.Fatalf("groomer runs = %d, want 1", len(runs))
	}
	run := runs[0]
	if run.Status != ledger.StatusCompleted || run.TriggerKind != ledger.TriggerReport || !run.CostUSD.Valid || run.CostUSD.Float64 != 0.05 || !run.RunDir.Valid {
		t.Fatalf("run = %+v, want a completed report run with its cost", run)
	}
	dir := run.RunDir.String
	picture, err := os.ReadFile(filepath.Join(dir, "inputs", "picture.png"))
	if want, _ := base64.StdEncoding.DecodeString(reportPNG); err != nil || string(picture) != string(want) {
		t.Fatalf("inputs/picture.png = %d bytes %v, want the report's picture", len(picture), err)
	}
	var input struct {
		Report string         `json:"report"`
		Words  string         `json:"words"`
		Fields map[string]any `json:"fields"`
		Ticket struct{ ID string }
	}
	data, err := os.ReadFile(filepath.Join(dir, "inputs", "report.json"))
	if err != nil || json.Unmarshal(data, &input) != nil || input.Report != reportID || input.Words != reportWords ||
		input.Fields["screen"] != "ios-tickets-ready" || input.Ticket.ID != got.ID {
		t.Fatalf("inputs/report.json = %s %v, want the words, fields and filed ticket", data, err)
	}
	prompt, _ := os.ReadFile(filepath.Join(dir, "prompt.md"))
	if !strings.Contains(string(prompt), "The app's repository is "+h.repo+".") || !strings.Contains(string(prompt), "./inputs/picture.png") {
		t.Fatalf("prompt.md does not name the repository and the picture")
	}
	if !strings.Contains(string(prompt), "Its code is not available to this run.") {
		t.Fatalf("prompt.md does not say snag is not available on a host with no snag checkout")
	}
	settings, _ := os.ReadFile(filepath.Join(dir, "settings.json"))
	profile, _ := os.ReadFile(filepath.Join(dir, "srt.json"))
	if !strings.Contains(string(settings), "Read(/"+h.repo+"/**)") || !strings.Contains(string(profile), `"`+h.repo+`"`) {
		t.Fatalf("the repository is not readable to the run:\n%s\n%s", settings, profile)
	}
	for _, name := range []string{"run.json", "transcript.ndjson", "result.json", filepath.Join("out", "groom.json")} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}

	var lines []string
	for line := range strings.Lines(h.logs.String()) {
		if strings.Contains(line, "snag groom") {
			lines = append(lines, line)
		}
		if strings.Contains(line, "Ready list") || strings.Contains(line, reportPNG) {
			t.Fatalf("log line carries the words or picture: %q", line)
		}
	}
	if len(lines) != 2 || !strings.Contains(lines[0], "launched") || !strings.Contains(lines[1], "groomed") {
		t.Fatalf("groom log lines = %q, want the launch and the outcome", lines)
	}
	for _, line := range lines {
		if !strings.Contains(line, reportID) || !strings.Contains(line, run.ID) {
			t.Fatalf("groom log line %q does not name the report and the run", line)
		}
	}
}

// A groom reads the snag checkout tk's config names beside the project's
// repository, once where the report is snag's own. A configured checkout that
// is not there is logged by report and run, and the groom runs without it.
func TestGroomReadsSnagCheckout(t *testing.T) {
	for _, tc := range []struct {
		name, project string
		checkout      bool
		contract      string
	}{
		{"configured", "weft", true, "Its repository is %s. Read it the same way."},
		{"missing", "weft", false, "Its code is not available to this run."},
		{"snag's own report", "snag", true, "Its code is the repository above."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newGroomHost(t)
			h.writeFixture(groomFixture)
			h.projects("weft", "snag")
			repo, snag := filepath.Join(h.root, "code", tc.project), filepath.Join(h.root, "code", "snag")
			want := []string{repo}
			contract := tc.contract
			if tc.checkout {
				if err := os.MkdirAll(snag, 0o755); err != nil {
					t.Fatal(err)
				}
				if snag != repo {
					want = append(want, snag)
					contract = fmt.Sprintf(contract, snag)
				}
			}
			expectAccepted(t, h.report(strings.Replace(reportNew, `"project": "weft"`, `"project": "`+tc.project+`"`, 1)), reportID)
			if !h.service.fileStoredReports() {
				t.Fatalf("the report was left to retry: %s", h.logs.String())
			}
			runID, err := h.pipeline.GroomReport(context.Background(), h.def, reportID, ledger.TriggerReport, h.claim)
			if err != nil {
				t.Fatal(err)
			}

			dir := h.groomRuns()[0].RunDir.String
			prompt, _ := os.ReadFile(filepath.Join(dir, "prompt.md"))
			if !strings.Contains(string(prompt), "The app's repository is "+repo+".") || !strings.Contains(string(prompt), contract) {
				t.Fatalf("prompt.md does not name %s and say %q", repo, contract)
			}
			var settings struct {
				Permissions struct{ Allow []string } `json:"permissions"`
			}
			data, _ := os.ReadFile(filepath.Join(dir, "settings.json"))
			if err := json.Unmarshal(data, &settings); err != nil {
				t.Fatal(err)
			}
			var profile struct {
				Filesystem struct {
					AllowRead []string `json:"allowRead"`
				} `json:"filesystem"`
			}
			data, _ = os.ReadFile(filepath.Join(dir, "srt.json"))
			if err := json.Unmarshal(data, &profile); err != nil {
				t.Fatal(err)
			}
			if got := profile.Filesystem.AllowRead; !slices.Equal(got, append([]string{dir}, want...)) {
				t.Fatalf("sandbox allowRead = %q, want the run directory and %q", got, want)
			}
			for _, path := range []string{repo, snag} {
				if got := slices.Contains(settings.Permissions.Allow, "Read(/"+path+"/**)"); got != slices.Contains(want, path) {
					t.Fatalf("allow rules = %q, want reads of %q", settings.Permissions.Allow, want)
				}
			}
			logged := strings.Contains(h.logs.String(), "report "+reportID+" run "+runID+": snag's code is not available: ")
			if logged == tc.checkout {
				t.Fatalf("snag's checkout there = %v, logged as not available = %v: %s", tc.checkout, logged, h.logs.String())
			}
		})
	}
}

// A groom that fails leaves the ticket as filed, in grooming, as a failed
// ledger row; the worker's retry tick launches it again up to three attempts,
// logs that it stopped once, and launches no more; shuttle groom's launch
// then runs it whatever the count and grooms it.
func TestGroomFailureLeavesReportToRetry(t *testing.T) {
	h := newGroomHost(t)
	before := serialized(t, h.filed())
	h.service.reportRetry = 10 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go h.service.groomReports(ctx)
	waitFor(t, func() bool { return strings.Contains(h.logs.String(), "retries exhausted") })
	time.Sleep(50 * time.Millisecond)
	cancel()

	if after := serialized(t, h.ticket()); after != before {
		t.Fatalf("a failed groom changed the ticket:\n%s\nwant as filed:\n%s", after, before)
	}
	if got := h.ticket(); got.Status != ticket.StatusBacklog || got.Extra[reportStateField] != reportStateGrooming {
		t.Fatalf("ticket is %s with report-state %q, want backlog in grooming", got.Status, got.Extra[reportStateField])
	}
	runs := h.groomRuns()
	if len(runs) != maxGroomAttempts {
		t.Fatalf("groomer runs = %d, want %d and none after the retries ran out", len(runs), maxGroomAttempts)
	}
	for _, run := range runs {
		if run.Status != ledger.StatusFailed || run.FailureClass.String != failure.Output || run.TriggerKind != ledger.TriggerReport {
			t.Fatalf("run %s = %s %s, want a failed report run of class output", run.ID, run.Status, run.FailureClass.String)
		}
	}
	if stored := h.stored(reportID); stored.GroomAttempts != maxGroomAttempts || stored.GroomedAt != "" {
		t.Fatalf("stored = attempts %d groomed_at %q, want %d attempts and not groomed", stored.GroomAttempts, stored.GroomedAt, maxGroomAttempts)
	}
	var exhausted []string
	for line := range strings.Lines(h.logs.String()) {
		if strings.Contains(line, "retries exhausted") {
			exhausted = append(exhausted, line)
		}
	}
	if len(exhausted) != 1 || !strings.Contains(exhausted[0], reportID) || !strings.Contains(exhausted[0], runs[0].ID) {
		t.Fatalf("exhausted lines = %q, want one naming the report and its last run %s", exhausted, runs[0].ID)
	}

	h.writeFixture(groomFixture)
	runID, err := h.pipeline.GroomReport(context.Background(), h.def, reportID, ledger.TriggerManual, h.claim)
	if err != nil {
		t.Fatalf("groom by hand: %v", err)
	}
	if got := h.ticket(); got.Extra[reportStateField] != reportStateGroomed || got.Status != ticket.StatusBacklog {
		t.Fatalf("after the groom by hand the ticket is %s in %q, want backlog and groomed", got.Status, got.Extra[reportStateField])
	}
	if row, err := h.store.Get(runID); err != nil || row.Status != ledger.StatusCompleted || row.TriggerKind != ledger.TriggerManual {
		t.Fatalf("groom by hand run = %+v %v, want a completed manual run", row, err)
	}
	if stored := h.stored(reportID); stored.GroomAttempts != maxGroomAttempts+1 || stored.GroomedAt == "" {
		t.Fatalf("stored = attempts %d groomed_at %q, want the fourth attempt groomed", stored.GroomAttempts, stored.GroomedAt)
	}
}

// The groomer reaches the ticket only through out/groom.json: a status key
// there, or any key a groom does not write, refuses the whole file and the
// ticket stays as filed in backlog; and the run may write nowhere but its own
// directory, so tk's store is out of its reach.
func TestGroomerCannotPromote(t *testing.T) {
	h := newGroomHost(t)
	before := serialized(t, h.filed())
	for _, key := range []string{`"status": "ready"`, `"priority": 0`, `"parent": "weft/epic-0001"`} {
		h.writeFixture(strings.Replace(groomFixture, "{\n", "{\n  "+key+",\n", 1))
		runID, err := h.pipeline.GroomReport(context.Background(), h.def, reportID, ledger.TriggerReport, h.claim)
		name := strings.Split(key, `"`)[1]
		if err == nil || !strings.Contains(err.Error(), `"`+name+`" is not a key a groom writes`) {
			t.Fatalf("groom with %s = %v, want it refused as a key a groom does not write", key, err)
		}
		if row, _ := h.store.Get(runID); row == nil || row.Status != ledger.StatusFailed || row.FailureClass.String != failure.Output {
			t.Fatalf("groom with %s ran as %+v, want a failed output run", key, row)
		}
		if after := serialized(t, h.ticket()); after != before {
			t.Fatalf("groom with %s changed the ticket:\n%s", key, after)
		}
	}

	run := h.groomRuns()[0]
	var settings struct {
		Permissions struct{ Allow []string } `json:"permissions"`
	}
	data, _ := os.ReadFile(filepath.Join(run.RunDir.String, "settings.json"))
	if err := json.Unmarshal(data, &settings); err != nil {
		t.Fatal(err)
	}
	for _, rule := range settings.Permissions.Allow {
		if !strings.HasPrefix(rule, "Read(") && rule != "Edit(/"+filepath.Join(run.RunDir.String, "out")+"/**)" {
			t.Fatalf("allow rule %q lets the groomer write outside its out/", rule)
		}
	}
	var profile struct {
		Filesystem struct {
			AllowWrite []string `json:"allowWrite"`
		} `json:"filesystem"`
	}
	data, _ = os.ReadFile(filepath.Join(run.RunDir.String, "srt.json"))
	if err := json.Unmarshal(data, &profile); err != nil {
		t.Fatal(err)
	}
	if len(profile.Filesystem.AllowWrite) == 0 || slices.ContainsFunc(profile.Filesystem.AllowWrite, func(path string) bool {
		return !strings.HasPrefix(path, run.RunDir.String+string(filepath.Separator))
	}) {
		t.Fatalf("sandbox allowWrite = %q, want the run directory's alone", profile.Filesystem.AllowWrite)
	}
	if slices.Contains(h.def.Manifest.Runtime.Tools, "Bash") {
		t.Fatal("the groomer has a shell")
	}
}

// A paused groomer's grooms are skipped at the §5 gate, as any agent's slots
// are: the report keeps its attempts and its ticket, the skip is logged once
// by report however often the worker retries, and the groom runs once the
// groomer is resumed.
func TestPausedGroomerWaitsWithoutSpendingAttempts(t *testing.T) {
	h := newGroomHost(t)
	h.writeFixture(groomFixture)
	before := serialized(t, h.filed())
	if err := h.store.Pause(h.def.Name); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if h.service.groomFiledReports(context.Background()) {
			t.Fatal("a skipped groom was taken as done")
		}
	}
	if stored := h.stored(reportID); stored.GroomAttempts != 0 || stored.GroomedAt != "" {
		t.Fatalf("stored = attempts %d groomed_at %q, want no attempt spent", stored.GroomAttempts, stored.GroomedAt)
	}
	if after := serialized(t, h.ticket()); after != before {
		t.Fatalf("a skipped groom changed the ticket:\n%s", after)
	}
	for _, run := range h.groomRuns() {
		if run.Status != ledger.StatusSkipped || run.SkipReason.String != ledger.SkipPaused {
			t.Fatalf("run %s = %s %s, want only paused skips", run.ID, run.Status, run.SkipReason.String)
		}
	}
	var skips []string
	for line := range strings.Lines(h.logs.String()) {
		if strings.Contains(line, "not groomed yet") {
			skips = append(skips, line)
		}
	}
	if len(skips) != 1 || !strings.Contains(skips[0], reportID) || !strings.Contains(skips[0], ledger.SkipPaused) {
		t.Fatalf("skip log lines = %q, want one naming the report and the pause", skips)
	}

	if err := h.store.Resume(h.def.Name); err != nil {
		t.Fatal(err)
	}
	if !h.service.groomFiledReports(context.Background()) {
		t.Fatalf("the resumed groom was left to retry: %s", h.logs.String())
	}
	if stored := h.stored(reportID); stored.GroomAttempts != 1 || stored.GroomedAt == "" {
		t.Fatalf("stored = attempts %d groomed_at %q, want one attempt that groomed", stored.GroomAttempts, stored.GroomedAt)
	}
}

// A ticket a groom already wrote, whose run then failed before the ledger
// recorded it, is recorded from the ticket on the next pass, with its
// groomed-at and without a run.
func TestGroomRecordsATicketAlreadyGroomed(t *testing.T) {
	h := newGroomHost(t)
	filed := h.filed()
	const groomedAt = "2026-12-02T10:00:00.000Z"
	if _, err := ticket.Mutate(ticket.NewMultiStore(filepath.Join(h.central, "tickets")), filed.ID, func(tk *ticket.Ticket) error {
		tk.Extra[reportStateField] = reportStateGroomed
		tk.Extra[runner.ReportGroomedAtField] = groomedAt
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !h.service.groomFiledReports(context.Background()) {
		t.Fatalf("the groomed ticket was left to retry: %s", h.logs.String())
	}
	if stored := h.stored(reportID); stored.GroomedAt != groomedAt || stored.GroomAttempts != 0 {
		t.Fatalf("stored = attempts %d groomed_at %q, want the ticket's groomed-at and no attempt", stored.GroomAttempts, stored.GroomedAt)
	}
	if runs := h.groomRuns(); len(runs) != 0 {
		t.Fatalf("groomer runs = %d, want none", len(runs))
	}
}
