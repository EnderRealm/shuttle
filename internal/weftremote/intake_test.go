package weftremote

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/config"
	"shuttle/internal/ledger"
)

const (
	reportItem  = "snag-report-token"
	reportToken = "example-report-token-not-a-secret"
	reportID    = "7d3e2a1c-9b84-4f6e-a2d5-3c1b0e9f8a74"
	reportWords = "The Ready list hides the last ticket's title behind the tab bar.\nScrolling to the end does not bring it up."
	reportPNG   = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR42mP4//8/AAX+Av4zEpUUAAAAAElFTkSuQmCC"
)

// reportNew is the body of snag's docs/report-contract/report-new.json.
const reportNew = `{
  "contract_version": "snag-report/v1",
  "id": "7d3e2a1c-9b84-4f6e-a2d5-3c1b0e9f8a74",
  "sent_at": "2026-10-02T15:40:12.000Z",
  "words": "The Ready list hides the last ticket's title behind the tab bar.\nScrolling to the end does not bring it up.",
  "picture": {
    "type": "image/png",
    "data": "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR42mP4//8/AAX+Av4zEpUUAAAAAElFTkSuQmCC"
  },
  "fields": {
    "app": "weft",
    "build": "1.0 (142)",
    "project": "weft",
    "screen": "ios-tickets-ready",
    "appearance": "dark",
    "device": "iPhone",
    "os": "iOS 26.1",
    "host": "h-studio-7c41e09a",
    "app_fields": {}
  },
  "fails": null
}`

// intakeHost is a host with the report intake configured, one tk project,
// weft, and a Folio stub that hosts images.
type intakeHost struct {
	t        *testing.T
	root     string
	central  string
	tkConfig string
	cfg      *config.Config
	store    *ledger.Store
	service  *Service
	logs     *syncBuffer
	folio    *httptest.Server
	mu       sync.Mutex
	uploads  [][]byte
}

func newIntakeHost(t *testing.T) *intakeHost {
	t.Helper()
	root := t.TempDir()
	h := &intakeHost{t: t, root: root, central: filepath.Join(root, "tickets-store"),
		tkConfig: filepath.Join(root, ".ticket", "config.yaml"), logs: &syncBuffer{}}
	for _, dir := range []string{filepath.Dir(h.tkConfig), filepath.Join(root, "code", "weft")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	h.projects("weft")
	h.folio = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+folioToken || r.Method != http.MethodPost || r.URL.Path != "/api/images" {
			http.Error(w, `{"error":{"code":"unauthorized"}}`, http.StatusUnauthorized)
			return
		}
		picture, _ := io.ReadAll(r.Body)
		h.mu.Lock()
		h.uploads = append(h.uploads, picture)
		h.mu.Unlock()
		sum := sha256.Sum256(picture)
		id := hex.EncodeToString(sum[:])
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, `{"image_id":%q,"content_type":"image/png","replayed":false,"url":%q}`, id, "https://folio.example/api/images/"+id)
	}))
	t.Cleanup(h.folio.Close)
	h.cfg = &config.Config{
		Timezone: "UTC",
		Paths:    config.Paths{TKConfig: h.tkConfig},
		Weft: config.Weft{
			Listen: "127.0.0.1:0", WorkerBin: "/usr/bin/true",
			Root: filepath.Join(root, "weft"), SegmentTimeoutSeconds: 10, AgentUsers: fixtureAgentUsers,
			Folio:        config.Folio{Origin: h.folio.URL, KeychainItem: folioItem},
			ReportIntake: config.ReportIntake{KeychainItem: reportItem},
		},
	}
	h.open()
	t.Cleanup(func() { h.store.Close() })
	return h
}

// projects registers names in tk's config.yaml, each with its ticket
// directory.
func (h *intakeHost) projects(names ...string) {
	h.t.Helper()
	doc := "central_root: " + h.central + "\nprojects:\n"
	for _, name := range names {
		if err := os.MkdirAll(filepath.Join(h.central, "tickets", name), 0o755); err != nil {
			h.t.Fatal(err)
		}
		doc += "  " + name + ":\n    path: " + filepath.Join(h.root, "code", name) + "\n"
	}
	if err := os.WriteFile(h.tkConfig, []byte(doc), 0o600); err != nil {
		h.t.Fatal(err)
	}
}

// open opens the ledger and a host process on it, as the daemon starting
// does, its Keychain holding the Folio and report-only tokens.
func (h *intakeHost) open() {
	h.t.Helper()
	store, err := ledger.Open(filepath.Join(h.root, "runs.db"))
	if err != nil {
		h.t.Fatal(err)
	}
	service, err := New(h.cfg, store, "secret-token", h.root, log.New(h.logs, "", 0))
	if err != nil {
		h.t.Fatal(err)
	}
	service.segments.sharedRoot = filepath.Join(h.root, "shared")
	service.segments.killUser = newUserTable().killer().KillUser
	service.folioClient = h.folio.Client()
	service.printPassword = func(item string) ([]byte, error) {
		switch item {
		case folioItem:
			return []byte(`password: "` + folioToken + `"` + "\n"), nil
		case reportItem:
			return []byte(`password: "` + reportToken + `"` + "\n"), nil
		}
		return nil, fmt.Errorf("keychain item %q: not found", item)
	}
	h.store, h.service = store, service
}

// restart stops the host process and starts another on the same ledger.
func (h *intakeHost) restart() {
	h.t.Helper()
	if err := h.store.Close(); err != nil {
		h.t.Fatal(err)
	}
	h.open()
}

func (h *intakeHost) send(method, path, bearer, body string) response {
	h.t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.service.ServeHTTP(rec, req)
	doc, _ := decode(h.t, rec.Body.Bytes()).(map[string]any)
	return response{code: rec.Code, body: doc, raw: rec.Body.String()}
}

func (h *intakeHost) report(body string) response {
	h.t.Helper()
	return h.send(http.MethodPost, snagReportsPath, reportToken, body)
}

func (h *intakeHost) uploaded() [][]byte {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.uploads)
}

// tickets are the tickets tk holds in project.
func (h *intakeHost) tickets(project string) []*ticket.Ticket {
	h.t.Helper()
	all, err := ticket.NewMultiStore(filepath.Join(h.central, "tickets")).List()
	if err != nil {
		h.t.Fatal(err)
	}
	var in []*ticket.Ticket
	for _, t := range all {
		if ns, _ := ticket.ParseNamespacedID(t.ID); ns == project {
			in = append(in, t)
		}
	}
	return in
}

func (h *intakeHost) stored(id string) *ledger.SnagReport {
	h.t.Helper()
	r, err := h.store.SnagReport(id)
	if err != nil {
		h.t.Fatalf("report %s is not stored: %v", id, err)
	}
	return r
}

// expectAccepted holds a 202 to report-new.json's answer, received_at aside.
func expectAccepted(t *testing.T, got response, id string) {
	t.Helper()
	if got.code != http.StatusAccepted || len(got.body) != 3 || got.body["contract_version"] != snagContractVersion || got.body["report"] != id {
		t.Fatalf("answer = %d %s, want 202 for report %s", got.code, got.raw, id)
	}
	if at, _ := got.body["received_at"].(string); !receivedAt.MatchString(at) {
		t.Fatalf("received_at = %q, want sent_at's format", at)
	}
}

var receivedAt = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$`)

// The 202 comes once the report is stored, with Folio and tk untouched; a
// restart before anything else happens keeps it, and the next process's
// filer files it.
func TestIntakeStoresBeforeAnythingElse(t *testing.T) {
	h := newIntakeHost(t)
	answer := h.report(reportNew)
	expectAccepted(t, answer, reportID)
	if r := h.stored(reportID); string(r.Body) != reportNew || r.ReceivedAt != answer.body["received_at"] || r.Ticket != "" {
		t.Fatalf("stored = %+v, want the body as received at the answer's received_at", r)
	}
	if n, filed := len(h.uploaded()), len(h.tickets("weft")); n != 0 || filed != 0 {
		t.Fatalf("before the background ran: %d uploads and %d tickets, want none", n, filed)
	}

	h.restart()
	if r := h.stored(reportID); string(r.Body) != reportNew {
		t.Fatalf("after the restart the stored body = %q", r.Body)
	}
	if n, filed := len(h.uploaded()), len(h.tickets("weft")); n != 0 || filed != 0 {
		t.Fatalf("after the restart: %d uploads and %d tickets, want none", n, filed)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go h.service.fileReports(ctx)
	waitFor(t, func() bool {
		r, err := h.store.SnagReport(reportID)
		return err == nil && r.Ticket != ""
	})
	if tickets := h.tickets("weft"); len(tickets) != 1 || tickets[0].ID != h.stored(reportID).Ticket {
		t.Fatalf("tickets after the restart's filing = %v, want the one recorded", tickets)
	}
	if n := len(h.uploaded()); n != 1 {
		t.Fatalf("uploads = %d, want 1", n)
	}
}

// The same report sent again, before and after it is filed, is answered with
// the first answer and files no second ticket; a JSON-equal body in another
// key order is the same report, and a different one under its id is refused.
func TestIntakeFilesOnceForARetriedReport(t *testing.T) {
	h := newIntakeHost(t)
	first := h.report(reportNew)
	expectAccepted(t, first, reportID)
	again := h.report(reportNew)
	h.service.fileStoredReports()
	after := h.report(reportNew)
	h.service.fileStoredReports()
	for _, retry := range []response{again, after} {
		if retry.code != first.code || retry.raw != first.raw {
			t.Fatalf("retry answered %d %s, want the first answer %d %s", retry.code, retry.raw, first.code, first.raw)
		}
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(reportNew), &doc); err != nil {
		t.Fatal(err)
	}
	reordered, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if equal := h.report(string(reordered)); equal.raw != first.raw {
		t.Fatalf("a JSON-equal body answered %s, want the first answer", equal.raw)
	}
	conflict := h.report(strings.Replace(reportNew, " behind the tab bar.", ".", 1))
	if conflict.code != http.StatusConflict || errorCode(conflict) != "report_conflict" || !strings.Contains(conflict.raw, reportID) {
		t.Fatalf("a different report under the id answered %d %s, want 409 report_conflict", conflict.code, conflict.raw)
	}
	h.service.fileStoredReports()
	if tickets := h.tickets("weft"); len(tickets) != 1 {
		t.Fatalf("tickets = %d, want one", len(tickets))
	}
	if n := len(h.uploaded()); n != 1 {
		t.Fatalf("uploads = %d, want 1", n)
	}
	if r := h.stored(reportID); string(r.Body) != reportNew {
		t.Fatalf("stored body = %q, want the first", r.Body)
	}
}

// The filed ticket is one bug in backlog in fields.project carrying the
// words, Folio's image attached as before, and the report's marks.
func TestIntakeFilesBugWithPictureAndReportState(t *testing.T) {
	h := newIntakeHost(t)
	expectAccepted(t, h.report(reportNew), reportID)
	if !h.service.fileStoredReports() {
		t.Fatalf("the report was left to retry: %s", h.logs.String())
	}
	tickets := h.tickets("weft")
	if len(tickets) != 1 {
		t.Fatalf("tickets in weft = %d, want 1", len(tickets))
	}
	got := tickets[0]
	if got.Type != ticket.TypeBug || got.Status != ticket.StatusBacklog || !strings.HasPrefix(got.ID, "weft/") {
		t.Fatalf("ticket %s is a %s in %s, want a bug in backlog in weft", got.ID, got.Type, got.Status)
	}
	if !strings.Contains(got.Body, reportWords) {
		t.Fatalf("body = %q, want the words", got.Body)
	}
	if got.Title != "The Ready list hides the last ticket's title behind the tab bar." {
		t.Fatalf("title = %q, want the words' first line", got.Title)
	}
	picture, err := base64.StdEncoding.DecodeString(reportPNG)
	if err != nil {
		t.Fatal(err)
	}
	if uploads := h.uploaded(); len(uploads) != 1 || string(uploads[0]) != string(picture) {
		t.Fatalf("uploads = %d, want the picture's bytes once", len(uploads))
	}
	sum := sha256.Sum256(picture)
	image := hex.EncodeToString(sum[:])
	want := []ticket.Attachment{{ID: image, Role: ticket.AttachmentBefore, Link: "https://folio.example/api/images/" + image}}
	if attachments := ticket.Attachments(got); !reflect.DeepEqual(attachments, want) {
		t.Fatalf("attachments = %+v, want %+v", attachments, want)
	}
	if got.Extra[reportField] != reportID || got.Extra[reportStateField] != reportStateGrooming {
		t.Fatalf("marks = %s %q, %s %q, want the report's id and %s",
			reportField, got.Extra[reportField], reportStateField, got.Extra[reportStateField], reportStateGrooming)
	}
	if r := h.stored(reportID); r.Ticket != got.ID || r.ImageID != image || r.Reason != "" || string(r.Body) != reportNew {
		t.Fatalf("stored = %+v, want the ticket and image recorded and the raw report kept", r)
	}
}

// The report-only token files a report and opens nothing else; the host's
// bearer is refused at the intake, even where the report token was set to it,
// and answers on its own routes as it did.
func TestReportTokenOnlyFilesReports(t *testing.T) {
	h := newIntakeHost(t)
	for _, bearer := range []string{"", "secret-token", "not-a-token"} {
		refused := h.send(http.MethodPost, snagReportsPath, bearer, reportNew)
		if refused.code != http.StatusUnauthorized || errorCode(refused) != "unauthorized" || refused.body["contract_version"] != snagContractVersion {
			t.Fatalf("bearer %q at the intake answered %d %s, want 401 unauthorized", bearer, refused.code, refused.raw)
		}
		if strings.Contains(refused.raw, "secret-token") {
			t.Fatalf("refusal carries the token: %s", refused.raw)
		}
	}
	if _, err := h.store.SnagReport(reportID); err == nil {
		t.Fatal("a refused report was stored")
	}
	expectAccepted(t, h.report(reportNew), reportID)

	routes := []struct{ method, path string }{
		{http.MethodGet, "/v1/tickets"}, {http.MethodGet, "/v1/tickets/weft/anything"}, {http.MethodGet, "/v1/runs"},
		{http.MethodPost, "/v1/runs"}, {http.MethodGet, "/v1/questions"},
		{http.MethodGet, "/v2/service"}, {http.MethodGet, "/v2/projects"}, {http.MethodGet, "/v2/tickets"},
		{http.MethodGet, "/v2/queue"}, {http.MethodGet, "/v2/image-reader"}, {http.MethodPost, "/v2/launches"},
		{http.MethodPost, "/v2/terminals"}, {http.MethodGet, "/releases/weft/manifest.json"},
		{http.MethodGet, "/snag/v1/other"}, {http.MethodGet, "/v3/service"},
	}
	for _, route := range routes {
		host := h.send(route.method, route.path, "secret-token", "")
		if host.code == http.StatusUnauthorized {
			t.Errorf("host bearer on %s %s answered 401: %s", route.method, route.path, host.raw)
		}
		report := h.send(route.method, route.path, reportToken, "")
		if report.code != http.StatusUnauthorized || errorCode(report) != "unauthorized" {
			t.Errorf("report token on %s %s answered %d %s, want 401", route.method, route.path, report.code, report.raw)
		}
	}
	if got := h.send(http.MethodGet, "/v2/service", "secret-token", ""); got.code != http.StatusOK {
		t.Fatalf("host bearer on /v2/service answered %d", got.code)
	}

	// A report token set to the host's bearer does not make the bearer a
	// sender's: the intake takes neither.
	h.service.printPassword = func(string) ([]byte, error) { return []byte(`password: "secret-token"` + "\n"), nil }
	if got := h.send(http.MethodPost, snagReportsPath, "secret-token", reportNew); got.code != http.StatusUnauthorized {
		t.Fatalf("host bearer as the report token answered %d %s, want 401", got.code, got.raw)
	}
	// With no intake configured no token files a report.
	h.cfg.Weft.ReportIntake = config.ReportIntake{}
	h.restart()
	if got := h.report(reportNew); got.code != http.StatusUnauthorized {
		t.Fatalf("unconfigured intake answered %d %s, want 401", got.code, got.raw)
	}
}

// A report naming a project the host does not know is stored and answered,
// kept with why it is not filed, logged once by id and project without the
// words, and filed once the project is on the host.
func TestIntakeKeepsReportForUnknownProject(t *testing.T) {
	h := newIntakeHost(t)
	const id = "0f9e8d7c-6b5a-4f3e-9d2c-1b0a9f8e7d6c"
	body := strings.Replace(strings.Replace(reportNew, reportID, id, 1), `"project": "weft"`, `"project": "nowhere"`, 1)
	expectAccepted(t, h.report(body), id)
	for range 2 {
		if h.service.fileStoredReports() {
			t.Fatal("the report was taken as filed")
		}
	}
	r := h.stored(id)
	if r.Ticket != "" || !strings.Contains(r.Reason, "nowhere") || string(r.Body) != body {
		t.Fatalf("stored = %+v, want it kept with a reason naming the project", r)
	}
	var lines []string
	for line := range strings.Lines(h.logs.String()) {
		if strings.Contains(line, "nowhere") {
			lines = append(lines, line)
		}
		if strings.Contains(line, "Ready list") || strings.Contains(line, reportPNG) || strings.Contains(line, reportToken) {
			t.Fatalf("log line carries the words, picture or token: %q", line)
		}
	}
	if len(lines) != 1 || !strings.Contains(lines[0], id) {
		t.Fatalf("log lines naming the project = %q, want one naming the report", lines)
	}
	if n := len(h.uploaded()); n != 0 {
		t.Fatalf("uploads = %d, want none", n)
	}
	all, err := ticket.NewMultiStore(filepath.Join(h.central, "tickets")).List()
	if err != nil || len(all) != 0 {
		t.Fatalf("tickets = %d %v, want none", len(all), err)
	}

	h.projects("weft", "nowhere")
	if !h.service.fileStoredReports() {
		t.Fatalf("the report was not filed once its project exists: %s", h.logs.String())
	}
	if tickets := h.tickets("nowhere"); len(tickets) != 1 || h.stored(id).Ticket != tickets[0].ID {
		t.Fatalf("tickets in nowhere = %v, want the report's", tickets)
	}
}

// Each of §3.3's other refusals stores nothing.
func TestIntakeRefusesWhatTheContractDoesNot(t *testing.T) {
	h := newIntakeHost(t)
	jpeg := "/9j/4AAQSkZJRgABAQAASABIAAD/2wBDAP////////////////////////////////////////////////////////////////////////////////////8="
	cases := []struct {
		name, contentType, body string
		length                  int64
		status                  int
		code                    string
	}{
		{"content type", "text/plain", reportNew, 0, http.StatusBadRequest, "malformed"},
		{"not an object", "application/json", `[1]`, 0, http.StatusBadRequest, "malformed"},
		{"undeclared key", "application/json", strings.Replace(reportNew, `"fails": null`, `"fails": null, "logs": "x"`, 1), 0, http.StatusBadRequest, "malformed"},
		{"undeclared nested key", "application/json", strings.Replace(reportNew, `"app_fields": {}`, `"app_fields": {}, "extra": "x"`, 1), 0, http.StatusBadRequest, "malformed"},
		{"no version", "application/json", strings.Replace(reportNew, `"contract_version": "snag-report/v1",`, ``, 1), 0, http.StatusBadRequest, "malformed"},
		{"unspoken version", "application/json", strings.Replace(reportNew, `snag-report/v1`, `snag-report/v2`, 1), 0, http.StatusUpgradeRequired, "upgrade_required"},
		{"blank words", "application/json", strings.Replace(reportNew, strings.ReplaceAll(reportWords, "\n", `\n`), " ", 1), 0, http.StatusBadRequest, "malformed"},
		{"appearance", "application/json", strings.Replace(reportNew, `"dark"`, `"dim"`, 1), 0, http.StatusBadRequest, "malformed"},
		{"sent_at", "application/json", strings.Replace(reportNew, `15:40:12.000Z`, `15:40:12Z`, 1), 0, http.StatusBadRequest, "malformed"},
		{"fail elsewhere", "application/json", strings.Replace(reportNew, `"fails": null`, `"fails": {"ticket": "shuttle/x-2c7d", "checks": [1]}`, 1), 0, http.StatusBadRequest, "malformed"},
		{"checks twice", "application/json", strings.Replace(reportNew, `"fails": null`, `"fails": {"ticket": "weft/x-2c7d", "checks": [1, 1]}`, 1), 0, http.StatusBadRequest, "malformed"},
		{"jpeg declared png", "application/json", strings.Replace(reportNew, reportPNG, jpeg, 1), 0, http.StatusUnsupportedMediaType, "unsupported_picture"},
		{"heic", "application/json", strings.Replace(reportNew, `image/png`, `image/heic`, 1), 0, http.StatusUnsupportedMediaType, "unsupported_picture"},
		{"declared too large", "application/json", reportNew, 40 << 20, http.StatusRequestEntityTooLarge, "report_too_large"},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodPost, snagReportsPath, strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer "+reportToken)
		req.Header.Set("Content-Type", tc.contentType)
		if tc.length != 0 {
			req.ContentLength = tc.length
		}
		rec := httptest.NewRecorder()
		h.service.ServeHTTP(rec, req)
		got := response{code: rec.Code, raw: rec.Body.String()}
		got.body, _ = decode(t, rec.Body.Bytes()).(map[string]any)
		if got.code != tc.status || errorCode(got) != tc.code || got.body["contract_version"] != snagContractVersion {
			t.Errorf("%s: answered %d %s, want %d %s", tc.name, got.code, got.raw, tc.status, tc.code)
		}
		if strings.Contains(got.raw, "Ready list") {
			t.Errorf("%s: the refusal carries the words: %s", tc.name, got.raw)
		}
	}
	if _, err := h.store.SnagReport(reportID); err == nil {
		t.Fatal("a refused report was stored")
	}
}

func errorCode(r response) string {
	e, _ := r.body["error"].(map[string]any)
	code, _ := e["code"].(string)
	return code
}
