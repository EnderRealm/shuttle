package weftremote

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"
)

// heldWebReport is a report the fake Folio holds, as its drop route kept it.
type heldWebReport struct {
	id      string
	body    []byte
	state   string
	refusal json.RawMessage
}

// fakeFolio is Folio's puller routes (snag report contract §10.4) and its
// image upload, recording every Authorization and Origin it is sent.
type fakeFolio struct {
	h        *intakeHost
	mu       sync.Mutex
	reports  []*heldWebReport
	auth     []string
	origins  []string
	fetches  int
	failNext map[string]int
}

// newPullerHost is an intake host whose Folio also holds web reports.
func newPullerHost(t *testing.T) (*intakeHost, *fakeFolio) {
	t.Helper()
	h := newIntakeHost(t)
	f := &fakeFolio{h: h, failNext: map[string]int{}}
	h.folio.Close()
	h.folio = httptest.NewTLSServer(http.HandlerFunc(f.serve))
	t.Cleanup(h.folio.Close)
	h.cfg.Weft.Folio.Origin = h.folio.URL
	h.service.folioClient = h.folio.Client()
	return h, f
}

func (f *fakeFolio) drop(id, body string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reports = append(f.reports, &heldWebReport{id: id, body: []byte(body), state: "held"})
}

func (f *fakeFolio) find(id string) *heldWebReport {
	for _, r := range f.reports {
		if r.id == id {
			return r
		}
	}
	return nil
}

// held is the report Folio holds under id, or nil once deleted.
func (f *fakeFolio) held(id string) *heldWebReport {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r := f.find(id); r != nil {
		copied := *r
		return &copied
	}
	return nil
}

func (f *fakeFolio) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.auth = append(f.auth, r.Header.Get("Authorization"))
	f.origins = append(f.origins, r.Header.Get("Origin"))
	if r.Header.Get("Authorization") != "Bearer "+folioToken {
		http.Error(w, `{"error":{"code":"unauthorized"}}`, http.StatusUnauthorized)
		return
	}
	route := r.Method + " " + r.URL.Path
	if f.failNext[route] > 0 {
		f.failNext[route]--
		http.Error(w, `{"error":{"code":"internal"}}`, http.StatusInternalServerError)
		return
	}
	if r.Method == http.MethodPost && r.URL.Path == "/api/images" {
		picture, _ := io.ReadAll(r.Body)
		f.h.mu.Lock()
		f.h.uploads = append(f.h.uploads, picture)
		f.h.mu.Unlock()
		sum := sha256.Sum256(picture)
		id := hex.EncodeToString(sum[:])
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, `{"image_id":%q,"content_type":"image/png","replayed":false,"url":%q}`, id, "https://folio.example/api/images/"+id)
		return
	}
	if r.Method == http.MethodGet && r.URL.Path == folioReportsPath {
		list := []map[string]any{}
		for _, held := range f.reports {
			entry := map[string]any{"report": held.id, "received_at": "2026-10-02T15:40:12.913Z", "state": held.state}
			if held.refusal != nil {
				entry["refusal"] = held.refusal
			}
			list = append(list, entry)
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"reports": list})
		return
	}
	segment, refusal := strings.CutSuffix(strings.TrimPrefix(r.URL.EscapedPath(), folioReportsPath+"/"), "/refusal")
	id, err := url.PathUnescape(segment)
	held := f.find(id)
	if err != nil || held == nil || strings.Contains(segment, "/") {
		http.Error(w, `{"error":{"code":"not_found"}}`, http.StatusNotFound)
		return
	}
	switch {
	case r.Method == http.MethodGet && !refusal:
		f.fetches++
		w.Header().Set("Content-Type", "application/json")
		w.Write(held.body)
	case r.Method == http.MethodDelete && !refusal:
		f.reports = slicesDelete(f.reports, held)
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPost && refusal:
		body, _ := io.ReadAll(r.Body)
		held.state, held.refusal = "refused", body
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, `{"error":{"code":"not_found"}}`, http.StatusNotFound)
	}
}

func slicesDelete(reports []*heldWebReport, gone *heldWebReport) []*heldWebReport {
	var kept []*heldWebReport
	for _, r := range reports {
		if r != gone {
			kept = append(kept, r)
		}
	}
	return kept
}

func (f *fakeFolio) seen() (auth, origins []string, fetches int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.auth...), append([]string(nil), f.origins...), f.fetches
}

// startPuller binds the host's loopback intake and opens the puller's log,
// stopping both when the test ends.
func startPuller(t *testing.T, h *intakeHost) *reportPuller {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	p := h.service.startPuller(ctx)
	if p == nil {
		t.Fatalf("the puller did not start: %s", h.logs.String())
	}
	return p
}

func pullerLog(t *testing.T, h *intakeHost) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(h.root, pullerLogFile))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// filedTicket files what the host stored and is the one ticket it filed.
func filedTicket(t *testing.T, h *intakeHost) *ticket.Ticket {
	t.Helper()
	if !h.service.fileStoredReports() {
		t.Fatalf("the stored reports were not all filed: %s", h.logs.String())
	}
	tickets := h.tickets("weft")
	if len(tickets) != 1 {
		t.Fatalf("tickets = %d, want 1", len(tickets))
	}
	return tickets[0]
}

// A report held in Folio is posted to the loopback intake, filed as the same
// body sent straight to the intake is, and deleted from Folio; the puller's
// loop does it within one poll interval.
func TestPullerFilesAHeldReportAsANativeSenderWould(t *testing.T) {
	native := newIntakeHost(t)
	expectAccepted(t, native.report(reportNew), reportID)
	want := filedTicket(t, native)

	h, f := newPullerHost(t)
	f.drop(reportID, reportNew)
	h.service.reportPull = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go h.service.pullReports(ctx)
	waitFor(t, func() bool { return f.held(reportID) == nil })

	if stored := h.stored(reportID); string(stored.Body) != reportNew {
		t.Fatalf("stored body = %q, want the dropped bytes unchanged", stored.Body)
	}
	got := filedTicket(t, h)
	project := func(tk *ticket.Ticket) []any {
		return []any{tk.Title, tk.Body, tk.Status, tk.Type, tk.Priority, tk.Parent, tk.Extra, len(tk.Notes)}
	}
	if !reflect.DeepEqual(project(got), project(want)) {
		t.Fatalf("pulled report filed as %v, want %v as sent natively", project(got), project(want))
	}
}

// A crash between the intake's 202 and Folio's delete leaves the report held;
// the next process's puller sends it again, the intake answers it with the
// first answer, and it is filed once and then deleted.
func TestPullerResendAfterACrashFilesOnce(t *testing.T) {
	h, f := newPullerHost(t)
	f.drop(reportID, reportNew)
	f.failNext[http.MethodDelete+" "+folioReportsPath+"/"+reportID] = 1
	if startPuller(t, h).poll(context.Background()) {
		t.Fatal("a poll whose delete failed was clean")
	}
	if f.held(reportID) == nil {
		t.Fatal("the report was deleted though Folio refused the delete")
	}
	first := h.stored(reportID).ReceivedAt

	h.restart()
	if !startPuller(t, h).poll(context.Background()) {
		t.Fatalf("the resend's poll was not clean: %s", pullerLog(t, h))
	}
	if f.held(reportID) != nil {
		t.Fatal("the report is still held after the resend's 202")
	}
	if at := h.stored(reportID).ReceivedAt; at != first {
		t.Fatalf("received_at after the resend = %s, want the first, %s", at, first)
	}
	filedTicket(t, h)
	if n := len(h.uploaded()); n != 1 {
		t.Fatalf("uploads = %d, want 1", n)
	}
	if n := strings.Count(pullerLog(t, h), "report "+reportID+": the intake answered 202 accepted"); n != 2 {
		t.Fatalf("202s logged = %d, want 2:\n%s", n, pullerLog(t, h))
	}
}

// An intake that gives no answer, or answers 401, 408, 429 or a 5xx, leaves
// the report held and unmarked; the next poll sends it again.
func TestPullerLeavesAReportHeldWhileTheIntakeIsDown(t *testing.T) {
	h, f := newPullerHost(t)
	f.drop(reportID, reportNew)
	p := startPuller(t, h)
	intake := p.intake

	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p.intake = "http://" + closed.Addr().String() + snagReportsPath
	closed.Close()
	if p.poll(context.Background()) {
		t.Fatal("a poll the intake did not answer was clean")
	}
	for _, status := range []int{http.StatusServiceUnavailable, http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusUnauthorized} {
		stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
			fmt.Fprint(w, `{"contract_version":"snag-report/v1","error":{"code":"stub","message":"stub"}}`)
		}))
		p.intake = stub.URL + snagReportsPath
		if p.poll(context.Background()) {
			t.Fatalf("a poll answered %d was clean", status)
		}
		stub.Close()
		if held := f.held(reportID); held == nil || held.state != "held" || held.refusal != nil {
			t.Fatalf("after %d the report is %+v, want held and unmarked", status, held)
		}
	}
	if _, _, fetches := f.seen(); fetches != 7 {
		t.Fatalf("fetches = %d, want one per poll, 7", fetches)
	}

	p.intake = intake
	if !p.poll(context.Background()) || f.held(reportID) != nil {
		t.Fatalf("the intake back up: the report is not deleted:\n%s", pullerLog(t, h))
	}
	filedTicket(t, h)
	log := pullerLog(t, h)
	for _, want := range []string{
		"report " + reportID + ": the intake gave no answer, left held in Folio",
		"report " + reportID + ": the intake answered 503 stub, left held in Folio",
		"report " + reportID + ": the intake answered 401 stub, left held in Folio",
	} {
		if !strings.Contains(log, want) {
			t.Fatalf("log lacks %q:\n%s", want, log)
		}
	}
}

// A report the intake refuses with a 4xx is marked refused in Folio with the
// intake's status and body, is not sent again, and is named in the log by id
// and code; an answer that is not JSON is marked as a string.
func TestPullerMarksARefusedReportAndSendsItNoMore(t *testing.T) {
	h, f := newPullerHost(t)
	expectAccepted(t, h.report(reportNew), reportID)
	conflicting := strings.Replace(reportNew, `"dark"`, `"light"`, 1)
	f.drop(reportID, conflicting)
	p := startPuller(t, h)
	if !p.poll(context.Background()) {
		t.Fatalf("the refusal's poll was not clean:\n%s", pullerLog(t, h))
	}
	held := f.held(reportID)
	if held == nil || held.state != "refused" {
		t.Fatalf("the refused report is %+v, want held in state refused", held)
	}
	var refusal struct {
		Status int `json:"status"`
		Body   struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		} `json:"body"`
	}
	if err := json.Unmarshal(held.refusal, &refusal); err != nil || refusal.Status != http.StatusConflict || refusal.Body.Error.Code != "report_conflict" {
		t.Fatalf("refusal = %s, want the intake's 409 report_conflict answer", held.refusal)
	}
	if !p.poll(context.Background()) {
		t.Fatal("a poll with only a refused report was not clean")
	}
	if _, _, fetches := f.seen(); fetches != 1 {
		t.Fatalf("fetches = %d, want the refused report fetched once", fetches)
	}
	if stored := h.stored(reportID); string(stored.Body) != reportNew {
		t.Fatal("the refused report replaced the stored one")
	}
	log := pullerLog(t, h)
	for _, want := range []string{
		"report " + reportID + ": the intake answered 409 report_conflict, refused",
		"report " + reportID + ": marked refused in Folio with 409 report_conflict",
	} {
		if !strings.Contains(log, want) {
			t.Fatalf("log lacks %q:\n%s", want, log)
		}
	}

	const other = "0b9c4f7e-2a61-4d3b-9e85-1f6a7c2d0e93"
	f.drop(other, strings.Replace(reportNew, reportID, other, 1))
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, "not json")
	}))
	t.Cleanup(stub.Close)
	p.intake = stub.URL + snagReportsPath
	p.poll(context.Background())
	if held := f.held(other); held == nil || held.state != "refused" || string(held.refusal) != `{"body":"not json","status":400}` {
		t.Fatalf("the report answered with text is %+v, want refused with the text as a string", held)
	}
}

// Folio sees only its agent token and no Origin; the intake files with the
// report-only token alone; and neither log carries a token, the words or the
// picture.
func TestPullerSendsEachTokenOnlyToItsOwnPeerAndLogsNeither(t *testing.T) {
	h, f := newPullerHost(t)
	f.drop(reportID, reportNew)
	if !startPuller(t, h).poll(context.Background()) {
		t.Fatalf("the poll was not clean:\n%s", pullerLog(t, h))
	}
	h.service.fileStoredReports()
	auth, origins, _ := f.seen()
	if len(auth) == 0 {
		t.Fatal("Folio was sent nothing")
	}
	for i := range auth {
		if auth[i] != "Bearer "+folioToken || origins[i] != "" {
			t.Fatalf("Folio was sent Authorization %q and Origin %q, want only its agent token and no Origin", auth[i], origins[i])
		}
	}
	daemon := h.logs.String()
	if !strings.Contains(daemon, "report "+reportID+", "+fmt.Sprint(len(reportNew))+" bytes: 202 accepted") {
		t.Fatalf("the intake did not take the report-only token:\n%s", daemon)
	}
	if strings.Contains(daemon, ": 401 unauthorized") {
		t.Fatalf("the intake was sent another credential:\n%s", daemon)
	}
	for name, log := range map[string]string{"puller": pullerLog(t, h), "daemon": daemon} {
		for _, secret := range []string{folioToken, reportToken, "The Ready list", "Scrolling to the end", reportPNG[:24]} {
			if strings.Contains(log, secret) {
				t.Fatalf("the %s log carries %q:\n%s", name, secret, log)
			}
		}
	}
}

// The log shows each poll, each report sent and each answer, the delete
// included; it is appended to across restarts and kept to the owner.
func TestPullerLogShowsEachPollSendAndAnswer(t *testing.T) {
	h, f := newPullerHost(t)
	startPuller(t, h).poll(context.Background())
	f.drop(reportID, reportNew)
	startPuller(t, h).poll(context.Background())
	log := pullerLog(t, h)
	for _, want := range []string{
		"poll: Folio holds 0 report(s), 0 held",
		"poll: Folio holds 1 report(s), 1 held",
		"report " + reportID + ": sending " + fmt.Sprint(len(reportNew)) + " bytes to the intake",
		"report " + reportID + ": the intake answered 202 accepted",
		"report " + reportID + ": deleted from Folio",
	} {
		if !strings.Contains(log, want) {
			t.Fatalf("log lacks %q:\n%s", want, log)
		}
	}
	info, err := os.Stat(filepath.Join(h.root, pullerLogFile))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("log mode = %v, %v; want 0600", info, err)
	}
}

// With weft.folio or the report intake unset the puller does not start, and
// says so once in the host log.
func TestPullerIsOffWithoutFolioAndTheIntake(t *testing.T) {
	h, _ := newPullerHost(t)
	h.cfg.Weft.ReportIntake.KeychainItem = ""
	if h.service.startPuller(context.Background()) != nil {
		t.Fatal("the puller started with no report intake configured")
	}
	if n := strings.Count(h.logs.String(), "snag puller host="); n != 1 || !strings.Contains(h.logs.String(), "off: it needs weft.folio and weft.report_intake.keychain_item") {
		t.Fatalf("host log = %q, want the puller named off once", h.logs.String())
	}
	if _, err := os.Stat(filepath.Join(h.root, pullerLogFile)); !os.IsNotExist(err) {
		t.Fatalf("the puller's log exists while it is off: %v", err)
	}
}
