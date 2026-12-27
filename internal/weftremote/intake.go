package weftremote

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"mime"
	"net/http"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/config"
	"shuttle/internal/ledger"
	"shuttle/internal/provider/tkconfig"
	"shuttle/internal/runner"
)

// snag's report intake (snag report contract): a sender posts a report with
// the report-only token, the intake stores it and answers, and the report is
// filed in the background.
const (
	snagReportsPath     = "/snag/v1/reports"
	snagContractVersion = "snag-report/v1"
	// maxReportBytes is the contract's body limit, 32 MiB (§3.1).
	maxReportBytes = 32 << 20
	// folioImageBytes is Folio's cap on an uploaded image (Folio api.md
	// §Images); a larger picture is never sent.
	folioImageBytes = 8 << 20
	// folioUploadBound bounds one picture's upload to Folio.
	folioUploadBound = time.Minute
	// reportTitleRunes bounds the title a report is filed under; the groomer
	// retitles it.
	reportTitleRunes   = 72
	reportUnauthorized = "the intake files a report only with the report-only token"
	// sentAtLayout is sent_at's format and received_at's (§2.1, §3.2).
	sentAtLayout = "2006-01-02T15:04:05.000Z"
	// reportFailAction prefixes the report's id in the action id of its Fail.
	reportFailAction = "snag-fail-"
	// reportWhyAction and reportUnplacedAction are its prefixes in the action
	// ids of a filed bug's notes on the tk server: why a Fail is a new problem,
	// and why it is in no book.
	reportWhyAction      = "snag-why-"
	reportUnplacedAction = "snag-unplaced-"
)

// The extra fields a filed report's ticket is marked with: the report's id
// and where the report stands, filed in reportStateGrooming and moved to
// reportStateGroomed by the groom that rewrites it (runner.GroomReport).
const (
	reportField         = runner.ReportField
	reportStateField    = runner.ReportStateField
	reportStateGrooming = runner.ReportStateGrooming
	reportStateGroomed  = runner.ReportStateGroomed
)

var (
	appFieldKey   = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
	failsTicket   = regexp.MustCompile(`^([^/\s]+)/([^/\s]+)$`)
	pngSignature  = []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}
	jpegSignature = []byte{0xff, 0xd8, 0xff}
)

// snagReport is what filing reads of a stored report, which the intake
// checked whole before storing it.
type snagReport struct {
	Words   string `json:"words"`
	Picture struct {
		Data string `json:"data"`
	} `json:"picture"`
	Fields struct {
		Project string `json:"project"`
	} `json:"fields"`
	Fails *reportFail `json:"fails"`
	Book  string      `json:"book"`
}

// reportFail is a Fail (§2.4): the ticket in testing the report fails, and the
// checks that did not hold as 1-based indexes among its test: criteria.
type reportFail struct {
	Ticket string `json:"ticket"`
	Checks []int  `json:"checks"`
}

// failed is whether ticketID, the ticket recorded for the report, is the one
// it failed rather than a new problem filed for it.
func (r snagReport) failed(ticketID string) bool {
	return r.Fails != nil && r.Fails.Ticket == ticketID
}

// intakeAnswer is the intake's answer, and what its log line names: the
// report's id where one was read, and the body's size where it was read.
type intakeAnswer struct {
	status int
	code   string
	body   map[string]any
	id     string
	size   int
}

func intakeRefusal(status int, code, format string, args ...any) intakeAnswer {
	return intakeAnswer{status: status, code: code, body: map[string]any{
		"contract_version": snagContractVersion,
		"error":            map[string]any{"code": code, "message": fmt.Sprintf(format, args...)},
	}}
}

// handleSnagReport answers a report and logs one line naming its id, size,
// status and code, never a token, the words or the picture (§7).
func (s *Service) handleSnagReport(w http.ResponseWriter, r *http.Request) {
	a := s.intake(r)
	if a.status == http.StatusMethodNotAllowed {
		w.Header().Set("Allow", http.MethodPost)
	}
	id := a.id
	if id == "" {
		id = "-"
	}
	outcome := a.code
	if outcome == "" {
		outcome = "accepted"
	}
	s.log.Printf("snag intake host=%s: report %s, %d bytes: %d %s", s.hostID, id, a.size, a.status, outcome)
	s.writeJSON(w, a.status, a.body)
}

// intake decides the answer in §3.3's order, the first check that fails
// being the answer, and stores the report only once every check has passed.
// Neither tk nor Folio is consulted.
func (s *Service) intake(r *http.Request) intakeAnswer {
	if !s.reportTokenPresented(r) {
		return intakeRefusal(http.StatusUnauthorized, "unauthorized", reportUnauthorized)
	}
	if r.Method != http.MethodPost {
		return intakeRefusal(http.StatusMethodNotAllowed, "method_not_allowed", "the intake takes a report by POST")
	}
	if r.ContentLength > maxReportBytes {
		return intakeRefusal(http.StatusRequestEntityTooLarge, "report_too_large",
			"the body is %d bytes and the intake takes at most %d (32 MiB)", r.ContentLength, maxReportBytes)
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxReportBytes+1))
	if err != nil {
		return intakeRefusal(http.StatusBadRequest, "malformed", "the body could not be read")
	}
	if len(body) > maxReportBytes {
		a := intakeRefusal(http.StatusRequestEntityTooLarge, "report_too_large",
			"the body is over %d bytes and the intake takes at most %d (32 MiB)", maxReportBytes, maxReportBytes)
		a.size = len(body)
		return a
	}
	a := s.admit(r.Header.Get("Content-Type"), body)
	a.size = len(body)
	return a
}

// admit is §3.3 from step 3 on, for a body within the limit.
func (s *Service) admit(contentType string, body []byte) intakeAnswer {
	if media, _, err := mime.ParseMediaType(contentType); err != nil || media != "application/json" {
		return intakeRefusal(http.StatusBadRequest, "malformed", "the body is not application/json")
	}
	var top map[string]json.RawMessage
	if !utf8.Valid(body) || decodeStrict(body, &top) != nil || top == nil {
		return intakeRefusal(http.StatusBadRequest, "malformed", "the body is not a UTF-8 JSON object")
	}
	id, problem := reportLine(top["id"], "id", false)
	if problem != "" {
		id = ""
	}
	refuse := func(status int, code, format string, args ...any) intakeAnswer {
		message := fmt.Sprintf(format, args...)
		if id != "" {
			message = "report " + id + ": " + message
		}
		a := intakeRefusal(status, code, "%s", message)
		a.id = id
		return a
	}
	var version string
	if raw, ok := top["contract_version"]; !ok {
		return refuse(http.StatusBadRequest, "malformed", "contract_version is missing")
	} else if json.Unmarshal(raw, &version) != nil {
		return refuse(http.StatusBadRequest, "malformed", "contract_version is not a string")
	}
	if version != snagContractVersion {
		a := intakeRefusal(http.StatusUpgradeRequired, "upgrade_required",
			"%s is not spoken here: this intake speaks %s", version, snagContractVersion)
		a.id = id
		return a
	}
	picture, problem := checkReport(top)
	if problem != "" {
		return refuse(http.StatusBadRequest, "malformed", "%s", problem)
	}
	if problem := checkPicture(picture); problem != "" {
		return refuse(http.StatusUnsupportedMediaType, "unsupported_picture", "%s", problem)
	}
	stored, inserted, err := s.store.PutSnagReport(id, body)
	if err != nil {
		s.log.Printf("snag intake host=%s: report %s was not stored: %v", s.hostID, id, err)
		return refuse(http.StatusServiceUnavailable, "intake_unavailable",
			"was not stored: the intake could not write it durably and kept nothing; send it again")
	}
	if !inserted && !reportsEqual(stored.Body, body) {
		return refuse(http.StatusConflict, "report_conflict",
			"was received at %s with a different body; the stored report stands, and a different report takes a new id", stored.ReceivedAt)
	}
	if inserted {
		select {
		case s.reportWake <- struct{}{}:
		default:
		}
	}
	return intakeAnswer{status: http.StatusAccepted, id: id, body: map[string]any{
		"contract_version": snagContractVersion, "report": id, "received_at": stored.ReceivedAt,
	}}
}

// reportTokenPresented is whether r carries the report-only token, read from
// the Keychain at each request so a rotation needs no restart. With no item
// configured, or one that cannot be read, no token matches.
func (s *Service) reportTokenPresented(r *http.Request) bool {
	const prefix = "Bearer "
	value := r.Header.Get("Authorization")
	item := s.cfg.Weft.ReportIntake.KeychainItem
	if !strings.HasPrefix(value, prefix) || value == prefix || item == "" {
		return false
	}
	want, err := s.reportIntakeToken()
	if err != nil {
		s.log.Printf("snag intake host=%s: %v", s.hostID, err)
		return false
	}
	// The host's bearer launches runs and opens a shell; a report token equal
	// to it would hand a sender both, so the intake takes neither.
	if want == s.token {
		s.log.Printf("snag intake host=%s: weft.report_intake.keychain_item holds the host's bearer token; the intake refuses every report until it holds its own", s.hostID)
		return false
	}
	got := []byte(strings.TrimPrefix(value, prefix))
	return len(got) == len(want) && subtle.ConstantTimeCompare(got, []byte(want)) == 1
}

// reportPicture is the picture as declared: its type and its base64 bytes.
type reportPicture struct{ declared, data string }

// checkReport is the first thing §2 does not admit in the report, or "", and
// the picture for §3.3 step 6.
func checkReport(top map[string]json.RawMessage) (reportPicture, string) {
	var picture reportPicture
	keys := []string{"contract_version", "id", "sent_at", "words", "picture", "fields", "fails"}
	// book is left out when the report goes into no book, so it is never
	// missing.
	if _, ok := top["book"]; ok {
		keys = append(keys, "book")
	}
	if problem := reportKeys(top, "", keys...); problem != "" {
		return picture, problem
	}
	if _, problem := reportLine(top["id"], "id", false); problem != "" {
		return picture, problem
	}
	sentAt, problem := reportText(top["sent_at"], "sent_at", false)
	if problem != "" {
		return picture, problem
	}
	if _, err := time.Parse(sentAtLayout, sentAt); err != nil {
		return picture, "sent_at is not UTC RFC 3339 with milliseconds and Z, as 2026-10-02T15:40:12.000Z"
	}
	if _, problem := reportText(top["words"], "words", false); problem != "" {
		return picture, problem
	}
	pic, problem := reportObject(top["picture"], "picture", "type", "data")
	if problem != "" {
		return picture, problem
	}
	var ok bool
	if picture.declared, ok = reportString(pic["type"]); !ok {
		return picture, "picture.type is not a string"
	}
	// Go's decoder skips line breaks, which the contract does not admit.
	picture.data, ok = reportString(pic["data"])
	if _, err := base64.StdEncoding.Strict().DecodeString(picture.data); !ok || err != nil || picture.data == "" || !isOneLine(picture.data) {
		return picture, "picture.data is not standard padded base64 with no line breaks, or is empty"
	}
	project, problem := checkFields(top["fields"])
	if problem != "" {
		return picture, problem
	}
	if problem := checkFails(top["fails"], project); problem != "" {
		return picture, problem
	}
	return picture, checkBook(top["book"])
}

// checkBook is §2.1 for book, nil where it is left out.
func checkBook(raw json.RawMessage) string {
	if raw == nil {
		return ""
	}
	book, problem := reportLine(raw, "book", false)
	if problem == "" && !failsTicket.MatchString(book) {
		problem = "book is not <project>/<slug>"
	}
	return problem
}

// checkFields is §2.2 for fields, and fields.project once admitted.
func checkFields(raw json.RawMessage) (string, string) {
	fields, problem := reportObject(raw, "fields", "app", "build", "project", "screen", "appearance", "device", "os", "host", "app_fields")
	if problem != "" {
		return "", problem
	}
	for _, key := range []string{"app", "build", "project", "screen", "appearance", "device", "os", "host"} {
		if _, problem := reportLine(fields[key], "fields."+key, key == "screen" || key == "host"); problem != "" {
			return "", problem
		}
	}
	if appearance, _ := reportString(fields["appearance"]); appearance != "light" && appearance != "dark" {
		return "", "fields.appearance is not light or dark"
	}
	var appFields map[string]json.RawMessage
	if json.Unmarshal(fields["app_fields"], &appFields) != nil || appFields == nil {
		return "", "fields.app_fields is not an object"
	}
	for _, key := range slices.Sorted(maps.Keys(appFields)) {
		if !appFieldKey.MatchString(key) {
			return "", "fields.app_fields has a key that is not lowercase ASCII letters, digits and _, starting with a letter, at most 64 characters"
		}
		if _, problem := reportLine(appFields[key], "fields.app_fields."+key, false); problem != "" {
			return "", problem
		}
	}
	project, _ := reportString(fields["project"])
	return project, ""
}

// checkFails is §2.4 for fails, a Fail of a ticket in project.
func checkFails(raw json.RawMessage, project string) string {
	if string(raw) == "null" {
		return ""
	}
	fails, problem := reportObject(raw, "fails", "ticket", "checks")
	if problem != "" {
		return problem
	}
	id, ok := reportString(fails["ticket"])
	m := failsTicket.FindStringSubmatch(id)
	if !ok || m == nil {
		return "fails.ticket is not <project>/<slug>"
	}
	if m[1] != project {
		return fmt.Sprintf("fails.ticket %s is in project %s and fields.project is %s; a Fail names a ticket of the project the report is filed in", id, m[1], project)
	}
	var checks []any
	if json.Unmarshal(fails["checks"], &checks) != nil || len(checks) == 0 {
		return "fails.checks is not an array of at least one check"
	}
	seen := map[float64]bool{}
	for _, c := range checks {
		n, ok := c.(float64)
		if !ok || n < 1 || n != math.Trunc(n) {
			return "fails.checks holds a check that is not a positive integer"
		}
		if seen[n] {
			return fmt.Sprintf("fails.checks names %v twice", n)
		}
		seen[n] = true
	}
	return ""
}

// checkPicture is §3.3 step 6: the declared type and the bytes' signature.
func checkPicture(picture reportPicture) string {
	data, _ := base64.StdEncoding.DecodeString(picture.data)
	switch picture.declared {
	case "image/png":
		if !bytes.HasPrefix(data, pngSignature) {
			return "picture is declared image/png and its bytes are not a PNG; the intake takes image/png or image/jpeg, declared as what the bytes are"
		}
	case "image/jpeg":
		if !bytes.HasPrefix(data, jpegSignature) {
			return "picture is declared image/jpeg and its bytes are not a JPEG; the intake takes image/png or image/jpeg, declared as what the bytes are"
		}
	default:
		return "picture is not declared image/png or image/jpeg, the types the intake takes"
	}
	return ""
}

// reportObject is raw as a JSON object holding exactly keys, or why not.
func reportObject(raw json.RawMessage, name string, keys ...string) (map[string]json.RawMessage, string) {
	var m map[string]json.RawMessage
	if json.Unmarshal(raw, &m) != nil || m == nil {
		return nil, name + " is not an object"
	}
	return m, reportKeys(m, name+".", keys...)
}

// reportKeys names an undeclared key of m, then a missing one, each after
// prefix, or is "".
func reportKeys(m map[string]json.RawMessage, prefix string, keys ...string) string {
	for _, key := range slices.Sorted(maps.Keys(m)) {
		if !slices.Contains(keys, key) {
			return prefix + key + " is not a key of " + snagContractVersion
		}
	}
	for _, key := range keys {
		if _, ok := m[key]; !ok {
			return prefix + key + " is missing"
		}
	}
	return ""
}

// reportText is raw as a string that is not blank, or null where nullable
// allows it, or why not.
func reportText(raw json.RawMessage, name string, nullable bool) (string, string) {
	if nullable && string(raw) == "null" {
		return "", ""
	}
	value, ok := reportString(raw)
	switch {
	case !ok:
		return "", name + " is not a string"
	case isBlank(value):
		return "", name + " is blank"
	}
	return value, ""
}

// reportLine is reportText held to one line.
func reportLine(raw json.RawMessage, name string, nullable bool) (string, string) {
	value, problem := reportText(raw, name, nullable)
	if problem == "" && !isOneLine(value) {
		problem = name + " is not one line"
	}
	return value, problem
}

// reportString is raw as a JSON string, and whether it is one.
func reportString(raw json.RawMessage) (string, bool) {
	var value string
	if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &value) != nil {
		return "", false
	}
	return value, true
}

func isOneLine(value string) bool { return !strings.ContainsAny(value, "\r\n") }

func isBlank(value string) bool { return strings.TrimSpace(value) == "" }

// reportsEqual is whether a and b are equal as JSON values (§4): keys in any
// order, strings once unescaped, numbers by value.
func reportsEqual(a, b []byte) bool {
	var x, y any
	return json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil && reflect.DeepEqual(x, y)
}

// fileReports files the stored reports until ctx ends: once at start, so a
// restart resumes what the last process left, again after each newly stored
// report, and every reportRetry while one is left unfiled. It runs outside
// every lock, so the intake never waits on Folio or tk.
func (s *Service) fileReports(ctx context.Context) {
	for {
		var retry <-chan time.Time
		if !s.fileStoredReports() {
			retry = time.After(s.reportRetry)
		}
		select {
		case <-ctx.Done():
			return
		case <-s.reportWake:
		case <-retry:
		}
	}
}

// fileStoredReports tries each unfiled report once, and is whether none is
// left to retry. A new problem is filed as a bug and woken for grooming; a
// Fail fails its ticket, which is recorded as the report's and never groomed.
// Why a report is not filed is recorded on it and logged when it changes.
func (s *Service) fileStoredReports() bool {
	reports, err := s.store.UnfiledSnagReports()
	if err != nil {
		s.log.Printf("snag report host=%s: stored reports could not be read, retrying every %s: %v", s.hostID, s.reportRetry, err)
		return false
	}
	done := true
	for _, stored := range reports {
		var report snagReport
		if err := json.Unmarshal(stored.Body, &report); err != nil {
			s.reportNotFiled(stored, "the stored report does not decode: "+err.Error())
			done = false
			continue
		}
		tk, reason := s.hostReport(stored, report)
		var ticketID string
		if reason == "" {
			if tk.Hosted() {
				ticketID, reason = s.fileHosted(tk, stored, report)
			} else {
				ticketID, reason = s.fileLocal(ticket.NewMultiStore(tk.TicketsRoot()), stored, report)
			}
		}
		if reason == "" {
			reason = s.recordFiled(stored, ticketID)
		}
		if reason != "" {
			s.reportNotFiled(stored, reason)
			done = false
			continue
		}
		if report.failed(ticketID) {
			s.log.Printf("snag report host=%s: report %s failed %s", s.hostID, stored.ID, ticketID)
			continue
		}
		s.log.Printf("snag report host=%s: report %s filed in project %s", s.hostID, stored.ID, report.Fields.Project)
		select {
		case s.groomWake <- struct{}{}:
		default:
		}
	}
	return done
}

func (s *Service) recordFiled(stored *ledger.SnagReport, ticketID string) string {
	if err := s.store.RecordSnagReportTicket(stored.ID, ticketID); err != nil {
		return "the filed ticket could not be recorded: " + err.Error()
	}
	return ""
}

// reportNotFiled records why the report is not filed and, when that is new,
// logs it with the report's id: never its words or picture (§7).
func (s *Service) reportNotFiled(stored *ledger.SnagReport, reason string) {
	if reason == stored.Reason {
		return
	}
	if err := s.store.RecordSnagReportReason(stored.ID, reason); err != nil {
		s.log.Printf("snag report host=%s: report %s: why it is not filed could not be recorded: %v", s.hostID, stored.ID, err)
	}
	s.log.Printf("snag report host=%s: report %s is kept and not filed, retrying every %s: %s", s.hostID, stored.ID, s.reportRetry, reason)
}

// hostReport is tk's config, which registers the project the report names,
// with the report's picture hosted on Folio, or why not. The picture is
// recorded once hosted, so a retry uploads it no more.
func (s *Service) hostReport(stored *ledger.SnagReport, report snagReport) (tkconfig.Config, string) {
	project := report.Fields.Project
	tk, err := tkconfig.Load(s.cfg.Paths.TKConfig)
	if err != nil {
		return tk, "tk's config could not be read: " + err.Error()
	}
	if _, ok := tk.Projects[project]; !ok {
		return tk, "project " + project + " is not on this host"
	}
	if stored.ImageID == "" {
		picture, err := base64.StdEncoding.DecodeString(report.Picture.Data)
		if err != nil {
			return tk, "the stored picture does not decode: " + err.Error()
		}
		id, link, reason := s.uploadPicture(picture)
		if reason != "" {
			return tk, reason
		}
		if err := s.store.RecordSnagReportImage(stored.ID, id, link); err != nil {
			return tk, "the hosted picture could not be recorded: " + err.Error()
		}
		stored.ImageID, stored.ImageURL = id, link
	}
	return tk, ""
}

// fileLocal files the report in this machine's own store: a Fail fails its
// ticket, and a new problem is a bug. It is the ticket's id or why it is not
// filed.
func (s *Service) fileLocal(store *ticket.MultiStore, stored *ledger.SnagReport, report snagReport) (string, string) {
	file := func(why string) (string, string) { return s.fileReport(store, stored, report, why) }
	if report.Fails != nil {
		return s.failReport(localTickets{store}, stored, report, file)
	}
	return file("")
}

// fileHosted is fileLocal on the tk server. Filing a bug there takes several
// calls, so a Fail whose new bug was begun is taken up as that bug again,
// whatever tk would now make of the Fail.
func (s *Service) fileHosted(tk tkconfig.Config, stored *ledger.SnagReport, report snagReport) (string, string) {
	ctx := context.Background()
	snap, err := s.hostedSnapshot(ctx, tk)
	if err != nil {
		return "", "tk could not be read: " + err.Error()
	}
	tickets := &hostedTickets{ctx: ctx, client: s.tkClient(tk), snap: snap}
	file := func(why string) (string, string) { return s.fileHostedReport(tickets, stored, report, why) }
	switch {
	case report.Fails == nil:
		return file("")
	case len(tickets.discovered(report.Fields.Project, stored.ID)) > 0:
		return file(fmt.Sprintf("Sent as a Fail of %s, which tk would not fail when it was sent, so it is filed as a new problem.", report.Fails.Ticket))
	}
	return s.failReport(tickets, stored, report, file)
}

// fileReport files a new problem as one bug in backlog in the project the
// report names, its hosted picture attached as before, and is the ticket's id
// or why it is not filed. A report sent into a book is filed as a ticket of
// the book's epic; one naming an epic that is no open book's is filed with no
// parent. A non-empty why, and why a book was not taken, is noted on the bug:
// a note, unlike the description, outlasts the groom. The bug is created
// through tk's discovery keyed on the report's id, with everything its digest
// covers derived from the report, so a retry, or a pass after a crash that
// lost the record, answers with the ticket already filed and adds no second
// note.
func (s *Service) fileReport(store *ticket.MultiStore, stored *ledger.SnagReport, report snagReport, why string) (string, string) {
	parent, unplaced := "", ""
	if report.Book != "" {
		snap, err := store.Snapshot()
		if err != nil {
			return "", "tk's store could not be read: " + err.Error()
		}
		if _, ok := snap.Get(report.Book); !ok && !snap.Complete {
			return "", "tk's store is not completely read, so " + report.Book + " cannot be shown not to exist"
		}
		parent, unplaced = placeReport(snap, report.Book)
	}
	t, err := reportBug(stored, report, parent)
	if err != nil {
		return "", "the hosted picture cannot be attached: " + err.Error()
	}
	for _, note := range []string{why, unplaced} {
		if note != "" {
			t.Notes = append(t.Notes, ticket.Note{Timestamp: t.Created, Text: note})
		}
	}
	result, err := ticket.CreateDiscovery(store, ticket.DiscoveryRequest{FindingKey: stored.ID, Ticket: t})
	if err != nil {
		return "", "the bug could not be filed: " + err.Error()
	}
	return result.Ticket.ID, ""
}

// placeReport is the parent of a report sent into book in a complete read of
// tk: book where it is an open book's epic, otherwise none and the note that
// says why.
func placeReport(snap *ticket.Snapshot, book string) (parent, unplaced string) {
	epic, ok := snap.Get(book)
	switch {
	case !ok:
		return "", fmt.Sprintf("Sent into the book of %s, which does not exist, so it is filed with no book.", book)
	case bookIssue(epic) != "":
		return "", fmt.Sprintf("Sent into the book of %s, which is not an open book because %s, so it is filed with no book.", book, bookIssue(epic))
	}
	return book, ""
}

// reportBug is the bug a report is filed as, less its notes.
func reportBug(stored *ledger.SnagReport, report snagReport, parent string) (*ticket.Ticket, error) {
	title := reportTitle(report.Words)
	now := time.Now().UTC()
	t := &ticket.Ticket{
		ID:    ticket.FormatNamespacedID(report.Fields.Project, ticket.GenerateIDFrom(title, now)),
		Title: title, Status: ticket.StatusBacklog, Type: ticket.TypeBug, Priority: 2, Parent: parent,
		Created: now, Body: report.Words,
		Extra: map[string]string{reportField: stored.ID, reportStateField: reportStateGrooming},
	}
	return t, ticket.SetAttachment(t, reportBefore(stored))
}

// reportBefore is the report's hosted picture as its ticket's before.
func reportBefore(stored *ledger.SnagReport) ticket.Attachment {
	return ticket.Attachment{ID: stored.ImageID, Role: ticket.AttachmentBefore, Link: stored.ImageURL}
}

// fileHostedReport is fileReport on the tk server, whose discovery takes no
// note, attachment or extra field, so the bug is created and then completed by
// further calls. The report's extra fields are written last: a ticket that
// carries them is filed whole and is left alone, since its report may have
// moved on. One without them is taken up where it was left, found by the
// report's id rather than created again, since the book it was filed into may
// have closed since and its discovery would no longer be the same content.
func (s *Service) fileHostedReport(tickets *hostedTickets, stored *ledger.SnagReport, report snagReport, why string) (string, string) {
	// Several tickets under one key are tk's to refuse, which discover asks it
	// to.
	var begun *ticket.Ticket
	if found := tickets.discovered(report.Fields.Project, stored.ID); len(found) == 1 {
		begun = found[0]
	}
	if begun != nil && begun.Extra[reportField] == stored.ID {
		return begun.ID, ""
	}
	// The one field the server takes less of than the store: held to its rule
	// before anything is created.
	if err := ticket.ValidateExtraValue(stored.ID); err != nil {
		return "", "the bug cannot be filed on the tk server under the report's id: " + err.Error()
	}
	parent, unplaced := "", ""
	if report.Book != "" {
		parent, unplaced = placeReport(tickets.snap, report.Book)
	}
	t, err := reportBug(stored, report, parent)
	if err != nil {
		return "", "the hosted picture cannot be attached: " + err.Error()
	}
	if begun == nil {
		if t.ID, err = tickets.discover(t, stored.ID); err != nil {
			return "", "the bug could not be filed: " + err.Error()
		}
	} else {
		t.ID, t.Actions = begun.ID, begun.Actions
		switch {
		case begun.Parent != "":
			unplaced = ""
		case parent != "":
			unplaced = fmt.Sprintf("Sent into the book of %s, which was not an open book when it was filed, so it is filed with no book.", report.Book)
		}
	}
	// A note already on the ticket is not sent again: its reason may read
	// otherwise now, which tk refuses under the same action id.
	for _, note := range []struct{ action, text string }{{reportWhyAction, why}, {reportUnplacedAction, unplaced}} {
		action := note.action + stored.ID
		if _, noted := hasReceipt(t, action); noted || note.text == "" {
			continue
		}
		if err := tickets.applyAction(ticket.ActionRequest{ID: t.ID, ActionID: action, Note: note.text}); err != nil {
			return "", "why the report is filed as " + t.ID + " could not be noted: " + err.Error()
		}
	}
	if err := tickets.attach(t.ID, reportBefore(stored)); err != nil {
		return "", "the hosted picture could not be attached to " + t.ID + ": " + err.Error()
	}
	if err := tickets.setExtra(t.ID, map[string]string{reportField: stored.ID, reportStateField: reportStateGrooming}); err != nil {
		return "", "the report could not be marked on " + t.ID + ": " + err.Error()
	}
	return t.ID, ""
}

// failReport fails the ticket the report names through tk, with the words as
// the note and the named checks, then replaces the ticket's before with the
// hosted picture, and is the failed ticket's id or why not. The action's id is
// derived from the report's, and tk answers a recorded action before judging
// the ticket, so a retry after the fail landed replaces the picture and fails
// nothing twice. A ticket that does not exist, that tk will not fail because
// it is not in testing, or that has fewer test: criteria than a named check,
// has the report filed by file as a new problem that says why.
func (s *Service) failReport(tickets ticketStore, stored *ledger.SnagReport, report snagReport, file func(why string) (string, string)) (string, string) {
	id := report.Fails.Ticket
	snap, err := tickets.Snapshot()
	if err != nil {
		return "", "tk's store could not be read: " + err.Error()
	}
	t, ok := snap.Get(id)
	if !ok {
		if !snap.Complete {
			return "", "tk's store is not completely read, so " + id + " cannot be shown not to exist"
		}
		return file(fmt.Sprintf("Sent as a Fail of %s, which does not exist, so it is filed as a new problem.", id))
	}
	action := reportFailAction + stored.ID
	// tk refuses a check past the ticket's criteria, with an error no caller
	// can tell from a failed write. A fail that landed is tk's to answer again,
	// whatever the criteria are now.
	count, last := testCriteriaCount(t), slices.Max(report.Fails.Checks)
	if _, failed := hasReceipt(t, action); !failed && t.Status == ticket.StatusTesting && last > count {
		return file(fmt.Sprintf("Sent as a Fail of %s, which has %d test: criteria and no check %d, so it is filed as a new problem.", id, count, last))
	}
	err = tickets.applyAction(ticket.ActionRequest{
		ID: id, ActionID: action, Note: report.Words,
		Transition: ticket.TransitionFail, Checks: report.Fails.Checks,
	})
	if errors.Is(err, ticket.ErrTransitionNotPermitted) {
		return file(fmt.Sprintf("Sent as a Fail of %s, which tk would not fail, so it is filed as a new problem: %v.", id, err))
	}
	if err != nil {
		return "", "the fail of " + id + " could not be recorded: " + err.Error()
	}
	if err := tickets.attach(id, reportBefore(stored)); err != nil {
		return "", "the picture could not replace " + id + "'s before: " + err.Error()
	}
	return id, ""
}

// uploadPicture hosts the picture on Folio as a bare image, and is its id and
// link, or why not. Folio keys an image by its bytes, so a retry is answered
// with the same id.
func (s *Service) uploadPicture(picture []byte) (string, string, string) {
	folio := s.cfg.Weft.Folio
	if folio == (config.Folio{}) {
		return "", "", "weft.folio is not configured, so the picture cannot be hosted"
	}
	if len(picture) > folioImageBytes {
		return "", "", fmt.Sprintf("the picture is %d bytes and Folio hosts at most %d", len(picture), folioImageBytes)
	}
	token, err := s.keychainToken("weft.folio.keychain_item", folio.KeychainItem)
	if err != nil {
		return "", "", err.Error()
	}
	target := folio.Origin + "/api/images"
	req, err := http.NewRequest(http.MethodPost, target, bytes.NewReader(picture))
	if err != nil {
		return "", "", err.Error()
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/octet-stream")
	client := s.folioClient
	if client == nil {
		client = &http.Client{Timeout: folioUploadBound}
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", "", err.Error()
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return "", "", "POST " + target + " answered " + resp.Status
	}
	var image struct {
		ImageID string `json:"image_id"`
		URL     string `json:"url"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxAnswerBytes)).Decode(&image); err != nil || image.ImageID == "" || image.URL == "" {
		return "", "", "POST " + target + " answered no image_id and url"
	}
	return image.ImageID, image.URL, ""
}

// reportTitle is the first line of the words with anything on it, cut at a
// word boundary to reportTitleRunes: the same words always give the same
// title, which tk's discovery digest covers.
func reportTitle(words string) string {
	for _, line := range strings.FieldsFunc(words, func(r rune) bool { return r == '\n' || r == '\r' }) {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		runes := []rune(line)
		if len(runes) <= reportTitleRunes {
			return line
		}
		cut := string(runes[:reportTitleRunes])
		if i := strings.LastIndex(cut, " "); i > 0 {
			cut = cut[:i]
		}
		return strings.TrimSpace(cut)
	}
	return "Report"
}
