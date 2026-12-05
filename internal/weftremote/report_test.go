package weftremote

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/ledger"
)

// The tickets of tickets-reports.json, by the state of the report each came
// from.
const (
	groomingReport = "weft/example-clip-crop-5b2c"
	groomedReport  = "weft/example-send-grey-3f1a"
	keptReport     = "weft/example-share-sheet-2a6b"
	reworkReport   = "weft/example-badge-count-7d3e"
	promotedReport = "weft/example-toast-undo-9e4f"
	noReport       = "weft/example-idea-7f50"
	// closedReport is one more groomed report, share-sheet's under another
	// id, for a close.
	closedReport = "weft/example-close-0a1b"
)

type fixtureReport struct {
	ID        string          `json:"id"`
	State     string          `json:"state"`
	Words     string          `json:"words"`
	Fields    json.RawMessage `json:"fields"`
	SentAt    string          `json:"sent_at"`
	GroomedAt *string         `json:"groomed_at"`
	ReworkAt  *string         `json:"rework_at"`
	Decided   *struct {
		Move string `json:"move"`
		At   string `json:"at"`
	} `json:"decided"`
}

type reportTicket struct {
	fixtureTicket
	Report *fixtureReport `json:"report"`
}

// newReportStudio is a host whose weft project holds tickets-reports.json's
// tickets and closedReport, each report stored in the ledger as the intake
// stores it and carried on its ticket as the intake, the groomer and the moves
// write it.
func newReportStudio(t *testing.T) *studio {
	t.Helper()
	s := newStudio(t)
	t.Setenv("HOME", s.root)
	for _, rt := range reportTickets(t) {
		s.writeReport(rt, "")
	}
	for _, rt := range reportTickets(t) {
		if rt.ID == keptReport {
			rt.ID, rt.Report.ID = closedReport, "6b2d8f0a-4c1e-4b7d-9a3f-2e5c8b1d0f6a"
			s.writeReport(rt, "")
		}
	}
	s.sync()
	return s
}

func reportTickets(t *testing.T) []reportTicket {
	t.Helper()
	var list struct {
		Tickets []reportTicket `json:"tickets"`
	}
	fixtureJSON(t, "tickets-reports.json", &list)
	return list.Tickets
}

// writeReport writes rt into tk, updated at updated where it is given, and
// stores its report.
func (s *studio) writeReport(rt reportTicket, updated string) {
	t := s.t
	t.Helper()
	if updated == "" {
		updated = rt.Updated
	}
	at, err := time.Parse(time.RFC3339, updated)
	if err != nil {
		t.Fatal(err)
	}
	tk := &ticket.Ticket{
		ID: bare(rt.ID), Title: rt.Title, Status: ticket.Status(rt.Status), Type: ticket.TicketType(rt.Type),
		Created: at.Add(-time.Hour), Updated: at, Body: criteriaBody(rt.CriteriaCount),
	}
	if rt.Priority != nil {
		tk.Priority = *rt.Priority
	}
	rt.attach(t, tk)
	if r := rt.Report; r != nil {
		tk.Extra = map[string]string{reportField: r.ID, reportStateField: r.State}
		if r.GroomedAt != nil {
			tk.Extra[reportGroomedAtField] = *r.GroomedAt
		}
		if r.ReworkAt != nil {
			tk.Extra[reportReworkAtField] = *r.ReworkAt
		}
		if r.Decided != nil {
			tk.Extra[reportDecidedField], tk.Extra[reportDecidedAtField] = r.Decided.Move, r.Decided.At
		}
		body, err := json.Marshal(map[string]any{
			"contract_version": snagContractVersion, "id": r.ID, "sent_at": r.SentAt, "words": r.Words,
			"picture": map[string]any{"type": "image/png", "data": reportPNG}, "fields": r.Fields, "fails": nil,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.store.PutSnagReport(r.ID, body); err != nil {
			t.Fatal(err)
		}
		if err := s.store.RecordSnagReportTicket(r.ID, rt.ID); err != nil {
			t.Fatal(err)
		}
	}
	writeTicketIn(t, s.central, "weft", tk)
}

func (s *studio) moveReport(id, key, body string) response {
	s.t.Helper()
	rec := s.request(s.t, http.MethodPost, "/v2/tickets/"+id+"/report", key, body)
	doc, _ := decode(s.t, rec.Body.Bytes()).(map[string]any)
	return response{code: rec.Code, replayed: rec.Header().Get("Idempotent-Replayed") == "true", body: doc, raw: rec.Body.String()}
}

func reportBody(action string, updated any) string {
	doc, _ := json.Marshal(map[string]any{"contract_version": ServiceVersion, "action": action, "read_updated": updated})
	return string(doc)
}

// fileBody is a file into book, nil for none.
func fileBody(book, updated any) string {
	doc, _ := json.Marshal(map[string]any{"contract_version": ServiceVersion, "action": "file", "book": book, "read_updated": updated})
	return string(doc)
}

// move makes action on id's report from the ticket as the host serves it now,
// holds the answer to the response fixtures' shape and to the GET and the
// listing after it, and is the ticket it answers.
func (s *studio) move(id, action, key string) map[string]any {
	s.t.Helper()
	return s.moveWith(id, action, key, reportBody(action, s.row(id)["updated"]))
}

// file files id's report into book, nil for none, as move makes a move.
func (s *studio) file(id string, book any, key string) map[string]any {
	s.t.Helper()
	return s.moveWith(id, "file", key, fileBody(book, s.row(id)["updated"]))
}

func (s *studio) moveWith(id, action, key, body string) map[string]any {
	t := s.t
	t.Helper()
	r := s.moveReport(id, key, body)
	var fixtures []string
	for _, move := range []string{"rework", "return", "close", "undo", "promote", "keep", "file"} {
		fixtures = append(fixtures, "ticket-report-response-"+move+".json")
	}
	r.expect(t, http.StatusOK, append(fixtures, "ticket.json")...)
	got := r.body["ticket"].(map[string]any)
	if after := s.get("/v2/tickets/" + id)["ticket"]; !reflect.DeepEqual(after, got) {
		t.Errorf("GET after the %s = %v, the %s returned %v", action, after, action, got)
	}
	learn(decode(t, fixtureBytes(t, "tickets-reports.json")), decode(t, fixtureBytes(t, "tickets.json"))).
		check(t, "tickets", s.get("/v2/tickets?project=weft"))
	for key, value := range s.row(id) {
		if !reflect.DeepEqual(got[key], value) {
			t.Errorf("%s: the listing has %s = %v, the detail %v", action, key, value, got[key])
		}
	}
	return got
}

// toReview is whether the row is a report to review (§5.8).
func toReview(row map[string]any) bool {
	report, _ := row["report"].(map[string]any)
	return report != nil && report["state"] == "groomed" && report["decided"] == nil && row["status"] == "backlog"
}

// recent is whether at is an instant in the served format within the last
// minute.
func recent(at any) bool {
	text, _ := at.(string)
	when, err := time.Parse("2006-01-02T15:04:05.000Z", text)
	return err == nil && time.Since(when) >= 0 && time.Since(when) < time.Minute
}

// sameReport is whether two rows' reports agree but for the keys named.
func sameReport(a, b map[string]any, but ...string) bool {
	x, y := map[string]any{}, map[string]any{}
	for k, v := range a["report"].(map[string]any) {
		x[k] = v
	}
	for k, v := range b["report"].(map[string]any) {
		y[k] = v
	}
	for _, k := range but {
		delete(x, k)
		delete(y, k)
	}
	return reflect.DeepEqual(x, y)
}

func TestCatalogCarriesReportState(t *testing.T) {
	s := newReportStudio(t)
	listing := s.get("/v2/tickets?project=weft")
	learn(decode(t, fixtureBytes(t, "tickets-reports.json")), decode(t, fixtureBytes(t, "tickets.json"))).check(t, "tickets", listing)
	detail := learn(decode(t, fixtureBytes(t, "ticket-report-response-promote.json")), decode(t, fixtureBytes(t, "ticket.json")))
	fixture := decode(t, fixtureBytes(t, "tickets-reports.json")).(map[string]any)["tickets"].([]any)
	states := map[any]bool{}
	for _, row := range fixture {
		row := row.(map[string]any)
		id, want := row["id"].(string), row["report"]
		if got := s.row(id)["report"]; !reflect.DeepEqual(got, want) {
			t.Errorf("listing %s report = %v, tickets-reports.json has %v", id, got, want)
		}
		// The report is held to the fixture whole below; the rest of the
		// detail to the detail's shape.
		doc := s.get("/v2/tickets/" + id)
		got := doc["ticket"].(map[string]any)["report"]
		doc["ticket"].(map[string]any)["report"] = nil
		detail.check(t, id, doc)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("detail %s report = %v, tickets-reports.json has %v", id, got, want)
		}
		if want != nil {
			states[want.(map[string]any)["state"]] = true
		}
	}
	if !states["grooming"] || !states["groomed"] || !states["rework"] {
		t.Fatalf("tickets-reports.json lists reports in %v", states)
	}
	if s.row(noReport)["report"] != nil {
		t.Errorf("%s, which came from no report, carries %v", noReport, s.row(noReport)["report"])
	}
	// The words are the person's, not the groomed ticket's description.
	if words := s.row(groomedReport)["report"].(map[string]any)["words"]; strings.Contains(string(s.ticketFile(groomedReport)), words.(string)) {
		t.Errorf("the words %q are read from the ticket, not the stored report", words)
	}
	counted := 0
	for _, row := range listing["tickets"].([]any) {
		if toReview(row.(map[string]any)) {
			counted++
		}
	}
	// The fixture's two to review, and closedReport.
	if counted != 3 {
		t.Errorf("%d reports to review, want 3", counted)
	}

	// A report's book is its parent where that is an open book's epic.
	writeTicketIn(t, s.central, "weft", &ticket.Ticket{
		ID: "reports-book-0001", Title: "Reports", Status: ticket.StatusOpen, Type: ticket.TypeEpic, Priority: 2,
		Created: time.Now(), Updated: time.Now(), Extra: map[string]string{bookArtifactField: "art-0001"},
	})
	writeTicketIn(t, s.central, "weft", &ticket.Ticket{
		ID: "plain-epic-0002", Title: "Plain", Status: ticket.StatusOpen, Type: ticket.TypeEpic, Priority: 2,
		Created: time.Now(), Updated: time.Now(),
	})
	for _, c := range []struct {
		id, parent string
		book       any
	}{{groomedReport, "reports-book-0001", "weft/reports-book-0001"}, {keptReport, "plain-epic-0002", nil}} {
		stored := s.stored(c.id)
		stored.Parent = c.parent
		if err := s.tk().Update(stored); err != nil {
			t.Fatal(err)
		}
		if got := s.row(c.id)["report"].(map[string]any)["book"]; got != c.book {
			t.Errorf("%s under %s: book = %v, want %v", c.id, c.parent, got, c.book)
		}
	}
}

func TestReportMovesPromoteKeepClose(t *testing.T) {
	s := newReportStudio(t)
	for _, c := range []struct {
		id, action, fixture string
		status              ticket.Status
	}{
		{groomedReport, "promote", "ticket-report-request-promote.json", ticket.StatusReady},
		{keptReport, "keep", "ticket-report-request-keep.json", ticket.StatusBacklog},
		{closedReport, "close", "ticket-report-request-close.json", ticket.StatusClosed},
	} {
		before := s.row(c.id)
		if !toReview(before) {
			t.Fatalf("%s before its %s is not a report to review: %v", c.id, c.action, before)
		}
		var request map[string]any
		fixtureJSON(t, c.fixture, &request)
		if request["action"] != c.action {
			t.Fatalf("%s asks for %v", c.fixture, request["action"])
		}
		got := s.move(c.id, c.action, c.action)
		report := got["report"].(map[string]any)
		decided, _ := report["decided"].(map[string]any)
		if got["status"] != string(c.status) || report["state"] != "groomed" || decided["move"] != c.action || !recent(decided["at"]) {
			t.Errorf("%s after its %s = status %v, report %v", c.id, c.action, got["status"], report)
		}
		if !sameReport(before, got, "decided") {
			t.Errorf("%s: the %s changed more of the report than its decision: %v, was %v", c.id, c.action, report, before["report"])
		}
		if stored := s.stored(c.id); stored.Status != c.status {
			t.Errorf("%s as tk reads it is %s, want %s", c.id, stored.Status, c.status)
		}
		if toReview(s.row(c.id)) {
			t.Errorf("%s is still a report to review after its %s", c.id, c.action)
		}
	}
	// The fixture's promote, decided as the response fixture has it.
	var promoted map[string]any
	fixtureJSON(t, "ticket-report-response-promote.json", &promoted)
	want := promoted["ticket"].(map[string]any)["report"].(map[string]any)["decided"].(map[string]any)["move"]
	if got := s.row(groomedReport)["report"].(map[string]any)["decided"].(map[string]any)["move"]; got != want {
		t.Errorf("promoted as %v, ticket-report-response-promote.json has %v", got, want)
	}
}

func TestReportMoveReworkAndBack(t *testing.T) {
	s := newReportStudio(t)
	before := s.row(groomedReport)
	reworked := s.move(groomedReport, "rework", "rework")
	report := reworked["report"].(map[string]any)
	if reworked["status"] != "backlog" || report["state"] != "rework" || !recent(report["rework_at"]) || report["decided"] != nil ||
		!sameReport(before, reworked, "state", "rework_at") {
		t.Fatalf("after rework = status %v, report %v, was %v", reworked["status"], report, before["report"])
	}
	if toReview(s.row(groomedReport)) {
		t.Errorf("a report in rework is still a report to review")
	}

	returned := s.move(groomedReport, "return", "return")
	report = returned["report"].(map[string]any)
	if returned["status"] != "backlog" || report["state"] != "groomed" || report["rework_at"] != nil || report["decided"] != nil ||
		!recent(report["groomed_at"]) || report["groomed_at"].(string) < reworked["report"].(map[string]any)["rework_at"].(string) ||
		!sameReport(before, returned, "groomed_at") {
		t.Fatalf("after return = status %v, report %v", returned["status"], report)
	}
	if !toReview(s.row(groomedReport)) {
		t.Errorf("a returned report is not a report to review: %v", s.row(groomedReport))
	}

	// The fixture's report in rework returns the same way.
	back := s.move(reworkReport, "return", "return-fixture")
	if r := back["report"].(map[string]any); r["state"] != "groomed" || r["rework_at"] != nil || !toReview(s.row(reworkReport)) {
		t.Errorf("%s after return = %v", reworkReport, r)
	}
}

func TestReportMoveRefusals(t *testing.T) {
	s := newReportStudio(t)
	// What the fixtures' stale read was overtaken by.
	const read, stale = "2026-10-02T16:29:48.000Z", "2026-10-02T16:05:10.000Z"
	for _, rt := range reportTickets(t) {
		if rt.ID == groomedReport {
			s.writeReport(rt, read)
		}
	}
	s.openBook(reportBook)
	s.sync()

	withBook := func(action string) string {
		doc, _ := json.Marshal(map[string]any{
			"contract_version": ServiceVersion, "action": action, "book": "ticket/testing-landed-ticket-616c", "read_updated": "",
		})
		return string(doc)
	}
	refuse := func(name, id, body string, status int, code, fixture, message string) {
		t.Helper()
		// "" reads the ticket as the host serves it.
		body = strings.ReplaceAll(body, `"read_updated":""`, `"read_updated":"`+updatedOf(s, id)+`"`)
		var file []byte
		if !strings.Contains(id, "gone") {
			file = s.ticketFile(id)
		}
		seq := s.asOf()
		r := s.moveReport(id, "refuse-"+name, body)
		got := r.refused(t, status, code)
		if want := message + s.fixtureMessage(fixture); got != want {
			t.Errorf("%s: message %q, want %q", name, got, want)
		}
		if fixture != "" {
			learn(decode(t, fixtureBytes(t, fixture))).check(t, name, r.body)
		}
		if file != nil && string(s.ticketFile(id)) != string(file) {
			t.Errorf("%s: the refused move rewrote %s", name, id)
		}
		if s.asOf() != seq {
			t.Errorf("%s: the refused move moved the stream from %d to %d", name, seq, s.asOf())
		}
		if again := s.moveReport(id, "refuse-"+name, body); !again.replayed || again.raw != r.raw {
			t.Errorf("%s: replay = %v %s", name, again.replayed, again.raw)
		}
	}

	for _, c := range []struct {
		name, id, body string
		status         int
		code           string
		fixture        string
		message        string
	}{
		{"unknown action", groomedReport, reportBody("archive", read), 400, "malformed", "error-ticket-report-unknown-action.json", ""},
		{"book on a move", keptReport, withBook("keep"), 400, "malformed", "error-ticket-report-book-on-move.json", ""},
		{"null book on a move", keptReport, strings.Replace(withBook("keep"), `"ticket/testing-landed-ticket-616c"`, "null", 1), 400, "malformed", "",
			"a keep names no book: only file carries one"},
		{"file with no book", keptReport, reportBody("file", read), 400, "malformed", "error-ticket-report-file-no-book.json", ""},
		{"file of a book not an id", keptReport, fileBody(1, read), 400, "malformed", "", "a file's book is not <project>/<slug> or null"},
		{"book not found", keptReport, fileBody("weft/example-done-epic-4b1a", ""), 404, "book_not_found", "error-ticket-report-book-not-found.json", ""},
		{"book not found before admission", groomingReport, fileBody("weft/example-done-epic-4b1a", ""), 404, "book_not_found",
			"error-ticket-report-book-not-found.json", ""},
		{"stale file", groomedReport, fileBody(reportBook, stale), 409, "revision_conflict", "error-ticket-report-stale.json", ""},
		{"file while grooming", groomingReport, fileBody(reportBook, ""), 409, "move_not_admitted", "",
			"the report on " + groomingReport + " is being groomed: file waits until it is groomed"},
		{"file once decided", promotedReport, fileBody(reportBook, ""), 409, "move_not_admitted", "error-ticket-report-decided.json", ""},
		{"no read", groomedReport, reportBody("promote", nil), 400, "malformed", "", "read_updated is null"},
		{"body before ticket", "weft/example-gone-0c1d", reportBody("archive", read), 400, "malformed",
			"error-ticket-report-unknown-action.json", ""},
		{"not found", "weft/example-gone-0c1d", reportBody("promote", read), 404, "ticket_not_found", "error-ticket-report-not-found.json", ""},
		{"not a report", noReport, reportBody("promote", stale), 409, "not_a_report", "error-ticket-report-not-a-report.json", ""},
		{"stale", groomedReport, reportBody("promote", stale), 409, "revision_conflict", "error-ticket-report-stale.json", ""},
		{"stale before grooming", groomingReport, reportBody("promote", stale), 409, "revision_conflict", "",
			groomingReport + " was updated at " + updatedOf(s, groomingReport) + " and the move read it at " + stale + ": read it again and decide again"},
		{"grooming", groomingReport, reportBody("promote", ""), 409, "move_not_admitted", "error-ticket-report-grooming.json", ""},
		{"undo while grooming", groomingReport, reportBody("undo", ""), 409, "no_move_to_undo", "",
			"the report on " + groomingReport + " holds no move to undo"},
		{"not in rework", keptReport, reportBody("return", ""), 409, "move_not_admitted", "error-ticket-report-not-rework.json", ""},
		{"in rework", reworkReport, reportBody("promote", ""), 409, "move_not_admitted", "",
			"the report on " + reworkReport + " is in rework: promote waits until it is returned"},
		{"decided", promotedReport, reportBody("promote", ""), 409, "move_not_admitted", "error-ticket-report-decided.json", ""},
		{"no undo", keptReport, reportBody("undo", ""), 409, "no_move_to_undo", "error-ticket-report-no-undo.json", ""},
	} {
		refuse(c.name, c.id, c.body, c.status, c.code, c.fixture, c.message)
	}

	// The fixtures' in-flight refusal: the promoted ticket launched, which an
	// undo of its promote meets.
	run := s.claim(promotedReport)
	s.runIDs["r-20261002T123544Z-6c1e9a3f"] = run.ID
	s.exec(`UPDATE weft_runs SET phase=? WHERE id=?`, ledger.WeftPhaseRunning, run.ID)
	refuse("in flight, before stale", promotedReport, reportBody("undo", stale), 409, "ticket_in_flight", "error-ticket-report-in-flight.json", "")

	// A groomed report whose ticket an edit took out of backlog.
	row := s.row(keptReport)
	s.edit(keptReport, "edit-ready", editBody("ready", nil, "backlog", row["priority"])).expect(t, http.StatusOK)
	refuse("status", keptReport, reportBody("promote", ""), 409, "move_not_admitted", "error-ticket-report-status.json", "")

	// An undo once the ticket no longer holds the status the move left it in.
	s.move(groomedReport, "promote", "promote")
	s.edit(groomedReport, "edit-backlog", editBody("backlog", nil, "ready", s.row(groomedReport)["priority"])).expect(t, http.StatusOK)
	refuse("undo after a status edit", groomedReport, reportBody("undo", ""), 409, "no_move_to_undo", "",
		groomedReport+" is backlog and no longer holds the status its report's last move left it in")

	// An undo once another writer changed the report: a session brought it
	// back from rework through tk.
	s.move(closedReport, "rework", "rework")
	stored := s.stored(closedReport)
	stored.Extra[reportStateField], stored.Extra[reportGroomedAtField] = reportStateGroomed, formatTime(time.Now())
	delete(stored.Extra, reportReworkAtField)
	if err := s.tk().Update(stored); err != nil {
		t.Fatal(err)
	}
	refuse("undo after a session's change", closedReport, reportBody("undo", ""), 409, "no_move_to_undo", "",
		"the report on "+closedReport+" holds no move to undo")

	// A host that does not serve the capability refuses ahead of everything.
	served := developmentalCapabilities
	t.Cleanup(func() { developmentalCapabilities = served })
	developmentalCapabilities = nil
	for _, declared := range served {
		if declared.ID == reportMovesCapability {
			var discovery struct {
				Service struct {
					Capabilities []struct{ ID, Reason string }
				}
			}
			fixtureJSON(t, "service-developmental.json", &discovery)
			for _, f := range discovery.Service.Capabilities {
				if f.ID == declared.ID {
					declared.Reason = f.Reason
				}
			}
		}
		developmentalCapabilities = append(developmentalCapabilities, declared)
	}
	message := s.moveReport(groomedReport, "not-served", "{}").refused(t, http.StatusNotImplemented, "capability_not_served")
	if want := s.fixtureMessage("error-ticket-report-not-served.json"); message != want {
		t.Errorf("not served: message %q, want %q", message, want)
	}
}

func TestReportMoveAnnouncedAndUndone(t *testing.T) {
	s := newReportStudio(t)
	server := httptest.NewServer(s.service)
	// A cleanup, so the stream's own cleanup closes it first.
	t.Cleanup(server.Close)
	events := openStream(t, server, "")
	events.next(t)
	shape := learn(fixtureEvents(t, "events-ticket-report.sse")["catalog"]...)
	announced := func(id, action, key string) map[string]any {
		t.Helper()
		revision := s.revision("weft")
		r := s.moveReport(id, key, reportBody(action, s.row(id)["updated"]))
		r.expect(t, http.StatusOK)
		event := nextCatalog(t, events)
		shape.check(t, action, event)
		if event["project"] != "weft" || int64(event["catalog_revision"].(float64)) <= revision ||
			r.body["as_of"].(float64) < event["seq"].(float64) {
			t.Errorf("%s: catalog event %v after revision %d, move as_of %v", action, event, revision, r.body["as_of"])
		}
		if got := s.revision("weft"); got != int64(event["catalog_revision"].(float64)) {
			t.Errorf("%s: revision %d after the event of %v", action, got, event["catalog_revision"])
		}
		return r.body["ticket"].(map[string]any)
	}
	restored := func(action string, got, want map[string]any) {
		t.Helper()
		if got["status"] != want["status"] || !reflect.DeepEqual(got["report"], want["report"]) {
			t.Errorf("undo of %s = status %v, report %v; before it status %v, report %v",
				action, got["status"], got["report"], want["status"], want["report"])
		}
	}

	// The fixtures' six, in their order.
	for i, c := range []struct{ id, action string }{
		{groomedReport, "rework"}, {groomedReport, "return"}, {groomedReport, "close"},
		{groomedReport, "undo"}, {groomedReport, "promote"}, {keptReport, "keep"},
	} {
		announced(c.id, c.action, "story-"+c.action+string(rune('0'+i)))
	}
	if s.row(groomedReport)["status"] != "ready" || s.row(keptReport)["report"].(map[string]any)["decided"] == nil {
		t.Fatalf("after the fixtures' story: %v, %v", s.row(groomedReport), s.row(keptReport))
	}

	// Each move undone from its toast, the undo announced like the move.
	for _, c := range []struct{ id, action string }{
		{closedReport, "promote"}, {closedReport, "keep"}, {closedReport, "rework"}, {closedReport, "close"},
		{groomedReport, "undo"}, {reworkReport, "return"},
	} {
		if c.action == "undo" {
			// The story's promote, undone.
			announced(c.id, "undo", "undo-story")
			if row := s.row(c.id); !toReview(row) {
				t.Errorf("the story's promote undone = %v", row)
			}
			continue
		}
		before := s.row(c.id)
		announced(c.id, c.action, "toast-"+c.action+"-"+c.id)
		restored(c.action, announced(c.id, "undo", "toast-undo-"+c.action+"-"+c.id), before)
		// The undo spent the move it held.
		message := s.moveReport(c.id, "again-"+c.action+"-"+c.id, reportBody("undo", s.row(c.id)["updated"])).
			refused(t, http.StatusConflict, "no_move_to_undo")
		if message != "the report on "+c.id+" holds no move to undo" {
			t.Errorf("a second undo of %s: %q", c.action, message)
		}
	}
}

// otherBook is a second open book's epic in weft, beside reportBook.
const otherBook = "weft/triage-book-0002"

// openBook writes id into weft as an open book's epic.
func (s *studio) openBook(id string) {
	s.t.Helper()
	writeTicketIn(s.t, s.central, "weft", &ticket.Ticket{
		ID: bare(id), Title: "Book " + bare(id), Status: ticket.StatusOpen, Type: ticket.TypeEpic, Priority: 2,
		Created: time.Now(), Updated: time.Now(), Extra: map[string]string{bookArtifactField: "art-" + bare(id)},
	})
}

// A groomed report filed into a book becomes a ticket of its epic, filed into
// another moves there, and filed into none has no parent, each deciding
// nothing; an undo puts the parent back, a parent changed since spends it,
// and the report is promoted after.
func TestReportBookChangedBeforePromote(t *testing.T) {
	s := newReportStudio(t)
	s.openBook(reportBook)
	s.openBook(otherBook)
	s.sync()
	before := s.row(groomedReport)
	if before["parent"] != nil || before["report"].(map[string]any)["book"] != nil {
		t.Fatalf("before any file: %v", before)
	}
	filed := func(book any, key string) {
		t.Helper()
		got := s.file(groomedReport, book, key)
		want, _ := book.(string)
		if got["status"] != "backlog" || got["parent"] != book || got["report"].(map[string]any)["book"] != book ||
			!sameReport(before, got, "book") || !toReview(s.row(groomedReport)) {
			t.Fatalf("filed into %v = status %v, parent %v, report %v", book, got["status"], got["parent"], got["report"])
		}
		if stored := s.stored(groomedReport); stored.Parent != want || stored.Status != ticket.StatusBacklog {
			t.Fatalf("filed into %v, tk reads parent %q in %s", book, stored.Parent, stored.Status)
		}
	}
	filed(reportBook, "file-into")
	filed(otherBook, "file-other")
	filed(nil, "file-none")

	// A file undone puts the parent back.
	filed(reportBook, "file-again")
	filed(otherBook, "file-moved")
	undone := s.move(groomedReport, "undo", "undo-file")
	if undone["parent"] != reportBook || undone["report"].(map[string]any)["book"] != reportBook || !toReview(s.row(groomedReport)) {
		t.Fatalf("undo of a file = parent %v, report %v", undone["parent"], undone["report"])
	}

	// A parent another writer changed since spends the file's undo.
	filed(otherBook, "file-before-edit")
	stored := s.stored(groomedReport)
	stored.Parent = reportBook
	if err := s.tk().Update(stored); err != nil {
		t.Fatal(err)
	}
	message := s.moveReport(groomedReport, "undo-after-edit", reportBody("undo", s.row(groomedReport)["updated"])).
		refused(t, http.StatusConflict, "no_move_to_undo")
	if message != "the report on "+groomedReport+" holds no move to undo" {
		t.Errorf("undo after the parent changed: %q", message)
	}

	// A report in rework is filed too.
	if got := s.file(reworkReport, reportBook, "file-rework"); got["parent"] != reportBook || got["report"].(map[string]any)["state"] != "rework" {
		t.Errorf("filed in rework = parent %v, report %v", got["parent"], got["report"])
	}

	promoted := s.move(groomedReport, "promote", "promote")
	if promoted["status"] != "ready" || promoted["parent"] != reportBook || promoted["report"].(map[string]any)["decided"] == nil {
		t.Fatalf("promoted after filing = status %v, parent %v, report %v", promoted["status"], promoted["parent"], promoted["report"])
	}
}
