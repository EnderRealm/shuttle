package weftremote

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/ledger"
	"shuttle/internal/tkclient/tkservertest"
)

// The tickets the contract's corrections are made of, beside keptReport.
const (
	inboxReport  = "weft/example-inbox-order-6c8d"
	railTicket   = "weft/example-rail-wait-4e8b"
	epicTicket   = "weft/example-epic-1a2b"
	correctStale = "2026-10-01T08:00:00.000Z"
)

// Sections of a corrected ticket no correction writes.
const (
	designSection  = "## Design\n\nSort in the client.\n\n### Rejected\n\nSorting on the host."
	resultsSection = "## Test Results\n\nNone yet."
)

// correctStudio is newReportStudio's host with the tickets of the contract's
// corrections as their read fixtures have them, each with a design, test
// results and notes, and an epic.
type correctStudio struct {
	*studio
	server *tkservertest.Server
}

func newCorrectStudio(t *testing.T, hosted bool) *correctStudio {
	t.Helper()
	s := &correctStudio{studio: newReportStudio(t)}
	for _, name := range []string{"ticket-correct-read-report.json", "ticket-correct-read-backlog.json", "ticket-report-response-keep.json"} {
		s.writeRead(name, nil)
	}
	at := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	writeTicketIn(t, s.central, "weft", &ticket.Ticket{ID: bare(epicTicket), Title: "Epic", Status: ticket.StatusOpen, Type: ticket.TypeEpic,
		Priority: 2, Created: at, Updated: at})
	if hosted {
		s.server = host(t, s.central, s.tkConfig)
	}
	s.sync()
	return s
}

// writeRead writes the ticket a read fixture shows into tk, changed by edit.
func (s *correctStudio) writeRead(name string, edit func(*ticket.Ticket)) {
	s.t.Helper()
	var doc struct{ Ticket reportTicket }
	fixtureJSON(s.t, name, &doc)
	rt := doc.Ticket
	s.writeReport(rt, "")
	tk := s.stored(rt.ID)
	tk.ID = bare(rt.ID)
	rt.attach(s.t, tk)
	tk.Body = *rt.Description + "\n\n" + designSection + "\n\n## Acceptance Criteria\n\n" + *rt.Acceptance + "\n\n" + resultsSection + "\n"
	for i := range rt.NotesTotal {
		tk.Notes = append(tk.Notes, ticket.Note{Timestamp: tk.Created.Add(time.Duration(i) * time.Minute), Text: fmt.Sprintf("Note %d.", i)})
	}
	if edit != nil {
		edit(tk)
	}
	writeTicketIn(s.t, s.central, "weft", tk)
}

func (s *studio) correct(id, key, body string) response {
	s.t.Helper()
	rec := s.request(s.t, http.MethodPost, "/v2/tickets/"+id+"/correct", key, body)
	doc, _ := decode(s.t, rec.Body.Bytes()).(map[string]any)
	return response{code: rec.Code, replayed: rec.Header().Get("Idempotent-Replayed") == "true", body: doc, raw: rec.Body.String()}
}

// correctBody is a correction's body, nil for a field left as it is.
func correctBody(title, description, acceptance, updated any) string {
	doc, _ := json.Marshal(map[string]any{"contract_version": ServiceVersion, "title": title, "description": description,
		"acceptance": acceptance, "read_updated": updated})
	return string(doc)
}

// catalogEvents are the catalog events after seq, held to
// events-ticket-correct.sse's shape.
func (s *studio) catalogEvents(seq int64) []map[string]any {
	s.t.Helper()
	events, err := s.store.WeftEventsAfter(seq)
	if err != nil {
		s.t.Fatal(err)
	}
	shape := learn(fixtureEvents(s.t, "events-ticket-correct.sse")["catalog"]...)
	var found []map[string]any
	for _, e := range events {
		if e.Type != "catalog" {
			continue
		}
		doc := decode(s.t, e.Payload).(map[string]any)
		shape.check(s.t, "catalog", doc)
		found = append(found, doc)
	}
	return found
}

// sameTicket holds a served ticket to a fixture's, but for the times this host
// wrote it at.
func sameTicket(t *testing.T, fixture string, got map[string]any) {
	t.Helper()
	var doc map[string]any
	fixtureJSON(t, fixture, &doc)
	want := doc["ticket"].(map[string]any)
	if !recent(got["updated"]) {
		t.Errorf("%s: updated %v is not of this write", fixture, got["updated"])
	}
	undated := func(row map[string]any) map[string]any {
		copied := map[string]any{}
		for k, v := range row {
			copied[k] = v
		}
		delete(copied, "updated")
		if report, _ := row["report"].(map[string]any); report != nil {
			held := map[string]any{}
			for k, v := range report {
				held[k] = v
			}
			if decided, _ := report["decided"].(map[string]any); decided != nil && decided["move"] == reportMovePromote {
				held["decided"] = reportMovePromote
			}
			copied["report"] = held
		}
		return copied
	}
	if g, w := undated(got), undated(want); !reflect.DeepEqual(g, w) {
		t.Errorf("answered %v\nwant, as %s has it, %v", g, fixture, w)
	}
}

// The contract's three corrections, each sent as its request fixture is and
// answered as its response fixture, in one write and one catalog event, and
// taken back with the corrected text kept.
func TestTicketCorrectWritesTextAndReady(t *testing.T) {
	for _, hosted := range []bool{false, true} {
		t.Run(map[bool]string{false: "local", true: "hosted"}[hosted], func(t *testing.T) {
			s := newCorrectStudio(t, hosted)
			for _, c := range []struct {
				id, read, request, response string
				undo                        func() response
				undone                      string
			}{
				{inboxReport, "ticket-correct-read-report.json", "ticket-correct-request-report.json", "ticket-correct-response-report.json",
					func() response {
						var request map[string]any
						fixtureJSON(t, "ticket-report-request-undo-correct.json", &request)
						return s.moveReport(inboxReport, "undo-report", reportBody(request["action"].(string), s.row(inboxReport)["updated"]))
					}, "ticket-report-response-undo-correct.json"},
				{railTicket, "ticket-correct-read-backlog.json", "ticket-correct-request-backlog.json", "ticket-correct-response-backlog.json",
					func() response {
						return s.edit(railTicket, "undo-backlog", string(fixtureBytes(t, "ticket-edit-request-undo-correct.json")))
					}, "ticket-edit-response-undo-correct.json"},
				{keptReport, "ticket-report-response-keep.json", "ticket-correct-request-kept.json", "ticket-correct-response-kept.json", nil, ""},
			} {
				var read map[string]any
				fixtureJSON(t, c.read, &read)
				before := s.get("/v2/tickets/" + c.id)["ticket"].(map[string]any)
				if !reflect.DeepEqual(before, read["ticket"]) {
					t.Fatalf("%s reads %v\nwant, as %s has it, %v", c.id, before, c.read, read["ticket"])
				}
				was := s.stored(c.id)
				seq, revision := s.asOf(), s.revision("weft")

				body := string(fixtureBytes(t, c.request))
				r := s.correct(c.id, "correct-"+c.id, body)
				r.expect(t, http.StatusOK, c.response)
				got := r.body["ticket"].(map[string]any)
				sameTicket(t, c.response, got)
				if after := s.get("/v2/tickets/" + c.id)["ticket"]; !reflect.DeepEqual(after, got) {
					t.Errorf("GET after the correction = %v, the correction answered %v", after, got)
				}
				events := s.catalogEvents(seq)
				if len(events) != 1 || events[0]["project"] != "weft" || events[0]["catalog_revision"] != float64(revision+1) ||
					r.body["as_of"].(float64) < events[0]["seq"].(float64) || s.revision("weft") != revision+1 {
					t.Errorf("%s: catalog events %v after revision %d, answered as of %v; want one", c.id, events, revision, r.body["as_of"])
				}

				// Everything but the text, the status and the decision is as it was.
				now := s.stored(c.id)
				if report, _ := got["report"].(map[string]any); report != nil && read["ticket"].(map[string]any)["report"].(map[string]any)["decided"] == nil {
					if !recent(report["decided"].(map[string]any)["at"]) {
						t.Errorf("%s was promoted at %v, not by this write", c.id, report["decided"])
					}
				}
				for _, section := range []string{designSection, resultsSection} {
					if strings.Count(now.Body, section) != 1 {
						t.Errorf("%s no longer holds %q as it was:\n%s", c.id, section, now.Body)
					}
				}
				kept, original := *now, *was
				for _, tk := range []*ticket.Ticket{&kept, &original} {
					tk.Title, tk.Body, tk.Status, tk.Updated = "", "", "", time.Time{}
					extra := map[string]string{}
					for key, value := range tk.Extra {
						if key != reportUndoField && key != reportDecidedField && key != reportDecidedAtField {
							extra[key] = value
						}
					}
					tk.Extra = extra
				}
				if g, w := serialized(t, &kept), serialized(t, &original); g != w {
					t.Errorf("the correction changed more of %s than its text:\n%s\nwas\n%s", c.id, g, w)
				}

				if again := s.correct(c.id, "correct-"+c.id, body); !again.replayed || again.raw != r.raw {
					t.Errorf("a retry under its key = %v %s", again.replayed, again.raw)
				}
				if c.undo == nil {
					continue
				}
				undone := c.undo()
				undone.expect(t, http.StatusOK, c.undone)
				sameTicket(t, c.undone, undone.body["ticket"].(map[string]any))

				// The first request, sent again after its undo, is answered as it was
				// and writes nothing.
				file, seq := s.ticketFile(c.id), s.asOf()
				if again := s.correct(c.id, "correct-"+c.id, body); !again.replayed || again.raw != r.raw {
					t.Errorf("a retry after the undo = %v %s", again.replayed, again.raw)
				}
				if string(s.ticketFile(c.id)) != string(file) || s.asOf() != seq {
					t.Errorf("a replay wrote %s", c.id)
				}
				// Corrected again from the backlog.
				s.correct(c.id, "again-"+c.id, correctBody("Another title", nil, nil, s.row(c.id)["updated"])).expect(t, http.StatusOK, c.response)
			}
			if string(fixtureBytes(t, "ticket-correct-response-replayed.json")) != string(fixtureBytes(t, "ticket-correct-response-report.json")) {
				t.Error("ticket-correct-response-replayed.json is not the first response")
			}
		})
	}
}

// A field given alone leaves the other two byte for byte, a tk server is sent
// the fields that changed and no others, and stores what a local store does.
func TestTicketCorrectWritesOnlyTheFieldGiven(t *testing.T) {
	var read map[string]any
	fixtureJSON(t, "ticket-correct-read-backlog.json", &read)
	for _, c := range []struct{ field, value string }{
		{"title", "Another title"},
		// What tk trims at a field's ends is trimmed in either store.
		{"description", "\n\n  Another why.\n\n## Background\n\nWith a heading.  \n\n## Notes\n\nNot a note's time.\n\n"},
		{"acceptance", "\n- One.\n  verify: go test ./...\n- Two.\n   unverifiable: by hand\n\n"},
	} {
		t.Run(c.field, func(t *testing.T) {
			correct := func(s *correctStudio) string {
				t.Helper()
				updated := s.row(railTicket)["updated"]
				fields := map[string]any{"title": nil, "description": nil, "acceptance": nil}
				fields[c.field] = c.value
				before := s.stored(railTicket)
				r := s.correct(railTicket, "one", correctBody(fields["title"], fields["description"], fields["acceptance"], updated))
				r.expect(t, http.StatusOK, "ticket-correct-response-backlog.json")
				got := r.body["ticket"].(map[string]any)
				for field := range fields {
					want := read["ticket"].(map[string]any)[field]
					if field == c.field {
						want = strings.TrimSpace(c.value)
					}
					if got[field] != want {
						t.Errorf("%s = %q, want %q", field, got[field], want)
					}
				}
				after := s.stored(railTicket)
				if c.field == "title" && after.Body != before.Body {
					t.Errorf("a corrected title rewrote the body:\n%s\nwas\n%s", after.Body, before.Body)
				}
				return ticketState(t, after)
			}
			local := correct(newCorrectStudio(t, false))
			s := newCorrectStudio(t, true)
			var sent map[string]any
			onPost(s.server, 0, func(_ http.ResponseWriter, r *http.Request) bool {
				sent = readArgs(t, r)
				return false
			})
			if hosted := correct(s); hosted != local {
				t.Errorf("on the server %s\nwant, as in a local store, %s", hosted, local)
			}
			keys := map[string]bool{}
			for key := range sent {
				keys[key] = true
			}
			if want := map[string]bool{"id": true, "precondition": true, "source": true, "status": true, c.field: true}; !reflect.DeepEqual(keys, want) {
				t.Errorf("the server was sent %v, want %v", keys, want)
			}
		})
	}
}

// A finding nobody has decided is promoted by its correction, as a report is.
func TestTicketCorrectPromotesAFinding(t *testing.T) {
	o := newObservedStudio(t)
	o.child("weft/step-0002", ticket.StatusReady, 2)
	o.publish(bookEpic, "839fa46734d042f9", "Book", bookDoc(bookEpic, []string{"weft/step-0002"}))
	found, _, _ := o.find("verify-unverified")
	o.tick()
	before := o.listed(found)
	r := o.send(http.MethodPost, "/v2/tickets/"+found+"/correct", "correct", correctBody("Read a test: criterion as a person's", nil, nil, before["updated"]))
	r.expect(t, http.StatusOK, "ticket-report-response-finding-promote.json", "ticket.json")
	got := r.body["ticket"].(map[string]any)
	finding := func(row map[string]any) map[string]any {
		held := map[string]any{}
		for key, value := range row["observer"].(map[string]any) {
			held[key] = value
		}
		return held
	}
	was, now := finding(before), finding(got)
	decided, _ := now["decided"].(map[string]any)
	if got["status"] != "ready" || got["title"] != "Read a test: criterion as a person's" || decided["move"] != "promote" || !recent(decided["at"]) {
		t.Fatalf("corrected = status %v title %v observer %v", got["status"], got["title"], now)
	}
	delete(was, "decided")
	delete(now, "decided")
	if !reflect.DeepEqual(was, now) {
		t.Errorf("the correction left the finding %v, was %v", now, was)
	}
	undone := o.send(http.MethodPost, "/v2/tickets/"+found+"/report", "undo", reportBody("undo", got["updated"]))
	undone.expect(t, http.StatusOK)
	if row := undone.body["ticket"].(map[string]any); row["status"] != "backlog" || finding(row)["decided"] != nil || row["title"] != got["title"] {
		t.Errorf("undone = status %v title %v observer %v", row["status"], row["title"], row["observer"])
	}
}

// A correction of a report already decided spends the move it held to undo and
// changes nothing else of it.
func TestTicketCorrectSpendsAHeldUndo(t *testing.T) {
	s := newCorrectStudio(t, false)
	kept := s.move(closedReport, "keep", "keep")
	r := s.correct(closedReport, "correct", correctBody("Another title", nil, nil, kept["updated"]))
	r.expect(t, http.StatusOK, "ticket-correct-response-kept.json")
	got := r.body["ticket"].(map[string]any)
	if got["status"] != "ready" || !sameReport(kept, got) {
		t.Fatalf("corrected = status %v report %v, was %v", got["status"], got["report"], kept["report"])
	}
	// Back in the status the keep left it in, the keep is still not to undo.
	s.edit(closedReport, "back", editBody("backlog", nil, "ready", got["priority"])).expect(t, http.StatusOK)
	message := s.moveReport(closedReport, "undo", reportBody("undo", s.row(closedReport)["updated"])).refused(t, http.StatusConflict, "no_move_to_undo")
	if message != "the report on "+closedReport+" holds no move to undo" {
		t.Errorf("undo after the correction: %q", message)
	}
}

// A correction leaves the report's rework rounds as they were.
func TestTicketCorrectLeavesReworkRounds(t *testing.T) {
	onBothStores(t, func(t *testing.T, h *roundHost) {
		h.note("note", "Narrow it to the phone.")
		h.writeFixture(regroomFixture)
		h.pass(1)
		before := h.rounds()
		nextSecond()
		r := h.call(http.MethodPost, "/v2/tickets/"+h.id+"/correct", "secret-token", "correct",
			correctBody("The person's title", "The person's why.", "- The person's criterion.", h.detail()["updated"]))
		r.expect(t, http.StatusOK)
		if got := r.body["ticket"].(map[string]any); got["status"] != "ready" || got["title"] != "The person's title" {
			t.Fatalf("corrected = %v", got)
		}
		if after := h.rounds(); !reflect.DeepEqual(after, before) || len(after) != 1 {
			t.Errorf("rounds after the correction = %v, were %v", after, before)
		}
	})
}

// refusedCorrection holds a correction to being refused with message, and to
// leaving the ticket and the stream as they were, its replay included.
func (s *correctStudio) refusedCorrection(name, id, body string, status int, code, message string) {
	t := s.t
	t.Helper()
	var file []byte
	if !strings.Contains(id, "gone") {
		file = s.ticketFile(id)
	}
	seq := s.asOf()
	r := s.correct(id, "refuse-"+name, body)
	if got := r.refused(t, status, code); got != message {
		t.Errorf("%s: message %q, want %q", name, got, message)
	}
	if again := s.correct(id, "refuse-"+name, body); !again.replayed || again.raw != r.raw {
		t.Errorf("%s: replay = %v %s", name, again.replayed, again.raw)
	}
	if file != nil && string(s.ticketFile(id)) != string(file) {
		t.Errorf("%s: the refused correction rewrote %s", name, id)
	}
	if s.asOf() != seq {
		t.Errorf("%s: the refused correction moved the stream from %d to %d", name, seq, s.asOf())
	}
}

func TestTicketCorrectRefusals(t *testing.T) {
	for _, hosted := range []bool{false, true} {
		t.Run(map[bool]string{false: "local", true: "hosted"}[hosted], func(t *testing.T) {
			s := newCorrectStudio(t, false)
			// The fixtures' stale read was overtaken by a write at 18:41:25.
			s.writeRead("ticket-correct-read-report.json", func(tk *ticket.Ticket) {
				tk.Updated = time.Date(2026, 10, 2, 18, 41, 25, 0, time.UTC)
			})
			s.writeRead("ticket-correct-read-backlog.json", func(tk *ticket.Ticket) { tk.Status = ticket.StatusReady })
			if hosted {
				s.server = host(t, s.central, s.tkConfig)
			}
			s.sync()
			title := func(updated any) string { return correctBody("Another title", nil, nil, updated) }
			current := func(id string) string { return title(s.row(id)["updated"]) }
			notCurrent := func(id string) string {
				return id + " was updated at " + updatedOf(s.studio, id) + " and the correction read it at " + correctStale + ": read it again and decide again"
			}
			report := string(fixtureBytes(t, "ticket-correct-request-report.json"))
			for _, c := range []struct {
				name, id, body string
				status         int
				code, message  string
			}{
				{"body before ticket", "weft/example-gone-0c1d", correctBody(nil, nil, nil, correctStale), 400, "malformed",
					s.fixtureMessage("error-ticket-correct-no-field.json")},
				{"not found", "weft/example-gone-0c1d", report, 404, "ticket_not_found", s.fixtureMessage("error-ticket-correct-not-found.json")},
				{"stale", inboxReport, report, 409, "revision_conflict", s.fixtureMessage("error-ticket-correct-stale.json")},
				{"epic", epicTicket, current(epicTicket), 400, "malformed", s.fixtureMessage("error-ticket-correct-epic.json")},
				{"stale before epic", epicTicket, title(correctStale), 409, "revision_conflict", notCurrent(epicTicket)},
				{"grooming", groomingReport, current(groomingReport), 409, "move_not_admitted", s.fixtureMessage("error-ticket-correct-grooming.json")},
				{"stale before grooming", groomingReport, title(correctStale), 409, "revision_conflict", notCurrent(groomingReport)},
				{"rework", reworkReport, current(reworkReport), 409, "move_not_admitted", s.fixtureMessage("error-ticket-correct-rework.json")},
				{"not backlog", railTicket, current(railTicket), 409, "move_not_admitted", s.fixtureMessage("error-ticket-correct-not-backlog.json")},
				{"promoted", promotedReport, current(promotedReport), 409, "move_not_admitted",
					promotedReport + " is ready, not backlog: a correction acts only on a ticket in backlog"},
			} {
				s.refusedCorrection(c.name, c.id, c.body, c.status, c.code, c.message)
			}

			run := s.claim(promotedReport)
			s.runIDs["r-20261002T123544Z-6c1e9a3f"] = run.ID
			s.exec(`UPDATE weft_runs SET phase=? WHERE id=?`, ledger.WeftPhaseRunning, run.ID)
			s.sync()
			s.refusedCorrection("in flight, before stale", promotedReport, title(correctStale), 409, "ticket_in_flight",
				s.fixtureMessage("error-ticket-correct-in-flight.json"))

			// A report whose status was edited while it is in rework is refused for the
			// rework.
			row := s.row(reworkReport)
			s.edit(reworkReport, "edit-ready", editBody("ready", nil, "backlog", row["priority"])).expect(t, http.StatusOK)
			s.refusedCorrection("rework before status", reworkReport, current(reworkReport), 409, "move_not_admitted",
				s.fixtureMessage("error-ticket-correct-rework.json"))
			if s.server != nil {
				if sent := posts(s.server); len(sent) != 1 {
					t.Errorf("the tk server was sent %v, want the status edit alone", sent)
				}
			}
		})
	}
}

func TestTicketCorrectUnauthorized(t *testing.T) {
	s := newCorrectStudio(t, false)
	file, seq := s.ticketFile(inboxReport), s.asOf()
	for _, token := range []string{"", "Bearer wrong-token"} {
		req := httptest.NewRequest(http.MethodPost, "/v2/tickets/"+inboxReport+"/correct",
			strings.NewReader(string(fixtureBytes(t, "ticket-correct-request-report.json"))))
		req.Header.Set("Idempotency-Key", "unauthorized")
		if token != "" {
			req.Header.Set("Authorization", token)
		}
		rec := httptest.NewRecorder()
		s.service.ServeHTTP(rec, req)
		if doc := decode(t, rec.Body.Bytes()).(map[string]any); rec.Code != http.StatusUnauthorized || doc["error"].(map[string]any)["code"] != "unauthorized" {
			t.Errorf("auth %q = %d %s", token, rec.Code, rec.Body.String())
		}
	}
	if string(s.ticketFile(inboxReport)) != string(file) || s.asOf() != seq {
		t.Error("an unauthorized correction wrote")
	}
}

// Every request under one key is the first's, and the first's body under
// another key is stale by its own write.
func TestTicketCorrectSentAgain(t *testing.T) {
	s := newCorrectStudio(t, false)
	body := string(fixtureBytes(t, "ticket-correct-request-report.json"))
	s.correct(inboxReport, "first", body).expect(t, http.StatusOK)
	file, seq := s.ticketFile(inboxReport), s.asOf()

	s.correct(inboxReport, "first", strings.Replace(body, "waiting first", "waiting last", 1)).
		refused(t, http.StatusUnprocessableEntity, "idempotency_key_reused")
	updated := s.row(inboxReport)["updated"].(string)
	want := strings.Replace(s.fixtureMessage("error-ticket-correct-stale.json"), "2026-10-02T18:41:25.000Z", updated, 1)
	if got := s.correct(inboxReport, "second", body).refused(t, http.StatusConflict, "revision_conflict"); got != want {
		t.Errorf("the same body under a new key: %q, want %q", got, want)
	}
	s.correct(inboxReport, "third", strings.Replace(body, "2026-10-02T18:37:11.000Z", updated, 1)).
		refused(t, http.StatusConflict, "move_not_admitted")
	if string(s.ticketFile(inboxReport)) != string(file) || s.asOf() != seq {
		t.Error("a correction sent again wrote")
	}
}

// Every text a correction may not carry is refused from the body alone, named
// and never quoted, and is in no log.
func TestTicketCorrectRefusesInvalidText(t *testing.T) {
	s := newCorrectStudio(t, false)
	logs := s.capture()
	read := updatedOf(s.studio, railTicket)
	const secret = "zyzzyva"
	criterion := "- A " + secret + "."
	// The tags are split so no tool call that quotes this file ends early.
	closing, opening := "</"+"invoke>", "<"+"parameter name=\"title\">"
	envelope := func(field string) string {
		return "a correction's " + field + " ends in a fragment of a tool call, which tk does not store"
	}
	opens := func(line int) string {
		return strings.Replace(s.fixtureMessage("error-ticket-correct-description-heading.json"), "line 3", fmt.Sprintf("line %d", line), 1)
	}
	for _, c := range []struct{ name, body, message string }{
		{"blank", correctBody(nil, " \n\t", nil, read), s.fixtureMessage("error-ticket-correct-blank.json")},
		{"empty title", correctBody("", nil, nil, read), "a correction's title is not blank: send null to leave it as it is"},
		// The bound is on bytes.
		{"long description", correctBody(nil, strings.Repeat("é", maxCorrectedDescriptionBytes/2+1), nil, read), s.fixtureMessage("error-ticket-correct-too-long.json")},
		{"long title", correctBody(strings.Repeat("a", maxCorrectedTitleBytes+1), nil, nil, read),
			"a correction's title is at most 256 bytes of UTF-8, and this one is 257"},
		{"long acceptance", correctBody(nil, nil, "- "+strings.Repeat("a", maxCorrectedAcceptanceBytes-1), read),
			"a correction's acceptance is at most 16384 bytes of UTF-8, and this one is 16385"},
		{"title lines", correctBody(secret+"\n", nil, nil, read), s.fixtureMessage("error-ticket-correct-title-lines.json")},
		{"acceptance heading", correctBody(nil, nil, criterion+"\n- Two.\n\n## "+secret, read), s.fixtureMessage("error-ticket-correct-acceptance-heading.json")},
		{"carriage return in the title", correctBody(secret+"\r", nil, nil, read),
			"a correction's title holds a carriage return: a line ends in a line feed alone"},
		{"design heading", correctBody(nil, "## Designs of "+secret, nil, read), opens(1)},
		{"test results heading", correctBody(nil, secret+"\n## Test Results", nil, read), opens(2)},
		{"notes at once", correctBody(nil, secret+"\n## Notes\n***2026-10-02T18:40:00+01:00***", nil, read), opens(2)},
		// A description is judged as it is stored, its ends trimmed.
		{"indented heading first", correctBody(nil, "  ## Design\nNew why.", nil, read), opens(1)},
		{"indented heading after blank lines", correctBody(nil, "\n \n\t## Acceptance\nNew why.", nil, read), opens(3)},
		{"heading after blank lines, not the first", correctBody(nil, "\n\nNew why.\n## Test Results", nil, read), opens(4)},
		{"review log with trailing spaces last", correctBody(nil, "New why.\n## Review Log  ", nil, read), opens(2)},
		{"note time with trailing spaces last", correctBody(nil, "New why.\n## Notes\n**2026-10-02T18:40:00Z** \n", nil, read), opens(2)},
		{"later empty test", correctBody(nil, nil, criterion+"\n  test: look\n  test:", read), s.fixtureMessage("error-ticket-correct-empty-test.json")},
		{"empty verify ahead of a criterion", correctBody(nil, nil, "  verify:\n"+criterion, read),
			"the text before criterion 1 of a correction's acceptance has a verify: line with no command"},
		{"description envelope", correctBody(nil, secret+closing, nil, read), envelope("description")},
		{"acceptance envelope", correctBody(nil, nil, criterion+opening+"\n", read), envelope("acceptance")},
		{"no read", correctBody("Title", nil, nil, nil), "read_updated is null"},
		{"not UTF-8", strings.Replace(correctBody(secret, nil, nil, read), secret, secret+"\xff", 1), "the body is not UTF-8"},
	} {
		s.refusedCorrection(c.name, railTicket, c.body, 400, "malformed", c.message)
	}

	// The contract's own invalid requests, all of railTicket.
	negatives, err := filepath.Glob(filepath.Join(contractDir(t), "negative", "ticket-correct-request-*.json"))
	if err != nil || len(negatives) == 0 {
		t.Fatalf("no negative requests: %v", err)
	}
	messages := map[string]string{
		"acceptance-blank":       "a correction's acceptance is not blank: send null to leave it as it is",
		"acceptance-heading":     strings.Replace(s.fixtureMessage("error-ticket-correct-acceptance-heading.json"), "line 4", "line 3", 1),
		"carriage-return":        s.fixtureMessage("error-ticket-correct-carriage-return.json"),
		"description-acceptance": opens(3),
		"description-blank":      s.fixtureMessage("error-ticket-correct-blank.json"),
		"description-notes":      opens(3),
		"description-review-log": opens(3),
		"empty-test":             s.fixtureMessage("error-ticket-correct-empty-test.json"),
		"empty-verify":           s.fixtureMessage("error-ticket-correct-empty-verify.json"),
		"no-criteria":            s.fixtureMessage("error-ticket-correct-no-criteria.json"),
		"no-field":               s.fixtureMessage("error-ticket-correct-no-field.json"),
		"no-read":                "the body has no read_updated",
		"no-title":               "the body has no title",
		"status":                 `json: unknown field "status"`,
		"title-blank":            "a correction's title is not blank: send null to leave it as it is",
		"title-lines":            s.fixtureMessage("error-ticket-correct-title-lines.json"),
		"title-too-long":         "a correction's title is at most 256 bytes of UTF-8, and this one is 258",
		"two-markers":            s.fixtureMessage("error-ticket-correct-two-markers.json"),
	}
	for _, path := range negatives {
		name := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(path), "ticket-correct-request-"), ".json")
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		want, ok := messages[name]
		if !ok {
			t.Errorf("negative request %s has no expected refusal here", name)
			continue
		}
		s.refusedCorrection(name, railTicket, string(body), 400, "malformed", want)
	}
	for _, text := range []string{secret, "dispatched entry", "Read twice"} {
		if strings.Contains(logs.String(), text) {
			t.Errorf("the log quotes a correction's text %q:\n%s", text, logs.String())
		}
	}
}

// A body whose three fields are each at their bound, every byte escaped as
// JSON's longest spelling of it, is taken whole in either store.
func TestTicketCorrectTakesFullFields(t *testing.T) {
	escaped := func(text string) string {
		var b strings.Builder
		for _, c := range []byte(text) {
			fmt.Fprintf(&b, `\u%04x`, c)
		}
		return b.String()
	}
	title := strings.Repeat("t", maxCorrectedTitleBytes)
	description := strings.Repeat("d", maxCorrectedDescriptionBytes)
	acceptance := "- " + strings.Repeat("a", maxCorrectedAcceptanceBytes-2)
	for _, hosted := range []bool{false, true} {
		s := newCorrectStudio(t, hosted)
		body := fmt.Sprintf(`{"contract_version":%q,"title":"%s","description":"%s","acceptance":"%s","read_updated":%q}`,
			ServiceVersion, escaped(title), escaped(description), escaped(acceptance), updatedOf(s.studio, railTicket))
		r := s.correct(railTicket, "full", body)
		r.expect(t, http.StatusOK)
		if got := r.body["ticket"].(map[string]any); got["title"] != title || got["description"] != description || got["acceptance"] != acceptance {
			t.Errorf("hosted %v: the full fields were not stored as sent", hosted)
		}
	}
}

// This host serves the capability last of its list, and a host that does not
// refuses the route, conforms as it did and writes nothing.
func TestTicketCorrectCapability(t *testing.T) {
	s := newCorrectStudio(t, false)
	declared := func() (any, any) {
		service := s.get("/v2/service")["service"].(map[string]any)
		listed := service["capabilities"].([]any)
		return listed[len(listed)-1], service["conformance"]
	}
	entry := func(fixture string) map[string]any {
		var doc map[string]any
		fixtureJSON(t, fixture, &doc)
		listed := doc["service"].(map[string]any)["capabilities"].([]any)
		return listed[len(listed)-1].(map[string]any)
	}
	got, conforms := declared()
	if want := entry("service-ticket-correct.json"); !reflect.DeepEqual(got, any(want)) {
		t.Errorf("ticket_correct = %v, service-ticket-correct.json has %v", got, want)
	}

	served := developmentalCapabilities
	t.Cleanup(func() { developmentalCapabilities = served })
	older := entry("service-ticket-correct-not-served.json")
	developmentalCapabilities = append(append([]capability{}, served[:len(served)-1]...),
		capability{ID: ticketCorrectCapability, Reason: older["reason"].(string)})
	got, still := declared()
	if !reflect.DeepEqual(got, any(older)) || still != conforms {
		t.Errorf("not served = %v, conformance %v, was %v", got, still, conforms)
	}
	complete := []capability{{ID: "catalog"}, {ID: ticketCorrectCapability, Reason: "not served"}}
	if conformance(complete) != "complete" {
		t.Error("a host that serves every desktop capability and not ticket_correct is not complete")
	}
	file, seq := s.ticketFile(inboxReport), s.asOf()
	message := s.correct(inboxReport, "older", string(fixtureBytes(t, "ticket-correct-request-report.json"))).
		refused(t, http.StatusNotImplemented, "capability_not_served")
	want := strings.Replace(s.fixtureMessage("error-ticket-correct-not-served.json"), "complete conformance", conforms.(string)+" conformance", 1)
	if message+"; nothing written" != want {
		t.Errorf("not served: message %q, want %q", message, want)
	}
	if string(s.ticketFile(inboxReport)) != string(file) || s.asOf() != seq {
		t.Error("a correction that is not served wrote")
	}
}
