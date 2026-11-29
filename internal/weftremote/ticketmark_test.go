package weftremote

import (
	"encoding/json"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"
)

// The fixtures' step done by hand, and the coding ticket their not_generic
// refusal names.
const (
	markedStep   = "ticket/restart-tk-watcher-5b2e"
	codingTicket = "ticket/add-testing-status-7f73"
)

// newMarkStudio is a host whose tk store holds a ready generic step and a
// ready coding ticket, with tk's lock and mutation log under the test's root.
func newMarkStudio(t *testing.T) *studio {
	t.Helper()
	s := newStudio(t)
	t.Setenv("HOME", s.root)
	updated := time.Date(2026, 10, 2, 17, 5, 12, 0, time.UTC)
	for _, tk := range []*ticket.Ticket{
		{ID: bare(markedStep), Title: "Restart the tk watcher", Status: ticket.StatusReady, Type: ticket.TypeFeature,
			Priority: 2, WorkflowKind: ticket.WorkflowGeneric, Created: updated.Add(-time.Hour), Updated: updated},
		{ID: bare(codingTicket), Title: "Add a testing status", Status: ticket.StatusReady, Type: ticket.TypeFeature,
			Priority: 2, Body: criterionBody, Created: updated.Add(-time.Hour), Updated: updated},
	} {
		writeTicketIn(t, s.central, "ticket", tk)
	}
	s.sync()
	return s
}

func (s *studio) mark(id, key, body string) response {
	s.t.Helper()
	rec := s.request(s.t, http.MethodPost, "/v2/tickets/"+id+"/mark", key, body)
	doc, _ := decode(s.t, rec.Body.Bytes()).(map[string]any)
	return response{code: rec.Code, replayed: rec.Header().Get("Idempotent-Replayed") == "true", body: doc, raw: rec.Body.String()}
}

func markBody(action string, note, updated any) string {
	doc, _ := json.Marshal(map[string]any{
		"contract_version": ServiceVersion, "action": action, "note": note, "read_updated": updated,
	})
	return string(doc)
}

// markRequestNote is the note ticket-mark-request-<action>.json carries.
func markRequestNote(t *testing.T, action string) string {
	t.Helper()
	var request struct{ Note string }
	fixtureJSON(t, "ticket-mark-request-"+action+".json", &request)
	return request.Note
}

func TestBookMarkDone(t *testing.T) {
	s := newMarkStudio(t)
	note := markRequestNote(t, "done")
	r := s.mark(markedStep, "done", markBody("done", note, s.row(markedStep)["updated"]))
	if r.code != http.StatusOK {
		t.Fatalf("status %d: %s", r.code, r.raw)
	}
	got := r.body["ticket"].(map[string]any)
	if got["status"] != "done" {
		t.Fatalf("%s after its mark = %v", markedStep, got)
	}
	if after := s.get("/v2/tickets/" + markedStep)["ticket"]; after.(map[string]any)["status"] != "done" {
		t.Errorf("GET after the mark = %v", after)
	}

	stored := s.stored(markedStep)
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	last := ticket.LastMark(stored)
	if stored.Status != ticket.StatusDone || len(stored.Marks) != 1 || last.Result != ticket.MarkDone ||
		last.Note != note || last.Prior != ticket.StatusReady || len(stored.Actions) != 1 {
		t.Fatalf("%s as tk reads it = %+v", markedStep, stored)
	}
	// The person is the store's declared source, the writer its receipt
	// names; the device is the host that recorded the mark.
	if last.By == "" || last.By != stored.Actions[0].Source {
		t.Errorf("mark by %q, receipt source %q", last.By, stored.Actions[0].Source)
	}
	if last.Host != host {
		t.Errorf("mark host %q, want %q", last.Host, host)
	}
}

func TestBookMarkNeedsNote(t *testing.T) {
	s := newMarkStudio(t)
	updated := s.row(markedStep)["updated"]
	file, seq := s.ticketFile(markedStep), s.asOf()
	want := s.fixtureMessage("error-ticket-mark-no-note.json")
	for _, action := range []string{"done", "failed", "not_needed"} {
		for name, note := range map[string]any{"no note": nil, "blank note": " \n\t"} {
			message := s.mark(markedStep, action+"-"+name, markBody(action, note, updated)).refused(t, http.StatusBadRequest, "malformed")
			if message != want {
				t.Errorf("%s with %s: message %q, want %q", action, name, message, want)
			}
		}
	}
	if string(s.ticketFile(markedStep)) != string(file) || s.asOf() != seq {
		t.Fatalf("a refused mark wrote: stream %d -> %d, file %s", seq, s.asOf(), s.ticketFile(markedStep))
	}
	if stored := s.stored(markedStep); stored.Status != ticket.StatusReady || len(stored.Marks) != 0 {
		t.Fatalf("%s after refused marks = %+v", markedStep, stored)
	}
}

func TestBookMarkUndo(t *testing.T) {
	s := newMarkStudio(t)
	for _, c := range []struct{ action, fixture string }{{"not_needed", "not-needed"}, {"failed", "failed"}, {"done", "done"}} {
		action, note := c.action, markRequestNote(t, c.fixture)
		marked := s.mark(markedStep, "mark-"+action, markBody(action, note, s.row(markedStep)["updated"]))
		if marked.code != http.StatusOK {
			t.Fatalf("%s: status %d: %s", action, marked.code, marked.raw)
		}
		read := marked.body["ticket"].(map[string]any)["updated"]
		r := s.mark(markedStep, "undo-"+action, markBody("undo", nil, read))
		if r.code != http.StatusOK {
			t.Fatalf("undo of %s: status %d: %s", action, r.code, r.raw)
		}
		if got := r.body["ticket"].(map[string]any)["status"]; got != "ready" {
			t.Errorf("undo of %s answered status %v, want ready", action, got)
		}
		if stored := s.stored(markedStep); stored.Status != ticket.StatusReady || len(stored.Marks) != 0 {
			t.Fatalf("%s after the undo of %s = %+v", markedStep, action, stored)
		}
	}
}

func TestBookMarkRefusedOnCodingTicket(t *testing.T) {
	s := newMarkStudio(t)
	file, seq := s.ticketFile(codingTicket), s.asOf()
	r := s.mark(codingTicket, "coding", markBody("done", markRequestNote(t, "done"), s.row(codingTicket)["updated"]))
	message := r.refused(t, http.StatusConflict, "not_generic")
	if want := s.fixtureMessage("error-ticket-mark-not-generic.json"); message != want {
		t.Errorf("message %q, want %q", message, want)
	}
	if string(s.ticketFile(codingTicket)) != string(file) || s.asOf() != seq {
		t.Fatalf("a refused mark wrote: stream %d -> %d, file %s", seq, s.asOf(), s.ticketFile(codingTicket))
	}
	if stored := s.stored(codingTicket); stored.Status != ticket.StatusReady || len(stored.Marks) != 0 || len(stored.Notes) != 0 {
		t.Fatalf("%s after a refused mark = %+v", codingTicket, stored)
	}
}
