package weftremote

import (
	"cmp"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/ledger"
	"shuttle/internal/runner"
)

var ticketReport = regexp.MustCompile(`^/v2/tickets/([^/]+)/([^/]+)/report$`)

const (
	reportMovesCapability = "report_moves"
	// reportVerb is editVerb for a report's move.
	reportVerb = "move its report"
)

// The contract's report moves (§5.8).
const (
	reportMovePromote = "promote"
	reportMoveKeep    = "keep"
	reportMoveRework  = "rework"
	reportMoveReturn  = "return"
	reportMoveClose   = "close"
	reportMoveFile    = "file"
	reportMoveUndo    = "undo"
)

// What each decision is called once made, as a refusal of another move names
// it.
var reportDecisions = map[string]string{
	reportMovePromote: "promoted", reportMoveKeep: "kept", reportMoveClose: "closed",
}

// The extra fields a report's ticket carries beside reportField: where the
// report stands and when it got there, the decision made on it, its last round
// with a reviewer's note, and the move a person can undo. Every move is a
// write of these, so it moves the ticket's updated (§5.8).
const (
	reportGroomedAtField = runner.ReportGroomedAtField
	reportReworkAtField  = "report-rework-at"
	reportDecidedField   = "report-decided"
	reportDecidedAtField = "report-decided-at"
	reportRoundField     = runner.ReportReworkRoundField
	reportUndoField      = runner.ReportUndoField
	reportStateRework    = "rework"
)

// reportMoved are the fields a move writes, and an undo puts back.
var reportMoved = []string{reportStateField, reportGroomedAtField, reportReworkAtField, reportDecidedField, reportDecidedAtField, reportRoundField}

// reportRecord is what a ticket row reads of a stored report: the person's
// words, the fields the sender recorded and when it was sent.
type reportRecord struct {
	Words  string          `json:"words"`
	Fields json.RawMessage `json:"fields"`
	SentAt string          `json:"sent_at"`
}

// reportUndo is the move a report holds to undo: the ticket's status before
// and after it, the moved fields before and after it, and its parent, the
// report's book, before and after it. A change of the fields or the parent
// since, by anyone, leaves After or ParentLeft unmatched, which spends it. A
// record written before moves carried the parent has neither, and its undo
// leaves the parent as it is.
type reportUndo struct {
	Move       string            `json:"move"`
	Status     ticket.Status     `json:"status"`
	Left       ticket.Status     `json:"left"`
	Before     map[string]string `json:"before"`
	After      map[string]string `json:"after"`
	Parent     *string           `json:"parent,omitempty"`
	ParentLeft *string           `json:"parent_left,omitempty"`
}

type ticketReportRequest struct {
	ContractVersion string          `json:"contract_version"`
	Action          string          `json:"action"`
	Book            json.RawMessage `json:"book"`
	Note            json.RawMessage `json:"note"`
	ReadUpdated     *time.Time      `json:"read_updated"`
}

// reportRecords is the stored report of each ticket that came from one, by
// the report's id. A ticket whose report is not stored on this host has none.
func (s *Service) reportRecords(tickets []*ticket.Ticket) (map[string]*reportRecord, error) {
	records := map[string]*reportRecord{}
	for _, t := range tickets {
		id := t.Extra[reportField]
		if id == "" {
			continue
		}
		r, err := s.reportRecord(id)
		if err != nil {
			return nil, err
		}
		if r != nil {
			records[id] = r
		}
	}
	return records, nil
}

// reportRecord is the stored report id as a row reads it, nil where none is
// stored.
func (s *Service) reportRecord(id string) (*reportRecord, error) {
	s.heldReportsMu.Lock()
	r := s.heldReports[id]
	s.heldReportsMu.Unlock()
	if r != nil {
		return r, nil
	}
	stored, err := s.store.SnagReport(id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	r = &reportRecord{}
	if err := json.Unmarshal(stored.Body, r); err != nil {
		return nil, fmt.Errorf("stored report %s does not decode: %w", id, err)
	}
	s.heldReportsMu.Lock()
	s.heldReports[id] = r
	s.heldReportsMu.Unlock()
	return r, nil
}

// reportRow is the report t came from (§5.8), nil where it came from none
// this host stores.
func (c *catalog) reportRow(t *ticket.Ticket) any {
	id := t.Extra[reportField]
	r := c.reports[id]
	if id == "" || r == nil {
		return nil
	}
	groomedAt, reworkAt, decided, book := c.reportMoves(t)
	return map[string]any{
		"id": id, "state": t.Extra[reportStateField], "words": r.Words, "fields": r.Fields, "sent_at": r.SentAt,
		"groomed_at": groomedAt, "rework_at": reworkAt, "decided": decided, "book": book,
	}
}

// reportMoves are the fields a report's or a finding's moves write, as a row
// serves them (§5.8, §5.9), each nil where t carries none. Its book is its
// parent where that is an open book's epic.
func (c *catalog) reportMoves(t *ticket.Ticket) (groomedAt, reworkAt, decided, book any) {
	if at := t.Extra[reportGroomedAtField]; at != "" {
		groomedAt = at
	}
	if at := t.Extra[reportReworkAtField]; at != "" {
		reworkAt = at
	}
	if move := t.Extra[reportDecidedField]; move != "" {
		decided = map[string]any{"move": move, "at": t.Extra[reportDecidedAtField]}
	}
	if t.Parent != "" {
		ns, _ := ticket.ParseNamespacedID(t.ID)
		parent := ticket.QualifyRef(ns, t.Parent)
		if epic, ok := c.snap.Get(parent); ok && bookIssue(epic) == "" {
			book = parent
		}
	}
	return groomedAt, reworkAt, decided, book
}

// handleTicketReport is a person's move on the report a ticket came from
// (§5.8), or on the finding an observer opened it as (§5.9), written through
// pkg/ticket: the report's fields and, where the move changes them, the
// ticket's status and parent, and nothing else. Its refusals come in the
// contract's order, and each writes nothing. A rework with a note is a round:
// it is stored ahead of the ticket's write, which is then made outside the
// ledger transaction in either store, and the groomer runs on it.
func (s *Service) handleTicketReport(w http.ResponseWriter, r *http.Request, project, slug string) {
	var on commitCatalog
	var round string
	s.mutateV2Current(w, r, &on, func(body []byte, _ string) (v2Commit, error) {
		var req ticketReportRequest
		if err := decodeV2(body, &req, "action", "read_updated"); err != nil {
			return refusedBy(err), nil
		}
		switch req.Action {
		case reportMovePromote, reportMoveKeep, reportMoveRework, reportMoveReturn, reportMoveClose, reportMoveFile, reportMoveUndo:
		default:
			return refused("malformed", "action '%s' is not one of promote, keep, rework, return, close, undo", req.Action), nil
		}
		// A file's book is the epic it names, or "" for its null: none.
		var book string
		switch {
		case req.Action != reportMoveFile && req.Book != nil:
			return refused("malformed", "a %s names no book: only file carries one", req.Action), nil
		case req.Action == reportMoveFile && req.Book == nil:
			return refused("malformed", "a file names its book, or null for none"), nil
		case req.Book != nil && string(req.Book) != "null":
			var ok bool
			if book, ok = reportString(req.Book); !ok || !failsTicket.MatchString(book) {
				return refused("malformed", "a file's book is not <project>/<slug> or null"), nil
			}
		}
		note, refusal := reworkNote(req.Action, req.Note)
		if refusal != "" {
			return refused("malformed", "%s", refusal), nil
		}
		if req.ReadUpdated == nil {
			return refused("malformed", "read_updated is null"), nil
		}
		if note != "" && !s.served(reworkNotesCapability) {
			message, _ := s.notServedMessage(s.capabilities(), reworkNotesCapability)
			return refused("capability_not_served", "%s; nothing written", message), nil
		}
		on.ahead = note != ""
		commit, err := s.writeTicket(&on, project, slug, func(guard editGuard, tickets ticketStore, c *catalog, id string) (bool, error) {
			var err error
			round, err = s.moveReport(guard, tickets, c, id, *req.ReadUpdated, reportMove{req.Action, book, note})
			return true, err
		})
		if err != nil || note == "" {
			return commit, err
		}
		return func(tx *ledger.WeftTx) (v2Outcome, error) {
			outcome, err := commit(tx)
			if err != nil {
				return outcome, err
			}
			moved := outcome.fields["ticket"].(map[string]any)
			return outcome, tx.RecordReworkMade(round, moved["updated"].(string))
		}, nil
	})
	// Whatever the request was answered: a write whose answer was lost may be on
	// the ticket.
	if round != "" {
		s.wakeGroomer()
	}
}

// reportMove is a move as its request names it: book is a file's epic and note
// a rework's, each "" for none.
type reportMove struct{ action, book, note string }

// moveReport guards the ticket under the state lock, so no dispatch lands
// between the guard and the write, holds it as tk reads it now to what the
// client read, then makes the move and writes the ticket through
// pkg/ticket's edit path. It is the id of the round a noted rework stored,
// whether or not its ticket was then written.
func (s *Service) moveReport(guard editGuard, tickets ticketStore, c *catalog, id string, read time.Time, move reportMove) (string, error) {
	t, err := tickets.Get(id)
	if err != nil {
		return "", err
	}
	_, opened := observerFinding(t)
	switch reported := c.reports[t.Extra[reportField]] != nil; {
	case !reported && opened && move.note != "":
		return "", &ledger.WeftRefusal{Code: "not_a_report", Message: fmt.Sprintf(
			"%s is a finding, which no groomer wrote: a rework of it carries no note", id)}
	case !reported && !opened:
		return "", &ledger.WeftRefusal{Code: "not_a_report", Message: fmt.Sprintf(
			"%s did not come from a report: edit its status instead", id)}
	}
	if t.Extra == nil {
		t.Extra = map[string]string{}
	}
	if err := guard(id, reportVerb); err != nil {
		return "", err
	}
	// The instant the host serves is to the millisecond.
	if !read.Equal(t.Updated.Truncate(time.Millisecond)) {
		return "", &ledger.WeftRefusal{Code: "revision_conflict", Message: fmt.Sprintf(
			"%s was updated at %s and the move read it at %s: read it again and decide again",
			id, formatTime(t.Updated), formatTime(read))}
	}
	if move.book != "" {
		if epic, ok := c.snap.Get(move.book); !ok || bookIssue(epic) != "" {
			return "", &ledger.WeftRefusal{Code: "book_not_found", Message: fmt.Sprintf(
				"no open book has the epic %s: file the report into an open book or into none", move.book)}
		}
	}
	round := &ledger.ReworkRound{}
	if move.note != "" {
		if round, err = newReworkRound(t, move.note); err != nil {
			return "", err
		}
	}
	found := t.Status
	if move.action == reportMoveUndo {
		err = undoReportMove(t)
	} else {
		err = makeReportMove(t, move.action, move.book, round.ID)
	}
	if err != nil {
		return "", err
	}
	if move.note != "" {
		if err := s.store.PutReworkRound(round); err != nil {
			return "", err
		}
	}
	if _, err := tickets.saveEdit(t, t.Status != found); err != nil {
		// The file moved between the read above and the write, which wrote
		// nothing.
		if errors.Is(err, ticket.ErrConflict) {
			return "", &ledger.WeftRefusal{Code: "revision_conflict", Message: fmt.Sprintf(
				"%s changed in tk while the move was being written: read it again and decide again", id)}
		}
		return round.ID, fmt.Errorf("move the report on %s: %w", id, err)
	}
	return round.ID, nil
}

// makeReportMove is a move but undo on t, refused where the report or the
// ticket's status does not admit it, and recorded as the move to undo. book is
// a file's epic and round a noted rework's, each "" for none.
func makeReportMove(t *ticket.Ticket, move, book, round string) error {
	// A finding carries no state until a move writes one: it is groomed from
	// its opening (§5.9).
	id, state := t.ID, cmp.Or(t.Extra[reportStateField], reportStateGroomed)
	refuse := func(format string, args ...any) error {
		return &ledger.WeftRefusal{Code: "move_not_admitted", Message: fmt.Sprintf(format, args...)}
	}
	switch decided := t.Extra[reportDecidedField]; {
	case state == reportStateGrooming:
		return refuse("the report on %s is being groomed: %s waits until it is groomed", id, move)
	case move == reportMoveReturn && state != reportStateRework:
		return refuse("the report on %s is %s, not in rework: return brings back a report in rework", id, state)
	case move != reportMoveReturn && move != reportMoveFile && state == reportStateRework:
		return refuse("the report on %s is in rework: %s waits until it is returned", id, move)
	case decided != "":
		return refuse("the report on %s was %s at %s: undo that move before making another",
			id, reportDecisions[decided], t.Extra[reportDecidedAtField])
	case t.Status != ticket.StatusBacklog:
		return refuse("%s is %s, not backlog: its status was edited since it was groomed, and a report moves only while its ticket is in backlog",
			id, t.Status)
	}
	parent := reportParent(t)
	undo := reportUndo{Move: move, Status: t.Status, Before: reportFields(t), Parent: &parent}
	now := formatTime(time.Now())
	switch move {
	case reportMovePromote, reportMoveKeep, reportMoveClose:
		t.Extra[reportDecidedField], t.Extra[reportDecidedAtField] = move, now
		switch move {
		case reportMovePromote:
			t.Status = ticket.StatusReady
		case reportMoveClose:
			t.Status = ticket.StatusClosed
		}
	case reportMoveRework:
		if round != "" {
			t.Extra[reportStateField], t.Extra[reportRoundField] = reportStateGrooming, round
			delete(t.Extra, reportGroomedAtField)
			break
		}
		t.Extra[reportStateField], t.Extra[reportReworkAtField] = reportStateRework, now
	case reportMoveReturn:
		t.Extra[reportStateField], t.Extra[reportGroomedAtField] = reportStateGroomed, now
		delete(t.Extra, reportReworkAtField)
	case reportMoveFile:
		t.Parent = book
	}
	left := reportParent(t)
	undo.Left, undo.After, undo.ParentLeft = t.Status, reportFields(t), &left
	doc, err := json.Marshal(undo)
	if err != nil {
		return err
	}
	t.Extra[reportUndoField] = string(doc)
	return nil
}

// undoReportMove puts t's report, status and parent back as the move it holds
// to undo found them, and spends it. It is refused where the report holds
// none, the report changed since, or the ticket no longer holds the status
// the move left it in.
func undoReportMove(t *ticket.Ticket) error {
	var undo reportUndo
	raw := t.Extra[reportUndoField]
	if raw == "" && t.Extra[reportStateField] == reportStateGrooming && t.Extra[reportRoundField] != "" {
		return &ledger.WeftRefusal{Code: "no_move_to_undo", Message: fmt.Sprintf(
			"the report on %s holds no move to undo: its groomer has started", t.ID)}
	}
	if raw == "" || json.Unmarshal([]byte(raw), &undo) != nil || !maps.Equal(undo.After, reportFields(t)) ||
		undo.ParentLeft != nil && *undo.ParentLeft != reportParent(t) {
		return &ledger.WeftRefusal{Code: "no_move_to_undo", Message: fmt.Sprintf(
			"the report on %s holds no move to undo", t.ID)}
	}
	if t.Status != undo.Left {
		return &ledger.WeftRefusal{Code: "no_move_to_undo", Message: fmt.Sprintf(
			"%s is %s and no longer holds the status its report's last move left it in", t.ID, t.Status)}
	}
	for _, field := range reportMoved {
		delete(t.Extra, field)
	}
	maps.Copy(t.Extra, undo.Before)
	delete(t.Extra, reportUndoField)
	t.Status = undo.Status
	if undo.Parent != nil {
		t.Parent = *undo.Parent
	}
	return nil
}

// reportParent is t's parent qualified, as a move records it, or "".
func reportParent(t *ticket.Ticket) string {
	ns, _ := ticket.ParseNamespacedID(t.ID)
	return ticket.QualifyRef(ns, t.Parent)
}

// reportFields are the moved fields t carries.
func reportFields(t *ticket.Ticket) map[string]string {
	fields := map[string]string{}
	for _, field := range reportMoved {
		if value, ok := t.Extra[field]; ok {
			fields[field] = value
		}
	}
	return fields
}
