package weftremote

import (
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/ledger"
	"shuttle/internal/observer"
)

var ticketReopen = regexp.MustCompile(`^/v2/tickets/([^/]+)/([^/]+)/reopen$`)

// The contract's decisions on a reopen (§5.9).
const (
	reopenLeaveDone   = "leave_done"
	reopenSendToReady = "send_to_ready"
	reopenUndo        = "undo"
	// reopenVerb is editVerb for a decision on a reopen.
	reopenVerb = "decide on the reopen"
)

// The extra fields a reopened ticket carries once a person decides on the
// reopen: the move and when it was made. The move is also the one to undo,
// while the ticket holds the status it left.
const (
	reopenDecidedField   = "reopen-decided"
	reopenDecidedAtField = "reopen-decided-at"
)

// reopenLeaves is the status each decision leaves the ticket in.
var reopenLeaves = map[string]ticket.Status{reopenLeaveDone: ticket.StatusDone, reopenSendToReady: ticket.StatusReady}

type ticketReopenRequest struct {
	ContractVersion string     `json:"contract_version"`
	Action          string     `json:"action"`
	ReadUpdated     *time.Time `json:"read_updated"`
}

// handleTicketReopen is a person's decision on a reopen an observer made, or
// the undo of one (§5.9), written through pkg/ticket: the decision's fields and
// the ticket's status, and nothing else. Its refusals come in the contract's
// order, and each writes nothing.
func (s *Service) handleTicketReopen(w http.ResponseWriter, r *http.Request, project, slug string) {
	var on commitCatalog
	s.mutateV2Current(w, r, &on, func(body []byte, _ string) (v2Commit, error) {
		var req ticketReopenRequest
		if err := decodeV2(body, &req, "action", "read_updated"); err != nil {
			return refusedBy(err), nil
		}
		switch req.Action {
		case reopenLeaveDone, reopenSendToReady, reopenUndo:
		default:
			return refused("malformed", "action '%s' is not one of leave_done, send_to_ready, undo", req.Action), nil
		}
		if req.ReadUpdated == nil {
			return refused("malformed", "read_updated is null"), nil
		}
		return s.writeTicket(&on, project, slug, func(guard editGuard, tickets ticketStore, _ *catalog, id string) (bool, error) {
			return true, s.decideReopen(guard, tickets, id, *req.ReadUpdated, req.Action)
		})
	})
}

// decideReopen guards the ticket under the state lock, so no dispatch lands
// between the guard and the write, holds it as tk reads it now to what the
// client read, then makes the decision or its undo and writes the ticket
// through pkg/ticket's edit path. A reopen is the observer's receipt in tk,
// whether or not a held notebook still records its evidence.
func (s *Service) decideReopen(guard editGuard, tickets ticketStore, id string, read time.Time, move string) error {
	t, err := tickets.Get(id)
	if err != nil {
		return err
	}
	if _, ok := hasReceipt(t, observer.ReopenActionID); !ok {
		return &ledger.WeftRefusal{Code: "not_reopened", Message: fmt.Sprintf("%s was not reopened by an observer", id)}
	}
	if err := guard(id, reopenVerb); err != nil {
		return err
	}
	// The instant the host serves is to the millisecond.
	if !read.Equal(t.Updated.Truncate(time.Millisecond)) {
		return &ledger.WeftRefusal{Code: "revision_conflict", Message: fmt.Sprintf(
			"%s was updated at %s and the move read it at %s: read it again and decide again",
			id, formatTime(t.Updated), formatTime(read))}
	}
	if t.Extra == nil {
		t.Extra = map[string]string{}
	}
	decided := t.Extra[reopenDecidedField]
	if move == reopenUndo {
		left, ok := reopenLeaves[decided]
		switch {
		case !ok:
			return &ledger.WeftRefusal{Code: "no_move_to_undo", Message: fmt.Sprintf("the reopen of %s holds no move to undo", id)}
		case t.Status != left:
			return &ledger.WeftRefusal{Code: "no_move_to_undo", Message: fmt.Sprintf(
				"%s is %s and no longer holds the status its reopen's last move left it in", id, t.Status)}
		}
		delete(t.Extra, reopenDecidedField)
		delete(t.Extra, reopenDecidedAtField)
		t.Status = ticket.StatusOpen
	} else {
		switch {
		case decided != "":
			return &ledger.WeftRefusal{Code: "move_not_admitted", Message: fmt.Sprintf(
				"the reopen of %s was decided %s at %s: undo that move before making another", id, decided, t.Extra[reopenDecidedAtField])}
		case t.Status != ticket.StatusOpen:
			return &ledger.WeftRefusal{Code: "move_not_admitted", Message: fmt.Sprintf(
				"%s is %s, not open: its status was edited since the observer reopened it", id, t.Status)}
		}
		t.Extra[reopenDecidedField], t.Extra[reopenDecidedAtField] = move, formatTime(time.Now())
		t.Status = reopenLeaves[move]
	}
	if _, err := tickets.saveEdit(t, true); err != nil {
		// The file moved between the read above and the write, which wrote
		// nothing.
		if errors.Is(err, ticket.ErrConflict) {
			return &ledger.WeftRefusal{Code: "revision_conflict", Message: fmt.Sprintf(
				"%s changed in tk while the move was being written: read it again and decide again", id)}
		}
		return fmt.Errorf("decide on the reopen of %s: %w", id, err)
	}
	return nil
}
