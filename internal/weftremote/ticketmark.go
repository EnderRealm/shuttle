package weftremote

import (
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/ledger"
)

var ticketMark = regexp.MustCompile(`^/v2/tickets/([^/]+)/([^/]+)/mark$`)

// The contract's mark actions (§5.9): each but undo is the tk mark result of
// the same name.
const (
	markActionDone      = string(ticket.MarkDone)
	markActionFailed    = string(ticket.MarkFailed)
	markActionNotNeeded = string(ticket.MarkNotNeeded)
	markActionUndo      = "undo"
)

// tk requires a note on every action, and an undo carries none.
const unmarkNote = "Mark undone."

type ticketMarkRequest struct {
	ContractVersion string     `json:"contract_version"`
	Action          string     `json:"action"`
	Note            *string    `json:"note"`
	ReadUpdated     *time.Time `json:"read_updated"`
}

// handleTicketMark is a person's mark on a generic ticket, or the undo of one
// (§5.9), written through pkg/ticket's mark and unmark, which record who gave
// it and on which host. Its refusals come in the contract's order, and each
// writes nothing.
func (s *Service) handleTicketMark(w http.ResponseWriter, r *http.Request, project, slug string) {
	var on commitCatalog
	s.mutateV2Current(w, r, &on, func(body []byte, key string) (v2Commit, error) {
		var req ticketMarkRequest
		if err := decodeV2(body, &req, "action", "note", "read_updated"); err != nil {
			return refusedBy(err), nil
		}
		// The action's id in tk is the request's, so a retry whose first
		// answer was lost with its ledger commit is the same action.
		action := ticket.ActionRequest{ActionID: "weft-mark-" + ledger.BodySHA(slices.Concat([]byte(key), []byte{0}, body))}
		switch req.Action {
		case markActionDone, markActionFailed, markActionNotNeeded:
			if req.Note == nil || strings.TrimSpace(*req.Note) == "" {
				return refused("malformed", "a mark carries a note"), nil
			}
			action.Transition, action.Mark, action.Note = ticket.TransitionMark, ticket.MarkResult(req.Action), *req.Note
		case markActionUndo:
			if req.Note != nil {
				return refused("malformed", "an undo carries no note"), nil
			}
			action.Transition, action.Note = ticket.TransitionUnmark, unmarkNote
		default:
			return refused("malformed", "action '%s' is not one of done, failed, not_needed, undo", req.Action), nil
		}
		if req.ReadUpdated == nil {
			return refused("malformed", "read_updated is null"), nil
		}
		return s.writeTicket(&on, project, slug, func(_ editGuard, tickets ticketStore, _ *catalog, id string) (bool, error) {
			action.ID = id
			return true, s.markTicket(tickets, *req.ReadUpdated, action)
		})
	})
}

// markTicket holds the ticket as tk reads it now to what the client read, then
// applies the mark or unmark against that read. A generic ticket is never
// eligible, so no run or entry holds it and §5.4's guard has nothing to refuse.
func (s *Service) markTicket(tickets ticketStore, read time.Time, action ticket.ActionRequest) error {
	id := action.ID
	t, err := tickets.Get(id)
	if err != nil {
		return err
	}
	if t.Type == ticket.TypeEpic || ticket.WorkflowKindOf(t) != ticket.WorkflowGeneric {
		return &ledger.WeftRefusal{Code: "not_generic", Message: fmt.Sprintf(
			"%s is a coding ticket, not a generic one: a coding ticket finishes by landing", id)}
	}
	// An action tk has already applied moved the ticket itself, so neither the
	// read nor its status is held against its retry: tk answers it as recorded.
	if !slices.ContainsFunc(t.Actions, func(r ticket.ActionReceipt) bool {
		return r.Kind == ticket.ReceiptApply && r.ID == action.ActionID
	}) {
		// The instant the host serves is to the millisecond.
		if !read.Equal(t.Updated.Truncate(time.Millisecond)) {
			return &ledger.WeftRefusal{Code: "revision_conflict", Message: fmt.Sprintf(
				"%s was updated at %s and the mark read it at %s: read it again and decide again",
				id, formatTime(t.Updated), formatTime(read))}
		}
		// tk would mark a finished ticket again; the contract has its mark
		// undone first.
		if action.Transition == ticket.TransitionMark && (t.Status == ticket.StatusDone || t.Status == ticket.StatusClosed) {
			return &ledger.WeftRefusal{Code: "move_not_admitted", Message: fmt.Sprintf(
				"%s is %s: undo its mark before marking it again", id, t.Status)}
		}
	}
	action.Precondition = t.Precondition()
	err = tickets.applyAction(action)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ticket.ErrConflict):
		// The file moved between the read above and the write, which wrote
		// nothing.
		return &ledger.WeftRefusal{Code: "revision_conflict", Message: fmt.Sprintf(
			"%s changed in tk while the mark was being written: read it again and decide again", id)}
	case errors.Is(err, ticket.ErrTransitionNotPermitted) && action.Transition == ticket.TransitionUnmark:
		if ticket.LastMark(t) == nil {
			return &ledger.WeftRefusal{Code: "no_move_to_undo", Message: fmt.Sprintf("%s holds no mark to undo", id)}
		}
		return &ledger.WeftRefusal{Code: "no_move_to_undo", Message: fmt.Sprintf(
			"%s is %s and no longer holds the status its last mark left it in", id, t.Status)}
	}
	return fmt.Errorf("mark %s: %w", id, err)
}
