package weftremote

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"os"
	"strings"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/ledger"
	"shuttle/internal/tkclient"
)

// The operations of the tk server's /api the host writes tickets through.
const (
	tkEdit        = "ticket_edit"
	tkApplyAction = "ticket_apply_action"
	tkAttach      = "ticket_attach"
	tkDiscover    = "ticket_discover"
)

// ticketStore is where the host reads and writes a ticket: the local store, or
// on a hosted machine the tk server. What a write is judged on and what it
// changes are decided above it, once for both. A refusal is the error
// pkg/ticket has for it whichever answered.
type ticketStore interface {
	// Get is the ticket as tk reads it, the caller's to change and save.
	Get(id string) (*ticket.Ticket, error)
	Snapshot() (*ticket.Snapshot, error)
	// saveEdit is ticket.SaveEdit, held to the state Get read.
	saveEdit(t *ticket.Ticket, statusSet bool) ([]string, error)
	applyAction(req ticket.ActionRequest) error
	attach(id string, a ticket.Attachment) error
}

type localTickets struct{ *ticket.MultiStore }

func (l localTickets) saveEdit(t *ticket.Ticket, statusSet bool) ([]string, error) {
	return ticket.SaveEdit(l.MultiStore, t, statusSet)
}

func (l localTickets) applyAction(req ticket.ActionRequest) error {
	_, err := ticket.ApplyAction(l.MultiStore, req)
	return err
}

func (l localTickets) attach(id string, a ticket.Attachment) error {
	_, err := ticket.Mutate(l.MultiStore, id, func(t *ticket.Ticket) error { return ticket.SetAttachment(t, a) })
	return err
}

// hostedTickets is the tk server's tickets as snap read them, for the writes
// decided on that read. ctx bounds every request they make.
type hostedTickets struct {
	ctx    context.Context
	client *tkclient.Client
	snap   *ticket.Snapshot
}

// Get is a copy: the snapshot's own ticket is shared with every other reader.
// What an edit changes in place is Extra, so that is copied with it.
func (h *hostedTickets) Get(id string) (*ticket.Ticket, error) {
	held, ok := h.snap.Get(id)
	if !ok {
		return nil, fmt.Errorf("ticket %s not found", id)
	}
	t := *held
	t.Extra = maps.Clone(held.Extra)
	return &t, nil
}

func (h *hostedTickets) Snapshot() (*ticket.Snapshot, error) { return h.snap, nil }

// saveEdit sends what t changes of the ticket the snapshot holds and nothing
// else, on the precondition of that read. An edit has no action id: one whose
// answer was lost is refused as a conflict when retried, not applied twice.
func (h *hostedTickets) saveEdit(t *ticket.Ticket, statusSet bool) ([]string, error) {
	held, ok := h.snap.Get(t.ID)
	if !ok {
		return nil, fmt.Errorf("ticket %s not found", t.ID)
	}
	args := map[string]any{"id": t.ID, "precondition": t.Precondition()}
	if statusSet {
		args["status"] = t.Status
	}
	if t.Priority != held.Priority {
		args["priority"] = t.Priority
	}
	if t.Parent != held.Parent {
		args["parent"] = t.Parent
	}
	set := map[string]string{}
	for key, value := range t.Extra {
		if was, ok := held.Extra[key]; !ok || was != value {
			set[key] = value
		}
	}
	for key := range held.Extra {
		if _, ok := t.Extra[key]; !ok {
			// tk removes a field set to the empty string.
			set[key] = ""
		}
	}
	if len(set) > 0 {
		args["set"] = set
	}
	var edited struct {
		ClosedChildren []string `json:"closed_children"`
	}
	err := h.call(tkEdit, args, &edited)
	return edited.ClosedChildren, err
}

// applyAction carries the action's id, so one tk has already applied is
// answered as recorded.
func (h *hostedTickets) applyAction(req ticket.ActionRequest) error {
	args := map[string]any{"id": req.ID, "action_id": req.ActionID, "note": req.Note}
	if req.Precondition != "" {
		args["precondition"] = req.Precondition
	}
	if req.Transition != ticket.TransitionNone {
		args["transition"] = req.Transition
	}
	if len(req.Checks) > 0 {
		args["checks"] = req.Checks
	}
	if req.Mark != "" {
		args["mark"] = req.Mark
	}
	return h.call(tkApplyAction, args, nil)
}

func (h *hostedTickets) attach(id string, a ticket.Attachment) error {
	return h.call(tkAttach, map[string]any{"id": id, "action": "add", "role": a.Role, "attachment_id": a.ID, "link": a.Link}, nil)
}

// discover creates t under the finding key, or is the ticket the key already
// created with the same content. It takes the fields the key's digest covers
// and no others: t's notes, attachments and extra fields are later calls.
func (h *hostedTickets) discover(t *ticket.Ticket, key string) (string, error) {
	project, _ := ticket.ParseNamespacedID(t.ID)
	args := map[string]any{"finding_key": key, "project": project, "title": t.Title, "description": t.Body,
		"type": t.Type, "priority": t.Priority}
	if t.Parent != "" {
		args["parent"] = t.Parent
	}
	var created struct {
		Ticket struct {
			ID string `json:"id"`
		} `json:"ticket"`
	}
	err := h.call(tkDiscover, args, &created)
	return created.Ticket.ID, err
}

// setExtra sets the ticket's extra fields on whatever state it holds, for a
// write that decides nothing on what it read.
func (h *hostedTickets) setExtra(id string, set map[string]string) error {
	return h.call(tkEdit, map[string]any{"id": id, "set": set}, nil)
}

// discovered is every ticket of project created under the finding key.
func (h *hostedTickets) discovered(project, key string) []*ticket.Ticket {
	var found []*ticket.Ticket
	for _, t := range h.snap.Tickets {
		if ns, _ := ticket.ParseNamespacedID(t.ID); ns != project {
			continue
		}
		for _, r := range t.Actions {
			if r.Kind == ticket.ReceiptDiscover && r.ID == key {
				found = append(found, t)
				break
			}
		}
	}
	return found
}

// call names the source a local write is attributed to, which the server
// records as <client>/<source>. It takes one only from a client its clients
// file marks a delegate and refuses the write from any other.
func (h *hostedTickets) call(tool string, args map[string]any, out any) error {
	args["source"] = cmp.Or(strings.TrimSpace(os.Getenv(ticket.SourceEnv)), ticket.SourceHuman)
	return h.client.Call(h.ctx, tool, args, out)
}

// editGuard is ledger.WeftTx.EditGuard for a write with no transaction open.
func (s *Service) editGuard(id, verb string) error {
	return s.store.WeftTx(func(tx *ledger.WeftTx) error { return tx.EditGuard(id, verb) })
}
