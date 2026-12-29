package tkclient

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"
)

// The operations of the server's /api that write a ticket and that more than
// one caller names.
const (
	ToolEdit        = "ticket_edit"
	ToolApplyAction = "ticket_apply_action"
	ToolDiscover    = "ticket_discover"
)

// SnapshotProblems is why a tk read may not hold every ticket there is, or
// nothing when it is complete.
func SnapshotProblems(snap *ticket.Snapshot) []string {
	problems := snap.Diagnostics()
	if !snap.Complete && len(problems) == 0 {
		problems = append(problems, "the snapshot reports itself incomplete")
	}
	return problems
}

// ApplyAction is ticket.ApplyAction on the server, attributed to source, which
// the server records as <client>/<source>. It carries the action's id, so one
// tk has already applied is answered as recorded. The result's ticket holds
// its id alone.
func (c *Client) ApplyAction(ctx context.Context, source string, req ticket.ActionRequest) (*ticket.ActionResult, error) {
	args := map[string]any{"source": source, "id": req.ID, "action_id": req.ActionID, "note": req.Note}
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
	return c.act(ctx, ToolApplyAction, args)
}

// Discover is ticket.CreateDiscovery on the server, attributed as ApplyAction
// is: the ticket is created under the finding key, or is the one the key
// already created with the same content. It sends the fields the key's digest
// covers and no others, and the server chooses the ticket's id. The body goes
// as the description, which the server stores and digests as a body.
func (c *Client) Discover(ctx context.Context, source string, req ticket.DiscoveryRequest) (*ticket.ActionResult, error) {
	t := req.Ticket
	project, _ := ticket.ParseNamespacedID(t.ID)
	args := map[string]any{"source": source, "finding_key": req.FindingKey, "project": project, "title": t.Title,
		"description": t.Body, "type": t.Type, "priority": t.Priority}
	if t.Parent != "" {
		args["parent"] = t.Parent
	}
	if len(t.Tags) > 0 {
		args["tags"] = strings.Join(t.Tags, ",")
	}
	return c.act(ctx, ToolDiscover, args)
}

func (c *Client) act(ctx context.Context, tool string, args map[string]any) (*ticket.ActionResult, error) {
	var answer struct {
		Ticket struct {
			ID string `json:"id"`
		} `json:"ticket"`
		Receipt  ticket.ActionReceipt `json:"receipt"`
		Replayed bool                 `json:"replayed"`
	}
	if err := c.Call(ctx, tool, args, &answer); err != nil {
		return nil, err
	}
	return &ticket.ActionResult{Ticket: &ticket.Ticket{ID: answer.Ticket.ID}, Receipt: answer.Receipt, Replayed: answer.Replayed}, nil
}

// writeCheckID names no ticket and can name none: no project name begins with a
// dot.
const writeCheckID = ".write-check/none"

// CheckWrites asks whether the server admits a write attributed to source,
// changing nothing: it sends an edit of a ticket that cannot exist, which the
// server refuses for its source before it looks for the ticket. It is nil
// where the edit got as far as the ticket, an *Error of a status below 500
// naming the refusal where the server turned the caller or its source away,
// and any other error where the answer says neither.
func (c *Client) CheckWrites(ctx context.Context, source string) error {
	err := c.Call(ctx, ToolEdit, map[string]any{"source": source, "id": writeCheckID}, nil)
	var refusal *Error
	if errors.As(err, &refusal) && (refusal.Kind == kindNotFound || refusal.Kind == kindRefused) {
		return nil
	}
	if err == nil {
		return fmt.Errorf("tk server %s: the write check edited %s, which names no ticket", c.server, writeCheckID)
	}
	return err
}

// WriteRefused is whether err is CheckWrites' answer that the server does not
// accept the caller's writes.
func WriteRefused(err error) bool {
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Kind == "" {
		return false
	}
	switch refusal.Status {
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden:
		return true
	}
	return false
}
