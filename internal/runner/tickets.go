package runner

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/provider/tkconfig"
	"shuttle/internal/tkclient"
)

// groomEditTries bounds how often a hosted groom is judged and sent again
// because the ticket changed between its read and its write.
const groomEditTries = 5

var (
	errTicketNotFound = errors.New("ticket not found")
	// errWriteUnanswered marks a write the tk server did not answer for, which
	// may have landed.
	errWriteUnanswered = errors.New("the tk server did not answer the write, which may have landed")
)

// agentTickets is where a groom or an observer reads and writes tickets under
// its own source: the local store, or on a hosted machine the tk server. What a
// write is judged on and what it changes are decided above it, once for both. A
// refusal is the error pkg/ticket has for it whichever answered. A ticket it
// returns is only read.
type agentTickets interface {
	// where names the store: its tickets root, or the server's URL.
	where() string
	Get(id string) (*ticket.Ticket, error)
	List() ([]*ticket.Ticket, error)
	applyAction(req ticket.ActionRequest) (*ticket.ActionResult, error)
	discover(req ticket.DiscoveryRequest) (*ticket.ActionResult, error)
	// groom writes edit to the ticket while it is groomable for the report,
	// and changes nothing else on it.
	groom(id, reportID string, edit groomEdit) error
}

// openTickets is the tickets cfg names, written under source. ctx bounds every
// request a hosted one makes.
func openTickets(ctx context.Context, cfg tkconfig.Config, source string) agentTickets {
	if cfg.Hosted() {
		return &hostedTickets{ctx: ctx, client: tkclient.New(cfg), server: cfg.Server, source: source}
	}
	root := cfg.TicketsRoot()
	return localTickets{Store: ticket.WithSource(ticket.NewMultiStore(root), source), root: root}
}

type localTickets struct {
	ticket.Store
	root string
}

func (l localTickets) where() string { return l.root }

func (l localTickets) applyAction(req ticket.ActionRequest) (*ticket.ActionResult, error) {
	return ticket.ApplyAction(l.Store, req)
}

func (l localTickets) discover(req ticket.DiscoveryRequest) (*ticket.ActionResult, error) {
	return ticket.CreateDiscovery(l.Store, req)
}

// groom re-reads the ticket under tk's lock.
func (l localTickets) groom(id, reportID string, edit groomEdit) error {
	_, err := ticket.Mutate(l.Store, id, func(t *ticket.Ticket) error {
		if err := groomable(t, reportID); err != nil {
			return err
		}
		t.Title = edit.title
		t.Body = ticket.UpdateSection(t.Body, "", edit.why)
		if edit.design != "" {
			t.Body = ticket.UpdateSection(t.Body, "Design", edit.design)
		}
		t.Body = ticket.UpdateSection(t.Body, "Acceptance Criteria", edit.acceptance)
		t.Extra[ReportStateField] = ReportStateGroomed
		t.Extra[ReportGroomedAtField] = edit.groomedAt
		return nil
	})
	return err
}

type hostedTickets struct {
	ctx    context.Context
	client *tkclient.Client
	server string
	source string
}

func (h *hostedTickets) where() string { return h.server }

// snapshot is the server's graph as it is now. One that may not hold every
// ticket there is decides nothing.
func (h *hostedTickets) snapshot() (*ticket.Snapshot, error) {
	snap, err := h.client.Snapshot(h.ctx)
	if err != nil {
		return nil, err
	}
	if problems := tkclient.SnapshotProblems(snap); len(problems) > 0 {
		return nil, fmt.Errorf("tk server %s: the read is incomplete: %s", h.server, strings.Join(problems, "; "))
	}
	return snap, nil
}

func (h *hostedTickets) Get(id string) (*ticket.Ticket, error) {
	snap, err := h.snapshot()
	if err != nil {
		return nil, err
	}
	t, ok := snap.Get(id)
	if !ok {
		return nil, fmt.Errorf("%w: %s", errTicketNotFound, id)
	}
	return t, nil
}

func (h *hostedTickets) List() ([]*ticket.Ticket, error) {
	snap, err := h.snapshot()
	if err != nil {
		return nil, err
	}
	return snap.Tickets, nil
}

func (h *hostedTickets) applyAction(req ticket.ActionRequest) (*ticket.ActionResult, error) {
	result, err := h.client.ApplyAction(h.ctx, h.source, req)
	return result, unanswered(err)
}

func (h *hostedTickets) discover(req ticket.DiscoveryRequest) (*ticket.ActionResult, error) {
	result, err := h.client.Discover(h.ctx, h.source, req)
	return result, unanswered(err)
}

// groom holds the edit to the state it was judged on, and judges it again on
// a fresh read where another client changed the ticket in between, as a local
// one waits its turn for the lock. An edit has no action id: one whose answer
// is lost is not sent again.
func (h *hostedTickets) groom(id, reportID string, edit groomEdit) error {
	args := map[string]any{"source": h.source, "id": id, "title": edit.title, "description": edit.why, "acceptance": edit.acceptance,
		"set": map[string]string{ReportStateField: ReportStateGroomed, ReportGroomedAtField: edit.groomedAt}}
	if edit.design != "" {
		args["design"] = edit.design
	}
	var err error
	for range groomEditTries {
		var t *ticket.Ticket
		if t, err = h.Get(id); err != nil {
			return err
		}
		if err = groomable(t, reportID); err != nil {
			return err
		}
		args["precondition"] = t.Precondition()
		if err = h.client.Call(h.ctx, tkclient.ToolEdit, args, nil); !errors.Is(err, ticket.ErrConflict) {
			return unanswered(err)
		}
	}
	return err
}

// unanswered is a write's err, marked errWriteUnanswered unless it is the
// server's own refusal, which wrote nothing.
func unanswered(err error) error {
	var refusal *tkclient.Error
	if err == nil || errors.As(err, &refusal) && refusal.Kind != "" && refusal.Status < http.StatusInternalServerError {
		return err
	}
	return fmt.Errorf("%w: %w", errWriteUnanswered, err)
}
