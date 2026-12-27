package runner

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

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
	// start spends the move the ticket holds to undo, while it is groomable for
	// of, and changes nothing else on it. It is the ticket's updated after it.
	start(id string, of groomOf) (time.Time, error)
	// groom writes edit to the ticket while it is groomable for of, and changes
	// nothing else on it. It is the ticket's updated after it.
	groom(id string, of groomOf, edit groomEdit) (time.Time, error)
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

func (l localTickets) start(id string, of groomOf) (time.Time, error) {
	return l.mutate(id, of, func(t *ticket.Ticket) { delete(t.Extra, ReportUndoField) })
}

func (l localTickets) groom(id string, of groomOf, edit groomEdit) (time.Time, error) {
	return l.mutate(id, of, func(t *ticket.Ticket) {
		edit.apply(t)
		t.Extra[ReportStateField] = ReportStateGroomed
		t.Extra[ReportGroomedAtField] = edit.groomedAt
	})
}

// mutate re-reads the ticket under tk's lock.
func (l localTickets) mutate(id string, of groomOf, change func(t *ticket.Ticket)) (time.Time, error) {
	t, err := ticket.Mutate(l.Store, id, func(t *ticket.Ticket) error {
		if err := groomable(t, of); err != nil {
			return err
		}
		change(t)
		return nil
	})
	if err != nil {
		return time.Time{}, err
	}
	// tk stores the time it stamped to the second.
	return t.Updated.Truncate(time.Second), nil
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

func (h *hostedTickets) start(id string, of groomOf) (time.Time, error) {
	return h.edit(id, of, func(*ticket.Ticket) map[string]any {
		// tk removes a field set to the empty string.
		return map[string]any{"set": map[string]string{ReportUndoField: ""}}
	})
}

func (h *hostedTickets) groom(id string, of groomOf, edit groomEdit) (time.Time, error) {
	return h.edit(id, of, func(t *ticket.Ticket) map[string]any {
		args := map[string]any{"title": edit.title, "description": edit.why, "acceptance": edit.acceptance,
			"set": map[string]string{ReportStateField: ReportStateGroomed, ReportGroomedAtField: edit.groomedAt}}
		switch {
		case edit.design != "":
			args["design"] = edit.design
		case edit.clearsDesign(t):
			args["clear_fields"] = []string{"design"}
		}
		return args
	})
}

// edit holds an edit to the state it was judged on, and judges it again on
// a fresh read where another client changed the ticket in between, as a local
// one waits its turn for the lock. An edit has no action id: one whose answer
// is lost is not sent again.
func (h *hostedTickets) edit(id string, of groomOf, change func(t *ticket.Ticket) map[string]any) (time.Time, error) {
	var err error
	for range groomEditTries {
		var t *ticket.Ticket
		if t, err = h.Get(id); err != nil {
			return time.Time{}, err
		}
		if err = groomable(t, of); err != nil {
			return time.Time{}, err
		}
		args := change(t)
		args["source"], args["id"], args["precondition"] = h.source, id, t.Precondition()
		var edited struct {
			Updated time.Time `json:"updated"`
		}
		if err = h.client.Call(h.ctx, tkclient.ToolEdit, args, &edited); !errors.Is(err, ticket.ErrConflict) {
			return edited.Updated, unanswered(err)
		}
	}
	return time.Time{}, err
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
