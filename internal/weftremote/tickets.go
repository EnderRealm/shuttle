package weftremote

import (
	"context"
	"fmt"
	"strings"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/provider/tkconfig"
)

// ticketCatalog is what the v1 reads answer from: the local store, or in
// hosted mode one complete read of the tk server.
type ticketCatalog struct {
	config tkconfig.Config
	store  *ticket.MultiStore
	snap   *ticket.Snapshot
}

// loadTickets opens the tickets for a v1 read, which holds stateMu.
func (s *Service) loadTickets() (*ticketCatalog, error) {
	cfg, err := tkconfig.Load(s.cfg.Paths.TKConfig)
	if err != nil {
		return nil, err
	}
	if cfg.Hosted() {
		ctx, cancel := context.WithTimeout(context.Background(), lockedReadTimeout)
		defer cancel()
		snap, err := s.hostedSnapshot(ctx, cfg)
		if err != nil {
			return nil, err
		}
		return &ticketCatalog{config: cfg, snap: snap}, nil
	}
	return &ticketCatalog{config: cfg, store: ticket.NewMultiStore(cfg.TicketsRoot())}, nil
}

func (c *ticketCatalog) all() ([]*ticket.Ticket, error) {
	if c.snap != nil {
		return c.snap.Tickets, nil
	}
	tickets, _, err := c.store.ListWithSkips()
	return tickets, err
}

func (c *ticketCatalog) get(id string) (*ticket.Ticket, error) {
	if c.snap != nil {
		t, ok := c.snap.Get(id)
		if !ok {
			return nil, fmt.Errorf("ticket %s not found", id)
		}
		return t, nil
	}
	return c.store.Get(id)
}

func projectOf(id string) string {
	project, _, _ := strings.Cut(id, "/")
	return project
}

func qualifyDep(ticketID, dep string) string {
	if strings.Contains(dep, "/") {
		return dep
	}
	return projectOf(ticketID) + "/" + dep
}

// resolved is whether the ticket's work is over: testing, done or closed. As a
// dependency it is satisfied, which pkg/ticket decides the same way and does
// not export (§5.2); as a run's ticket it is finished (§6.8). It is not
// whether an epic's child is finished, which one in testing is not (§5.4).
func resolved(t *ticket.Ticket) bool {
	return t.Status == ticket.StatusTesting || t.Status == ticket.StatusDone || t.Status == ticket.StatusClosed
}

// failedTest is whether the ticket reads ready with its last test failed
// (§6.8).
func failedTest(t *ticket.Ticket) bool {
	row := ticket.LastTest(t)
	return t.Status == ticket.StatusReady && row != nil && row.Result == ticket.TestFailed
}

func launchable(t *ticket.Ticket, byID map[string]*ticket.Ticket) (bool, string) {
	if t.Status != ticket.StatusReady && t.Status != ticket.StatusOpen {
		return false, "status is " + string(t.Status)
	}
	if t.Type == ticket.TypeEpic {
		return false, "type is epic"
	}
	for _, dep := range t.Deps {
		id := qualifyDep(t.ID, dep)
		d, ok := byID[id]
		if !ok {
			return false, "dependency " + id + " is missing"
		}
		if !resolved(d) {
			return false, "dependency " + id + " is " + string(d.Status)
		}
	}
	return true, ""
}
