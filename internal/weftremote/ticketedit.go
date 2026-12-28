package weftremote

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/ledger"
)

var ticketEdit = regexp.MustCompile(`^/v2/tickets/([^/]+)/([^/]+)/edit$`)

// editVerb is what a guard's refusal says to do once nothing holds the
// ticket.
const editVerb = "edit the ticket"

type ticketEditRequest struct {
	ContractVersion string  `json:"contract_version"`
	Status          *string `json:"status"`
	Priority        *int    `json:"priority"`
	ReadStatus      string  `json:"read_status"`
	ReadPriority    *int    `json:"read_priority"`
}

// handleTicketEdit is one of the host's six ticket writes (§5.4): a ticket's
// status, its priority or both, written through pkg/ticket and nothing else
// with them. Its refusals come in the contract's order, and each writes
// nothing.
func (s *Service) handleTicketEdit(w http.ResponseWriter, r *http.Request, project, slug string) {
	id := project + "/" + slug
	var on commitCatalog
	s.mutateV2Current(w, r, &on, func(body []byte, _ string) (v2Commit, error) {
		var req ticketEditRequest
		if err := decodeV2(body, &req, "status", "priority", "read_status", "read_priority"); err != nil {
			return refusedBy(err), nil
		}
		switch {
		case req.Status == nil && req.Priority == nil:
			return refused("malformed", "an edit of %s names a status, a priority or both, and this one names neither", id), nil
		case req.Status != nil && (ticket.ValidateStatus(ticket.Status(*req.Status)) != nil ||
			ticket.Status(*req.Status) == ticket.StatusTesting):
			return refused("malformed", "status '%s' is not one of backlog, ready, open, done, closed", *req.Status), nil
		case req.Priority != nil && ticket.ValidatePriority(*req.Priority) != nil:
			return refused("malformed", "priority %d is outside 0-4", *req.Priority), nil
		}
		return s.writeTicket(&on, project, slug, func(guard editGuard, tickets ticketStore, _ *catalog, id string) (bool, error) {
			return s.editTicket(guard, tickets, id, req)
		})
	})
}

// editGuard is ledger.WeftTx.EditGuard, inside the write's own transaction or
// in one of its own.
type editGuard func(id, verb string) error

// ticketWrite judges a ticket write and makes it, and is whether it wrote:
// tickets is where the ticket is read and written, and c the catalog it was
// found in.
type ticketWrite func(guard editGuard, tickets ticketStore, c *catalog, id string) (bool, error)

// writeTicket is the commit of a ticket write (§5.4, §5.5, §5.8, §5.11): refused
// where the ticket is not on this host, otherwise write, run under the state
// lock and answered with the ticket as GET reads it afterwards. The stored
// report the ticket came from is read here, outside the ledger transaction; no
// write changes which report that is. A local write runs inside the
// transaction that records its answer. One on the tk server is on's to make
// before that transaction opens, which records what it came to, as is a local
// one where on.ahead says the write commits to the ledger itself.
func (s *Service) writeTicket(on *commitCatalog, project, slug string, write ticketWrite) (v2Commit, error) {
	id := project + "/" + slug
	c, err := s.clientCatalog()
	if err != nil {
		return nil, err
	}
	t, ok := c.snap.Get(id)
	if c.byName[project] == nil || !ok {
		return refused("ticket_not_found", "ticket %s is not on this host", id), nil
	}
	if c.reports, err = s.reportRecords([]*ticket.Ticket{t}); err != nil {
		return nil, err
	}
	if c.tk.Hosted() || on.ahead {
		var wrote bool
		var refusal *ledger.WeftRefusal
		on.write = func() error {
			var err error
			c, wrote, err = s.writeAhead(c, id, write)
			if errors.As(err, &refusal) {
				return nil
			}
			return err
		}
		return func(tx *ledger.WeftTx) (v2Outcome, error) {
			if refusal != nil {
				return v2Outcome{}, refusal
			}
			return s.ticketWritten(tx, c, id, wrote)
		}, nil
	}
	return func(tx *ledger.WeftTx) (v2Outcome, error) {
		wrote, err := write(tx.EditGuard, localTickets{c.store}, c, id)
		if err != nil {
			return v2Outcome{}, err
		}
		if wrote {
			reports := c.reports
			if c, err = s.clientCatalog(); err != nil {
				return v2Outcome{}, err
			}
			c.reports = reports
		}
		return s.ticketWritten(tx, c, id, wrote)
	}, nil
}

// writeAhead makes a ticket write where c was read from, and is the catalog as
// tk reads after it. The caller holds stateMu, so no dispatch lands between the
// guard and the write, and has no ledger transaction open: it would hold the
// ledger's write lock for as long as a tk server takes to answer, and the write
// may commit to the ledger itself. A hosted write is judged on a read made
// here, since the request's own was made before the lock was waited for.
func (s *Service) writeAhead(c *catalog, id string, write ticketWrite) (*catalog, bool, error) {
	if !c.tk.Hosted() {
		wrote, err := write(s.editGuard, localTickets{c.store}, c, id)
		if err != nil || !wrote {
			return c, false, err
		}
		after, err := s.clientCatalog()
		if err != nil {
			return c, true, err
		}
		after.reports = c.reports
		return after, true, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), lockedReadTimeout)
	defer cancel()
	now, err := s.hostedCatalog(ctx, c.tk)
	if err != nil {
		return c, false, err
	}
	now.reports = c.reports
	wrote, err := write(s.editGuard, &hostedTickets{ctx: ctx, client: s.tkClient(c.tk), snap: now.snap}, now, id)
	if err != nil || !wrote {
		return now, false, err
	}
	after, err := s.hostedCatalog(ctx, c.tk)
	if err != nil {
		return now, true, err
	}
	after.reports = c.reports
	return after, true, nil
}

// ticketWritten answers a ticket write with the ticket as c, read since,
// has it. An edit that changed nothing wrote nothing and is no catalog event;
// one that wrote is recorded, raising catalog_revision before the response's
// as_of is taken.
func (s *Service) ticketWritten(tx *ledger.WeftTx, c *catalog, id string, wrote bool) (v2Outcome, error) {
	if wrote {
		if err := s.recordCatalogTx(tx, c); err != nil {
			return v2Outcome{}, err
		}
	}
	t, ok := c.snap.Get(id)
	project := c.byName[projectOf(id)]
	if !ok || project == nil {
		return v2Outcome{}, fmt.Errorf("%s is no longer in tk after its write", id)
	}
	runs, err := tx.WeftRuns(id)
	if err != nil {
		return v2Outcome{}, err
	}
	v := &catalogView{catalog: c, runs: map[string][]*ledger.WeftRun{id: runs}}
	if v.entries, err = tx.PendingEntries(); err != nil {
		return v2Outcome{}, err
	}
	return v2Outcome{status: http.StatusOK, fields: map[string]any{"ticket": v.ticketDetail(project, t)}}, nil
}

// editTicket guards the ticket under the state lock, so no dispatch lands
// between the guard and the write, holds it as tk reads it now to what the
// client read, then writes the edit through pkg/ticket's own edit path — an
// epic set closed is abandoned as tk abandons one. It reports whether anything
// was written: a priority equal to the current one changes nothing.
func (s *Service) editTicket(guard editGuard, tickets ticketStore, id string, req ticketEditRequest) (bool, error) {
	if err := guard(id, editVerb); err != nil {
		return false, err
	}
	t, err := tickets.Get(id)
	if err != nil {
		return false, err
	}
	if t.Status != ticket.Status(req.ReadStatus) || req.ReadPriority == nil || *req.ReadPriority != t.Priority {
		read := "none"
		if req.ReadPriority != nil {
			read = fmt.Sprint(*req.ReadPriority)
		}
		return false, &ledger.WeftRefusal{Code: "revision_conflict", Message: fmt.Sprintf(
			"%s is at status %s, priority %d and the edit read status %s, priority %s: read it again and decide again",
			id, t.Status, t.Priority, req.ReadStatus, read)}
	}
	changed := false
	if req.Status != nil {
		status := ticket.Status(*req.Status)
		switch {
		case status == t.Status:
			return false, &ledger.WeftRefusal{Code: "malformed", Message: fmt.Sprintf(
				"%s is already %s: a status edit names another status", id, t.Status)}
		case t.Type == ticket.TypeEpic && status != ticket.StatusClosed:
			return false, &ledger.WeftRefusal{Code: "malformed", Message: fmt.Sprintf(
				"%s is an epic, whose status tk derives: closed is the only status an edit can set on it", id)}
		case t.Status == ticket.StatusTesting && status != ticket.StatusClosed:
			return false, &ledger.WeftRefusal{Code: "malformed", Message: fmt.Sprintf(
				"%s is in testing, which its test moves it out of: closed is the only status an edit can set on it", id)}
		}
		t.Status, changed = status, true
	}
	if req.Priority != nil && *req.Priority != t.Priority {
		t.Priority, changed = *req.Priority, true
	}
	if !changed {
		return false, nil
	}
	if t.Type == ticket.TypeEpic && req.Status != nil {
		// The abandon closes every non-terminal child in the epic's own
		// project, so each is held to the epic's guard: the cascade must not
		// write a status under a child's run any more than the edit itself.
		snap, err := tickets.Snapshot()
		if err != nil {
			return false, err
		}
		project, _ := ticket.ParseNamespacedID(id)
		var foreign []string
		for _, child := range snap.Children(id) {
			ns, _ := ticket.ParseNamespacedID(child.ID)
			if child.Status == ticket.StatusDone || child.Status == ticket.StatusClosed {
				continue
			}
			if ns != project {
				foreign = append(foreign, child.ID)
				continue
			}
			if err := guard(child.ID, editVerb); err != nil {
				return false, err
			}
		}
		// tk refuses to abandon an epic over another project's unfinished
		// work, with an error no caller can tell from a failed write; the
		// same rule is held here so the client gets the refusal and its remedy.
		if len(foreign) > 0 {
			slices.Sort(foreign)
			return false, &ledger.WeftRefusal{Code: "malformed", Message: fmt.Sprintf(
				"%s has unfinished children in other projects (%s): close or reparent them first, then close the epic",
				id, strings.Join(foreign, ", "))}
		}
	}
	closed, err := tickets.saveEdit(t, req.Status != nil)
	if len(closed) > 0 {
		s.log.Printf("weft ticket edit host=%s: %s abandoned%s", s.hostID, id, ticket.ClosedChildrenNote(closed))
	}
	if err != nil {
		// The ticket moved between the read above and the write, which wrote
		// nothing; the values compared may no longer be the ticket's.
		if errors.Is(err, ticket.ErrConflict) {
			return false, &ledger.WeftRefusal{Code: "revision_conflict", Message: fmt.Sprintf(
				"%s changed in tk while the edit was being written: read it again and decide again", id)}
		}
		return false, fmt.Errorf("edit %s: %w", id, err)
	}
	return true, nil
}
