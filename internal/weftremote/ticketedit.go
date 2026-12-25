package weftremote

import (
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/ledger"
	"shuttle/internal/provider/tkconfig"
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

// handleTicketEdit is one of the host's two ticket writes (§5.4): a ticket's
// status, its priority or both, written through pkg/ticket and nothing else
// with them. Its refusals come in the contract's order, and each writes
// nothing.
func (s *Service) handleTicketEdit(w http.ResponseWriter, r *http.Request, project, slug string) {
	id := project + "/" + slug
	s.mutateV2(w, r, func(body []byte, _ string) (v2Commit, error) {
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
		return s.writeTicket(project, slug, func(tx *ledger.WeftTx, c *catalog, id string) (bool, error) {
			return s.editTicket(tx, c, id, req)
		})
	})
}

// writeTicket is the commit of a ticket write (§5.4, §5.5, §5.8): refused
// where the ticket is not on this host, otherwise write, run under the state
// lock and answered with the ticket as GET reads it afterwards. write reports
// whether it wrote. The stored report the ticket came from is read here,
// outside the ledger transaction write runs in; no write changes which report
// that is. On a hosted machine every one of them is refused: they write the
// local store.
func (s *Service) writeTicket(project, slug string, write func(tx *ledger.WeftTx, c *catalog, id string) (bool, error)) (v2Commit, error) {
	id := project + "/" + slug
	tk, err := tkconfig.Load(s.cfg.Paths.TKConfig)
	if err != nil {
		return nil, err
	}
	if _, err := tk.LocalTicketsRoot(); err != nil {
		return refused("capability_not_served", "%s was not written on host %s: %v", id, s.hostID, err), nil
	}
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
	return func(tx *ledger.WeftTx) (v2Outcome, error) {
		wrote, err := write(tx, c, id)
		if err != nil {
			return v2Outcome{}, err
		}
		// An edit that changed nothing wrote nothing and is no catalog
		// event; one that wrote is read back and recorded, raising
		// catalog_revision before the response's as_of is taken.
		if wrote {
			reports := c.reports
			if c, err = s.clientCatalog(); err != nil {
				return v2Outcome{}, err
			}
			c.reports = reports
			if err := s.recordCatalogTx(tx, c); err != nil {
				return v2Outcome{}, err
			}
		}
		t, ok := c.snap.Get(id)
		if !ok || c.byName[project] == nil {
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
		return v2Outcome{status: http.StatusOK, fields: map[string]any{"ticket": v.ticketDetail(c.byName[project], t)}}, nil
	}, nil
}

// editTicket guards the ticket under the state lock, so no dispatch lands
// between the guard and the write, holds it as tk reads it now to what the
// client read, then writes the edit through pkg/ticket's own edit path — an
// epic set closed is abandoned as tk abandons one. It reports whether anything
// was written: a priority equal to the current one changes nothing.
func (s *Service) editTicket(tx *ledger.WeftTx, c *catalog, id string, req ticketEditRequest) (bool, error) {
	if err := tx.EditGuard(id, editVerb); err != nil {
		return false, err
	}
	t, err := c.store.Get(id)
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
		snap, err := c.store.Snapshot()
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
			if err := tx.EditGuard(child.ID, editVerb); err != nil {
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
	closed, err := ticket.SaveEdit(c.store, t, req.Status != nil)
	if len(closed) > 0 {
		s.log.Printf("weft ticket edit host=%s: %s abandoned%s", s.hostID, id, ticket.ClosedChildrenNote(closed))
	}
	if err != nil {
		// The file moved between the read above and the write, which wrote
		// nothing; the values compared may no longer be the ticket's.
		if errors.Is(err, ticket.ErrConflict) {
			return false, &ledger.WeftRefusal{Code: "revision_conflict", Message: fmt.Sprintf(
				"%s changed in tk while the edit was being written: read it again and decide again", id)}
		}
		return false, fmt.Errorf("edit %s: %w", id, err)
	}
	return true, nil
}
