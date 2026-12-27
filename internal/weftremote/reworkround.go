package weftremote

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"time"
	"unicode/utf8"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/ledger"
	"shuttle/internal/runner"
)

var ticketRounds = regexp.MustCompile(`^/v2/tickets/([^/]+)/([^/]+)/rework-rounds$`)

const (
	reworkNotesCapability = "rework_notes"
	reworkNotesUnserved   = "not served by this host: no report-triggered agent is loaded, so no groomer would answer a note"

	maxReworkNoteBytes = 4096
)

// reworkNote is a move's note, "" where it carries none, and why it is refused
// (§5.8). No refusal quotes it.
func reworkNote(move string, raw json.RawMessage) (note string, refusal string) {
	if raw == nil {
		return "", ""
	}
	if move != reportMoveRework {
		return "", fmt.Sprintf("a %s carries no note: only rework carries one", move)
	}
	note, ok := reportString(raw)
	switch {
	// Decoding replaces raw bytes that are not UTF-8. It replaces an escaped lone
	// surrogate too, which is taken as decoded.
	case !ok || !utf8.Valid(raw):
		return "", "a rework's note is not a string of UTF-8: leave the key out for a rework without one"
	case isBlank(note):
		return "", "a rework's note is not blank: leave the key out for a rework without one"
	case len(note) > maxReworkNoteBytes:
		return "", fmt.Sprintf("a rework's note is at most %d bytes of UTF-8, and this one is %d", maxReworkNoteBytes, len(note))
	}
	return note, ""
}

// newReworkRound is the round a rework of t with note makes, before the move
// changes t.
func newReworkRound(t *ticket.Ticket, note string) (*ledger.ReworkRound, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, err
	}
	// Dated as tk will date the ticket, to the second, until its write says.
	made := time.Now().Truncate(time.Second)
	if made.Before(t.Updated) {
		made = t.Updated
	}
	proposal := runner.ProposalOf(t)
	round := &ledger.ReworkRound{
		ID: hex.EncodeToString(b[:]), Report: t.Extra[reportField], Prior: t.Extra[reportRoundField],
		Note: note, MadeAt: formatTime(made),
	}
	round.Reviewed.Updated, round.Reviewed.GroomedAt, round.Reviewed.Proposal = formatTime(t.Updated), t.Extra[reportGroomedAtField], &proposal
	return round, nil
}

// handleReworkRounds is every rework of the ticket's report made with a note,
// and what answered each (§5.8), oldest first.
func (s *Service) handleReworkRounds(w http.ResponseWriter, project, slug string) {
	id := project + "/" + slug
	v, err := s.readCatalogView()
	if err != nil {
		s.catalogError(w, err)
		return
	}
	t, ok := v.snap.Get(id)
	if v.byName[project] == nil || !ok {
		s.v2Error(w, http.StatusNotFound, "ticket_not_found", "ticket "+id+" is not on this host")
		return
	}
	if v.reports[t.Extra[reportField]] == nil {
		message := id + " did not come from a report: it has no rework rounds"
		if _, opened := observerFinding(t); opened {
			message = id + " is a finding, which no groomer wrote: it has no rework rounds"
		}
		s.v2Error(w, http.StatusConflict, "not_a_report", message)
		return
	}
	stored, err := s.store.ReworkRounds(t.Extra[reportField], t.Extra[reportRoundField])
	if err != nil {
		s.v2Internal(w, err)
		return
	}
	rounds := make([]map[string]any, 0, len(stored))
	for i, r := range stored {
		rounds = append(rounds, map[string]any{
			"round": i + 1, "note": r.Note, "made_at": r.MadeAt,
			"reviewed": reworkRevision(r.Reviewed.Updated, r.Reviewed.Proposal, ""),
			"answer":   reworkAnswer(r, t),
		})
	}
	s.read(w, v.asOf, map[string]any{"ticket": id, "rounds": rounds})
}

// reworkAnswer is the round's answer, nil while it has none. One t holds and
// the ledger does not yet is served from its draft.
func reworkAnswer(r *ledger.ReworkRound, t *ticket.Ticket) any {
	updated := r.Answer.Updated
	if updated == "" && t.Extra[reportStateField] == reportStateGroomed && r.Landed(t.Extra[reportGroomedAtField]) {
		updated = formatTime(t.Updated)
	}
	if updated == "" {
		return nil
	}
	answer := reworkRevision(updated, r.Answer.Proposal, r.Answer.Reason)
	answer["groomed_at"] = r.Answer.GroomedAt
	return answer
}

// reworkRevision is one side of a round: the ticket's updated, and what it then
// said or why that is not served. reason is "" for a proposal the ledger should
// hold.
func reworkRevision(updated string, proposal *ledger.ReworkProposal, reason string) map[string]any {
	revision := map[string]any{"updated": updated, "proposal": nil, "reason": nil}
	switch {
	case proposal != nil:
		revision["proposal"] = proposal
	case reason != "":
		revision["reason"] = reason
	default:
		revision["reason"] = "this host no longer holds the ticket as it stood at " + updated
	}
	return revision
}
