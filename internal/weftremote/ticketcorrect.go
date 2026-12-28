package weftremote

import (
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/ledger"
)

var ticketCorrect = regexp.MustCompile(`^/v2/tickets/([^/]+)/([^/]+)/correct$`)

const (
	ticketCorrectCapability = "ticket_correct"
	// correctVerb is editVerb for a correction.
	correctVerb = "correct the ticket"
	// acceptanceSection is the heading tk writes a ticket's criteria under.
	acceptanceSection = "Acceptance Criteria"

	// The most each corrected field holds, in bytes of the decoded text.
	maxCorrectedTitleBytes       = 256
	maxCorrectedDescriptionBytes = 32768
	maxCorrectedAcceptanceBytes  = 16384
	// maxCorrectionBytes takes a body whose fields are each at their bound: JSON
	// spells a byte of text in at most six (\u0001), and the rest is the keys,
	// the version and the time.
	maxCorrectionBytes = 6*(maxCorrectedTitleBytes+maxCorrectedDescriptionBytes+maxCorrectedAcceptanceBytes) + 1<<10
)

type ticketCorrectRequest struct {
	ContractVersion string     `json:"contract_version"`
	Title           *string    `json:"title"`
	Description     *string    `json:"description"`
	Acceptance      *string    `json:"acceptance"`
	ReadUpdated     *time.Time `json:"read_updated"`
}

// handleTicketCorrect is a person's correction of a ticket's title,
// description or acceptance criteria that marks the ticket ready (§5.11), in
// one write through pkg/ticket. Its refusals come in the contract's order, and
// each writes nothing. No refusal quotes the text.
func (s *Service) handleTicketCorrect(w http.ResponseWriter, r *http.Request, project, slug string) {
	var on commitCatalog
	s.mutateV2Limit(w, r, maxCorrectionBytes, &on, func(body []byte, _ string) (v2Commit, error) {
		var req ticketCorrectRequest
		if err := decodeV2(body, &req, "title", "description", "acceptance", "read_updated"); err != nil {
			return refusedBy(err), nil
		}
		// Decoding replaces raw bytes that are not UTF-8. It replaces an escaped
		// lone surrogate too, which is taken as decoded.
		if !utf8.Valid(body) {
			return refused("malformed", "the body is not UTF-8"), nil
		}
		if refusal := correctionRefusal(req); refusal != "" {
			return refused("malformed", "%s", refusal), nil
		}
		if req.ReadUpdated == nil {
			return refused("malformed", "read_updated is null"), nil
		}
		return s.writeTicket(&on, project, slug, func(guard editGuard, tickets ticketStore, c *catalog, id string) (bool, error) {
			err := correctTicket(guard, tickets, c, id, req)
			return err == nil, err
		})
	})
}

// correctionRefusal is why the text req gives is not one a ticket is made ready
// with, judged from the body alone, or "".
func correctionRefusal(req ticketCorrectRequest) string {
	given := false
	for _, f := range []struct {
		name string
		text *string
		max  int
	}{
		{"title", req.Title, maxCorrectedTitleBytes},
		{"description", req.Description, maxCorrectedDescriptionBytes},
		{"acceptance", req.Acceptance, maxCorrectedAcceptanceBytes},
	} {
		if f.text == nil {
			continue
		}
		given = true
		switch {
		case isBlank(*f.text):
			return fmt.Sprintf("a correction's %s is not blank: send null to leave it as it is", f.name)
		case len(*f.text) > f.max:
			return fmt.Sprintf("a correction's %s is at most %d bytes of UTF-8, and this one is %d", f.name, f.max, len(*f.text))
		case strings.Contains(*f.text, "\r"):
			return fmt.Sprintf("a correction's %s holds a carriage return: a line ends in a line feed alone", f.name)
		}
	}
	if !given {
		return "a correction gives a title, a description or acceptance criteria, and this one gives none"
	}
	if req.Title != nil {
		if lines := strings.Count(*req.Title, "\n") + 1; lines > 1 {
			return fmt.Sprintf("a correction's title is one line, and this one is %d", lines)
		}
	}
	if req.Description != nil {
		if refusal := descriptionRefusal(*req.Description); refusal != "" {
			return refusal
		}
	}
	if req.Acceptance != nil {
		return acceptanceRefusal(*req.Acceptance)
	}
	return ""
}

// descriptionRefusal is why tk would not read text back as a description, or
// "": a line of it opens another section, the review log tk drops or the
// ticket's notes. It judges the text as correctTicket stores it, since trimming
// an end can make a heading of its first line or its last; the line it names is
// the sent text's.
func descriptionRefusal(text string) string {
	above := strings.Count(text[:len(text)-len(strings.TrimLeftFunc(text, unicode.IsSpace))], "\n")
	lines := strings.Split(strings.TrimSpace(text), "\n")
	for i, line := range lines {
		// A line that opens a section reads back as no description.
		read, _, _, _ := ticket.BodySections(line)
		if read == "" && !isBlank(line) || line == "## Review Log" || line == "## Notes" && opensNotes(lines[i+1:]) {
			return fmt.Sprintf("line %d of a correction's description opens another section of the ticket, and tk would not read it back as description", above+i+1)
		}
	}
	return envelopeRefusal("description", text)
}

// opensNotes is whether tk reads the lines below a notes heading as notes: the
// first that is not blank is a note's time.
func opensNotes(below []string) bool {
	for _, line := range below {
		if isBlank(line) {
			continue
		}
		_, err := time.Parse(time.RFC3339, strings.Trim(line, "*"))
		return err == nil && strings.HasPrefix(line, "**") && strings.HasSuffix(line, "**")
	}
	return false
}

// acceptanceRefusal is why text is no acceptance criteria a ticket is made
// ready with, or "".
func acceptanceRefusal(text string) string {
	bullets := 0
	for i, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "## ") {
			return fmt.Sprintf("line %d of a correction's acceptance is a heading, which ends the section tk reads criteria from", i+1)
		}
		bullets += len(ticket.ParseCriteria(line))
		if !strings.HasPrefix(line, "  ") {
			continue
		}
		// ParseCriteria passes over an empty verify: line, and over a second test:
		// line whatever it says.
		where := fmt.Sprintf("criterion %d", bullets)
		if bullets == 0 {
			where = "the text before criterion 1"
		}
		switch strings.TrimSpace(line) {
		case "verify:":
			return where + " of a correction's acceptance has a verify: line with no command"
		case "test:":
			return where + " of a correction's acceptance has a test: line that does not say what to look at"
		}
	}
	criteria := ticket.ParseCriteria(text)
	if len(criteria) == 0 {
		return "a correction's acceptance holds no criterion: only a line starting with `- ` in the first column starts one"
	}
	for i, c := range criteria {
		if c.Command != "" && c.Test {
			return fmt.Sprintf("criterion %d of a correction's acceptance carries both a verify: and a test: line: a criterion carries one or neither", i+1)
		}
	}
	return envelopeRefusal("acceptance", text)
}

// envelopeRefusal is why a tk server's ticket_edit would not store text as the
// field, or "". It is refused here for a local store too, so that both answer
// alike.
func envelopeRefusal(field, text string) string {
	if _, cut := ticket.EnvelopeFragment(text); cut {
		return fmt.Sprintf("a correction's %s ends in a fragment of a tool call, which tk does not store", field)
	}
	return ""
}

// correctTicket guards the ticket under the state lock, so no dispatch lands
// between the guard and the write, holds it as tk reads it now to what the
// client read, then writes the text and the ready status through pkg/ticket's
// edit path as one write. A groomed report or a finding nobody has decided is
// promoted by it; of any other report only the move held to undo changes, which
// is spent.
func correctTicket(guard editGuard, tickets ticketStore, c *catalog, id string, req ticketCorrectRequest) error {
	if err := guard(id, correctVerb); err != nil {
		return err
	}
	t, err := tickets.Get(id)
	if err != nil {
		return err
	}
	// The instant the host serves is to the millisecond.
	if !req.ReadUpdated.Equal(t.Updated.Truncate(time.Millisecond)) {
		return &ledger.WeftRefusal{Code: "revision_conflict", Message: fmt.Sprintf(
			"%s was updated at %s and the correction read it at %s: read it again and decide again",
			id, formatTime(t.Updated), formatTime(*req.ReadUpdated))}
	}
	if t.Type == ticket.TypeEpic {
		return &ledger.WeftRefusal{Code: "malformed", Message: fmt.Sprintf(
			"%s is an epic, whose status tk derives: a correction marks its ticket ready", id)}
	}
	_, opened := observerFinding(t)
	reported := opened || c.reports[t.Extra[reportField]] != nil
	refuse := func(format string, args ...any) error {
		return &ledger.WeftRefusal{Code: "move_not_admitted", Message: fmt.Sprintf(format, args...)}
	}
	switch state := t.Extra[reportStateField]; {
	case reported && state == reportStateGrooming:
		return refuse("the report on %s is being groomed: a correction waits until it is groomed", id)
	case reported && state == reportStateRework:
		return refuse("the report on %s is in rework: return it before correcting it", id)
	case t.Status != ticket.StatusBacklog:
		return refuse("%s is %s, not backlog: a correction acts only on a ticket in backlog", id, t.Status)
	}
	if reported && t.Extra[reportDecidedField] == "" {
		if t.Extra == nil {
			t.Extra = map[string]string{}
		}
		if err := makeReportMove(t, reportMovePromote, "", ""); err != nil {
			return err
		}
	} else {
		t.Status = ticket.StatusReady
		delete(t.Extra, reportUndoField)
	}
	if req.Title != nil {
		t.Title = *req.Title
	}
	// Each section is written as tk reads it back, which is what a tk server is
	// sent (saveEdit), so both stores hold the same bytes.
	if req.Description != nil {
		t.Body = ticket.UpdateSection(t.Body, "", strings.TrimSpace(*req.Description))
	}
	if req.Acceptance != nil {
		t.Body = ticket.UpdateSection(t.Body, acceptanceSection, ticket.AcceptanceCriteria("## "+acceptanceSection+"\n"+*req.Acceptance))
	}
	if _, err := tickets.saveEdit(t, true); err != nil {
		// The ticket moved between the read above and the write, which wrote
		// nothing.
		if errors.Is(err, ticket.ErrConflict) {
			return &ledger.WeftRefusal{Code: "revision_conflict", Message: fmt.Sprintf(
				"%s changed in tk while the correction was being written: read it again and decide again", id)}
		}
		return fmt.Errorf("correct %s: %w", id, err)
	}
	return nil
}
