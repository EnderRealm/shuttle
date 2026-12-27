package ledger

import (
	"database/sql"
	"encoding/json"
	"slices"
)

// reworkUnanswered is why a round the groomer never answered carries no
// proposal, once a later one is made on the report.
const reworkUnanswered = "the report was marked groomed without its groomer answering this note"

// ReworkProposal is what a report's ticket says at one updated, as its detail
// serves it (weft-service/v2 §5.8). A nil section is one the ticket has none of.
type ReworkProposal struct {
	Title       string  `json:"title"`
	Description *string `json:"description"`
	Acceptance  *string `json:"acceptance"`
}

// ReworkRound is one rework of a report made with a reviewer's note: the
// ticket's updated, groomed-at and proposal the note was made on, and the
// groomer's answer.
// Prior is the round the ticket carried before it, "" for none. A proposal is
// nil where the ledger holds none that decodes. Answer.Updated is "" until the
// ticket holds the answer: until then its other fields are what the last run
// drafted. Answer.Reason is why a round a later one passed over has no
// proposal.
type ReworkRound struct {
	ID       string
	Report   string
	Prior    string
	Note     string
	MadeAt   string
	Attempts int
	Reviewed struct {
		Updated   string
		GroomedAt string
		Proposal  *ReworkProposal
	}
	Answer struct {
		Updated   string
		GroomedAt string
		Proposal  *ReworkProposal
		Reason    string
	}
}

// Answered is whether the round is over: answered by the groomer, or passed
// over by a later round.
func (r *ReworkRound) Answered() bool { return r.Answer.Updated != "" }

// Landed is whether a ticket groomed at groomedAt holds the drafted answer,
// which a run that failed after its ticket write leaves unrecorded.
func (r *ReworkRound) Landed(groomedAt string) bool {
	return groomedAt != "" && r.Answer.GroomedAt == groomedAt
}

const reworkRoundColumns = `id,report,prior,note,made_at,reviewed_updated,reviewed_groomed_at,reviewed_proposal,attempts,
	answer_updated,answer_groomed_at,answer_proposal`

// PutReworkRound stores r ahead of the ticket's write, which is what makes it a
// round. It writes nothing else: the ticket may refuse r, and what the report
// and its earlier rounds read as then stands.
func (s *Store) PutReworkRound(r *ReworkRound) error {
	reviewed, err := json.Marshal(r.Reviewed.Proposal)
	if err != nil {
		return err
	}
	_, err = s.db.Exec(`INSERT INTO snag_rework_rounds(id,report,prior,note,made_at,reviewed_updated,reviewed_groomed_at,reviewed_proposal)
		VALUES(?,?,?,?,?,?,?,?)`, r.ID, r.Report, nullString(r.Prior), r.Note, r.MadeAt, r.Reviewed.Updated,
		nullString(r.Reviewed.GroomedAt), string(reviewed))
	return err
}

// RecordReworkMade dates the round as the ticket holds it.
func (t *WeftTx) RecordReworkMade(id, madeAt string) error {
	_, err := t.tx.Exec(`UPDATE snag_rework_rounds SET made_at=? WHERE id=?`, madeAt, id)
	return err
}

// ReworkRound is the round stored under id, or sql.ErrNoRows.
func (s *Store) ReworkRound(id string) (*ReworkRound, error) {
	return scanReworkRound(s.db.QueryRow(`SELECT `+reworkRoundColumns+` FROM snag_rework_rounds WHERE id=?`, id))
}

// ReworkRounds are the report's rounds, oldest first, up to last, the one its
// ticket carries: "" is none. Only the last can wait for an answer: one before
// it that the ledger holds unanswered was passed over by the round after it,
// which reviewed its drafted answer or a ticket groomed without one.
func (s *Store) ReworkRounds(report, last string) ([]*ReworkRound, error) {
	rows, err := s.db.Query(`SELECT `+reworkRoundColumns+` FROM snag_rework_rounds WHERE report=?`, report)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	byID := map[string]*ReworkRound{}
	for rows.Next() {
		r, err := scanReworkRound(rows)
		if err != nil {
			return nil, err
		}
		byID[r.ID] = r
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var rounds []*ReworkRound
	var next *ReworkRound
	for r := byID[last]; r != nil; r = byID[r.Prior] {
		if next != nil && !r.Answered() {
			if !r.Landed(next.Reviewed.GroomedAt) {
				r.Answer.GroomedAt, r.Answer.Proposal, r.Answer.Reason = next.Reviewed.Updated, nil, reworkUnanswered
			}
			r.Answer.Updated = next.Reviewed.Updated
		}
		rounds, next = append(rounds, r), r
	}
	slices.Reverse(rounds)
	return rounds, nil
}

// ReportsAwaitingRework are the reports with a round held unanswered that has
// had fewer than maxAttempts groomer runs, or drafted an answer its ticket may
// hold. The ticket decides whether a groom is due: the ledger cannot tell which
// round it carries.
func (s *Store) ReportsAwaitingRework(maxAttempts int) ([]string, error) {
	rows, err := s.db.Query(`SELECT report FROM snag_rework_rounds
		WHERE answer_updated IS NULL AND (attempts < ? OR answer_groomed_at IS NOT NULL)
		GROUP BY report ORDER BY min(rowid)`, maxAttempts)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var reports []string
	for rows.Next() {
		var report string
		if err := rows.Scan(&report); err != nil {
			return nil, err
		}
		reports = append(reports, report)
	}
	return reports, rows.Err()
}

// RecordReworkAttempt counts one more groomer run launched for the round, and
// is the count.
func (s *Store) RecordReworkAttempt(id string) (int, error) {
	var attempts int
	err := s.db.QueryRow(`UPDATE snag_rework_rounds SET attempts = attempts + 1 WHERE id=? RETURNING attempts`, id).Scan(&attempts)
	return attempts, err
}

// DraftReworkAnswer holds the answer a run is about to write on the ticket,
// groomed at groomedAt, in place of any an earlier run drafted.
func (s *Store) DraftReworkAnswer(id, groomedAt string, answer ReworkProposal) error {
	doc, err := json.Marshal(answer)
	if err != nil {
		return err
	}
	_, err = s.db.Exec(`UPDATE snag_rework_rounds SET answer_groomed_at=?, answer_proposal=? WHERE id=? AND answer_updated IS NULL`,
		groomedAt, string(doc), id)
	return err
}

// RecordReworkAnswer ends the round with its drafted answer, which the ticket
// holds since updated.
func (s *Store) RecordReworkAnswer(id, updated string) error {
	_, err := s.db.Exec(`UPDATE snag_rework_rounds SET answer_updated=? WHERE id=?`, updated, id)
	return err
}

func scanReworkRound(row interface{ Scan(...any) error }) (*ReworkRound, error) {
	var r ReworkRound
	var prior, reviewedAt, reviewed, updated, groomedAt, answer sql.NullString
	if err := row.Scan(&r.ID, &r.Report, &prior, &r.Note, &r.MadeAt, &r.Reviewed.Updated, &reviewedAt, &reviewed, &r.Attempts,
		&updated, &groomedAt, &answer); err != nil {
		return nil, err
	}
	r.Prior, r.Reviewed.GroomedAt, r.Reviewed.Proposal = prior.String, reviewedAt.String, reworkProposal(reviewed.String)
	r.Answer.Updated, r.Answer.GroomedAt = updated.String, groomedAt.String
	r.Answer.Proposal = reworkProposal(answer.String)
	return &r, nil
}

// reworkProposal is doc as a proposal, nil where it is not one.
func reworkProposal(doc string) *ReworkProposal {
	var p ReworkProposal
	if json.Unmarshal([]byte(doc), &p) != nil || p.Title == "" {
		return nil
	}
	return &p
}
