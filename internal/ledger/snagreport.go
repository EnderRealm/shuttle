package ledger

import (
	"database/sql"
	"errors"
)

// SnagReport is a report snag's intake stored (snag report contract §3.2)
// and how far it is filed: its picture hosted, its ticket filed, or why the
// last attempt stopped short.
type SnagReport struct {
	ID         string
	Body       []byte
	ReceivedAt string
	ImageID    string
	ImageURL   string
	Ticket     string
	Reason     string
}

const snagReportColumns = `id,body,received_at,image_id,image_url,ticket,reason`

// PutSnagReport stores the report under id at the store's clock unless one is
// stored there already, and is the stored report and whether this call stored
// it. The check and the insert are one transaction, so two sends of one id
// store one report.
func (s *Store) PutSnagReport(id string, body []byte) (*SnagReport, bool, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()
	stored, err := scanSnagReport(tx.QueryRow(`SELECT `+snagReportColumns+` FROM snag_reports WHERE id=?`, id))
	if err == nil {
		return stored, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, false, err
	}
	r := &SnagReport{ID: id, Body: body, ReceivedAt: s.now().UTC().Format("2006-01-02T15:04:05.000Z")}
	if _, err := tx.Exec(`INSERT INTO snag_reports(id,body,received_at) VALUES(?,?,?)`, r.ID, r.Body, r.ReceivedAt); err != nil {
		return nil, false, err
	}
	if err := tx.Commit(); err != nil {
		return nil, false, err
	}
	return r, true, nil
}

// SnagReport is the report stored under id, or sql.ErrNoRows.
func (s *Store) SnagReport(id string) (*SnagReport, error) {
	return scanSnagReport(s.db.QueryRow(`SELECT `+snagReportColumns+` FROM snag_reports WHERE id=?`, id))
}

// UnfiledSnagReports are the stored reports no ticket is recorded for, in the
// order they were received.
func (s *Store) UnfiledSnagReports() ([]*SnagReport, error) {
	rows, err := s.db.Query(`SELECT ` + snagReportColumns + ` FROM snag_reports WHERE ticket IS NULL ORDER BY received_at, id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*SnagReport
	for rows.Next() {
		r, err := scanSnagReport(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// RecordSnagReportImage records the report's picture as Folio hosts it.
func (s *Store) RecordSnagReportImage(id, imageID, imageURL string) error {
	_, err := s.db.Exec(`UPDATE snag_reports SET image_id=?, image_url=? WHERE id=?`, imageID, imageURL, id)
	return err
}

// RecordSnagReportTicket records the ticket the report was filed as, which
// clears why an earlier attempt stopped short.
func (s *Store) RecordSnagReportTicket(id, ticket string) error {
	_, err := s.db.Exec(`UPDATE snag_reports SET ticket=?, reason=NULL WHERE id=?`, ticket, id)
	return err
}

// RecordSnagReportReason records why the last attempt to file the report
// stopped short.
func (s *Store) RecordSnagReportReason(id, reason string) error {
	_, err := s.db.Exec(`UPDATE snag_reports SET reason=? WHERE id=?`, nullString(reason), id)
	return err
}

func scanSnagReport(row interface{ Scan(...any) error }) (*SnagReport, error) {
	var r SnagReport
	var imageID, imageURL, ticket, reason sql.NullString
	if err := row.Scan(&r.ID, &r.Body, &r.ReceivedAt, &imageID, &imageURL, &ticket, &reason); err != nil {
		return nil, err
	}
	r.ImageID, r.ImageURL, r.Ticket, r.Reason = imageID.String, imageURL.String, ticket.String, reason.String
	return &r, nil
}
