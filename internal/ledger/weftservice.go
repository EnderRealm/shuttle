package ledger

import (
	"database/sql"
	"errors"
	"time"
)

// WeftInternalErrorWindow is how far back the weft service's internal errors
// are kept and reported.
const WeftInternalErrorWindow = 24 * time.Hour

// weftTKWritesKey is the weft_settings row of the daemon's last check that the
// tk server accepts its writes.
const weftTKWritesKey = "tk_writes"

// WeftInternalError is one request the weft service could not answer.
type WeftInternalError struct {
	At, Route, Reason string
}

// RecordWeftInternalError records a request answered with an internal error,
// and removes those the window has aged out.
func (s *Store) RecordWeftInternalError(route, reason string) error {
	return s.withTx(func(tx *sql.Tx) error {
		if _, err := tx.Exec(`DELETE FROM weft_internal_errors WHERE at<?`, s.weftInternalErrorCutoff()); err != nil {
			return err
		}
		_, err := tx.Exec(`INSERT INTO weft_internal_errors(at,route,reason) VALUES(?,?,?)`, s.timestamp(), route, reason)
		return err
	})
}

// WeftInternalErrors is how many internal errors the window holds and the last
// of them, nil for none.
func (s *Store) WeftInternalErrors() (int, *WeftInternalError, error) {
	var count int
	last := &WeftInternalError{}
	// One statement, so the count and the row are of one read.
	err := s.db.QueryRow(`SELECT COUNT(*) OVER (), at, route, reason FROM weft_internal_errors
		WHERE at>=? ORDER BY at DESC, rowid DESC LIMIT 1`, s.weftInternalErrorCutoff()).
		Scan(&count, &last.At, &last.Route, &last.Reason)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil, nil
	}
	if err != nil {
		return 0, nil, err
	}
	return count, last, nil
}

func (s *Store) weftInternalErrorCutoff() string {
	return s.now().Add(-WeftInternalErrorWindow).UTC().Format(time.RFC3339)
}

// SetWeftTKWrites stores the daemon's last check of the tk server's writes, ""
// for none.
func (s *Store) SetWeftTKWrites(check string) error {
	_, err := s.db.Exec(`INSERT INTO weft_settings(key,value) VALUES(?,?)
		ON CONFLICT(key) DO UPDATE SET value=excluded.value`, weftTKWritesKey, check)
	return err
}

// WeftTKWrites is what SetWeftTKWrites last stored, "" for none.
func (s *Store) WeftTKWrites() (string, error) {
	var check string
	err := s.db.QueryRow(`SELECT value FROM weft_settings WHERE key=?`, weftTKWritesKey).Scan(&check)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return check, err
}
