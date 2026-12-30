package ledger

import (
	"path/filepath"
	"testing"
)

// A ledger stamped 13 gains snag_reports, keeping its books, and a report is
// stored once under its id: a second put answers the first.
func TestSchemaThirteenMigratesToFourteen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runs.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.WeftTx(func(tx *WeftTx) error {
		_, err := tx.SyncBooks(map[string]string{"demo/book-0001": "a"})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{`ALTER TABLE weft_segments DROP COLUMN observed_install`, `ALTER TABLE weft_runs DROP COLUMN handoff`, `DROP TABLE weft_internal_errors`, `DROP TABLE weft_clients`, `DROP TABLE snag_rework_rounds`, `ALTER TABLE weft_stages DROP COLUMN verification`, `DROP TABLE snag_reports`, `UPDATE schema_meta SET value='13' WHERE key='schema_version'`} {
		if _, err := s.db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	s.Close()
	if s, err = Open(path); err != nil {
		t.Fatalf("migrate 13 to 14: %v", err)
	}
	defer s.Close()
	var version string
	var books int
	if err := s.db.QueryRow(`SELECT value FROM schema_meta WHERE key='schema_version'`).Scan(&version); err != nil || version != "20" {
		t.Fatalf("version = %q %v", version, err)
	}
	if err := s.db.QueryRow(`SELECT count(*) FROM weft_books`).Scan(&books); err != nil || books != 1 {
		t.Fatalf("books after the migration = %d %v", books, err)
	}
	first, stored, err := s.PutSnagReport("r-1", []byte(`{"a":1}`))
	if err != nil || !stored {
		t.Fatalf("first put stored=%v %v", stored, err)
	}
	again, stored, err := s.PutSnagReport("r-1", []byte(`{"a":2}`))
	if err != nil || stored || string(again.Body) != `{"a":1}` || again.ReceivedAt != first.ReceivedAt {
		t.Fatalf("second put = %+v stored=%v %v, want the first", again, stored, err)
	}
}

// A ledger stamped 14 gains each report's groom attempts and groomed_at,
// keeping its reports; only a filed report under the attempt bound and not
// groomed is left to groom.
func TestSchemaFourteenMigratesToFifteen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runs.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutSnagReport("r-1", []byte(`{"a":1}`)); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{`ALTER TABLE weft_segments DROP COLUMN observed_install`, `ALTER TABLE weft_runs DROP COLUMN handoff`, `DROP TABLE weft_internal_errors`, `DROP TABLE weft_clients`, `DROP TABLE snag_rework_rounds`, `ALTER TABLE weft_stages DROP COLUMN verification`, `ALTER TABLE snag_reports DROP COLUMN groom_attempts`, `ALTER TABLE snag_reports DROP COLUMN groomed_at`,
		`UPDATE schema_meta SET value='14' WHERE key='schema_version'`} {
		if _, err := s.db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	s.Close()
	if s, err = Open(path); err != nil {
		t.Fatalf("migrate 14 to 15: %v", err)
	}
	defer s.Close()
	var version string
	if err := s.db.QueryRow(`SELECT value FROM schema_meta WHERE key='schema_version'`).Scan(&version); err != nil || version != "20" {
		t.Fatalf("version = %q %v", version, err)
	}
	if r, err := s.SnagReport("r-1"); err != nil || string(r.Body) != `{"a":1}` || r.GroomAttempts != 0 || r.GroomedAt != "" {
		t.Fatalf("report after the migration = %+v %v", r, err)
	}
	if left, err := s.UngroomedSnagReports(3); err != nil || len(left) != 0 {
		t.Fatalf("an unfiled report is left to groom: %d %v", len(left), err)
	}
	if err := s.RecordSnagReportTicket("r-1", "demo/bug-0001"); err != nil {
		t.Fatal(err)
	}
	for want := 1; want <= 3; want++ {
		left, err := s.UngroomedSnagReports(3)
		if err != nil || len(left) != 1 {
			t.Fatalf("before attempt %d: %d left %v, want the report", want, len(left), err)
		}
		if got, err := s.RecordSnagReportGroomAttempt("r-1"); err != nil || got != want {
			t.Fatalf("attempt = %d %v, want %d", got, err, want)
		}
	}
	if left, err := s.UngroomedSnagReports(3); err != nil || len(left) != 0 {
		t.Fatalf("after three attempts %d left %v, want none", len(left), err)
	}
	if err := s.RecordSnagReportGroomed("r-1", "2026-12-02T10:00:00.000Z"); err != nil {
		t.Fatal(err)
	}
	if left, err := s.UngroomedSnagReports(10); err != nil || len(left) != 0 {
		t.Fatalf("a groomed report is left to groom: %d %v", len(left), err)
	}
}
