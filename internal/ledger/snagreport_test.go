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
	for _, stmt := range []string{`DROP TABLE snag_reports`, `UPDATE schema_meta SET value='13' WHERE key='schema_version'`} {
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
	if err := s.db.QueryRow(`SELECT value FROM schema_meta WHERE key='schema_version'`).Scan(&version); err != nil || version != "14" {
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
