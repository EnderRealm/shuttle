package ledger

import (
	"path/filepath"
	"testing"
)

// A ledger from before clients were recorded opens with none and keeps its
// reports, and takes one.
func TestSchemaSeventeenMigratesToEighteen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runs.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutSnagReport("report-1", []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	if err := s.PutReworkRound(&ReworkRound{ID: "round-1", Report: "report-1", Note: "Why?", MadeAt: "2026-10-02T18:20:15.000Z"}); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{`ALTER TABLE weft_segments DROP COLUMN observed_install`, `ALTER TABLE weft_runs DROP COLUMN handoff`, `DROP TABLE weft_internal_errors`, `DROP TABLE weft_clients`, `UPDATE schema_meta SET value='17' WHERE key='schema_version'`} {
		if _, err := s.db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	s.Close()
	if s, err = Open(path); err != nil {
		t.Fatalf("migrate 17 to 18: %v", err)
	}
	defer s.Close()
	var version string
	if err := s.db.QueryRow(`SELECT value FROM schema_meta WHERE key='schema_version'`).Scan(&version); err != nil || version != "20" {
		t.Fatalf("version = %q %v", version, err)
	}
	if rounds, err := s.ReworkRounds("report-1", "round-1"); err != nil || len(rounds) != 1 {
		t.Fatalf("rounds after the migration = %+v %v, want the one put", rounds, err)
	}
	if clients, err := s.WeftClients(); err != nil || len(clients) != 0 {
		t.Fatalf("clients after the migration = %+v %v, want none", clients, err)
	}
	if err := s.RecordWeftClient(WeftClientReport{Device: "device-1", Build: "142"}); err != nil {
		t.Fatal(err)
	}
	if clients, err := s.WeftClients(); err != nil || len(clients) != 1 || clients[0].Build.String != "142" {
		t.Fatalf("clients = %+v %v, want the one recorded", clients, err)
	}
}
