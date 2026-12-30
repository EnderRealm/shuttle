package ledger

import (
	"path/filepath"
	"testing"
)

// A ledger from before rework rounds opens with none and keeps its reports,
// and takes a round of one.
func TestSchemaSixteenMigratesToSeventeen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runs.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutSnagReport("report-1", []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{`ALTER TABLE weft_segments DROP COLUMN observed_install`, `ALTER TABLE weft_runs DROP COLUMN handoff`, `DROP TABLE weft_internal_errors`, `DROP TABLE weft_clients`, `DROP TABLE snag_rework_rounds`, `UPDATE schema_meta SET value='16' WHERE key='schema_version'`} {
		if _, err := s.db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	s.Close()
	if s, err = Open(path); err != nil {
		t.Fatalf("migrate 16 to 17: %v", err)
	}
	defer s.Close()
	var version string
	if err := s.db.QueryRow(`SELECT value FROM schema_meta WHERE key='schema_version'`).Scan(&version); err != nil || version != "20" {
		t.Fatalf("version = %q %v", version, err)
	}
	if rounds, err := s.ReportsAwaitingRework(3); err != nil || len(rounds) != 0 {
		t.Fatalf("reports with a round after the migration = %v %v, want none", rounds, err)
	}
	round := &ReworkRound{ID: "round-1", Report: "report-1", Note: "Why?", MadeAt: "2026-10-02T18:20:15.000Z"}
	round.Reviewed.Updated, round.Reviewed.Proposal = "2026-10-02T18:13:40.000Z", &ReworkProposal{Title: "Reviewed"}
	if err := s.PutReworkRound(round); err != nil {
		t.Fatal(err)
	}
	if rounds, err := s.ReworkRounds("report-1", "round-1"); err != nil || len(rounds) != 1 || rounds[0].Note != "Why?" ||
		rounds[0].Reviewed.Proposal == nil || rounds[0].Reviewed.Proposal.Title != "Reviewed" || rounds[0].Answered() {
		t.Fatalf("rounds = %+v %v, want the one put", rounds, err)
	}
}
