package runner

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"shuttle/internal/agentdef"
	observercontract "shuttle/internal/observer"
	"shuttle/internal/tkclient/tkservertest"
)

// On a hosted machine an observer with a ticket scope is refused before its
// run and a person's answer releases no ticket: both write the local store,
// which stays as it was.
func TestHostedObserverWritesNotServed(t *testing.T) {
	answer := observedAnswer(t)
	to := newTicketObserver(t, "experiment.json", []*observercontract.Bundle{answer.Evidence})
	to.park(t, nil)
	parked, err := os.ReadFile(to.ticketFile)
	if err != nil {
		t.Fatal(err)
	}
	local, err := os.ReadFile(to.tk.config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(to.tk.config, append([]byte("server: https://tk.invalid\n"), local...), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := to.f.pipeline.Config
	err = validateObserverRegistration(cfg.Observers["fixture"], "claude", cfg.Paths.TKConfig)
	if err == nil || !strings.Contains(err.Error(), "tk is hosted at https://tk.invalid") {
		t.Fatalf("a ticket-scoped observer on a hosted machine = %v", err)
	}
	release := ReleaseObserved(cfg, to.entry(t, to.question.ID), answer, "request-1")
	if release.Status != observercontract.ReceiptFailed || !strings.Contains(release.Reason, "tk is hosted at https://tk.invalid") {
		t.Fatalf("release = %+v, want it failed because tk is hosted", release)
	}
	if after, err := os.ReadFile(to.ticketFile); err != nil || string(after) != string(parked) {
		t.Fatalf("the local ticket changed (%v):\n%s", err, after)
	}
}

// Preflight of a hosted machine asks the tk server in place of looking for
// central_root, and refuses the run when it does not answer.
func TestHostedPreflightAsksTheServer(t *testing.T) {
	p, d, dir, _ := preflightFixture(t)
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "tickets", "weft"), 0o755); err != nil {
		t.Fatal(err)
	}
	server := tkservertest.Start(t, root)
	p.Config.Paths.TKConfig = filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(p.Config.Paths.TKConfig, []byte(server.Config()+"projects: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	d.Manifest.Inputs = []agentdef.Input{{Provider: "tk-journal"}, {Provider: "tk-tickets"}}
	if _, err := p.Check(context.Background(), d, dir); err != nil {
		t.Fatal(err)
	}
	server.Stop()
	if _, err := p.Check(context.Background(), d, dir); err == nil || !strings.Contains(err.Error(), "input.tk-tickets") {
		t.Fatalf("preflight with the tk server away = %v", err)
	}
}
