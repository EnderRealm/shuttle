package weftremote

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/ledger"
)

// A server that stops marking shuttle a delegate is reported by the next check,
// and from the daemon's start, with no client having asked for anything, and no
// check changes a ticket. A promote it then refuses is an internal error that a
// reopened ledger still holds. What is recorded of either is one bounded line.
func TestTKWritesAndInternalErrors(t *testing.T) {
	s := newReportStudio(t)
	const id = "loom/first-0001"
	s.ticket("loom", "first-0001", "First", ticket.StatusBacklog)
	s.sync()
	server := host(t, s.central, s.tkConfig)
	url := server.URL
	before := s.ticketFile(id)

	s.service.checkTKWrites(context.Background())
	check, err := ReadTKWrites(s.store, url)
	if err != nil || !*check.Accepted || check.Reason != "" {
		t.Fatalf("delegate: %+v, %v", check, err)
	}

	refused := func(since time.Time) {
		t.Helper()
		waitFor(t, func() bool {
			check, err = ReadTKWrites(s.store, url)
			return err == nil && !*check.Accepted && check.CheckedAt.After(since)
		})
		if !strings.Contains(check.Reason, "source is the authenticated caller (shuttle)") {
			t.Fatalf("refusal = %q", check.Reason)
		}
	}
	interval := s.service.tkWritesPoll
	s.service.tkWritesPoll = 20 * time.Millisecond
	polling, stop := context.WithCancel(context.Background())
	var watching sync.WaitGroup
	watching.Go(func() { s.service.watchTKWrites(polling) })
	server.Undelegate()
	refused(time.Time{})
	stop()
	watching.Wait()
	s.service.tkWritesPoll = interval

	started := time.Now()
	listener, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- s.service.Serve(ctx, listener) }()
	defer func() {
		cancel()
		if err := <-served; err != nil {
			t.Error(err)
		}
	}()
	refused(started)
	if after := s.ticketFile(id); string(after) != string(before) {
		t.Fatalf("the checks changed the ticket:\n%s", after)
	}

	if got := s.edit(id, "promote", editBody("ready", nil, "backlog", 2)); got.code != http.StatusInternalServerError {
		t.Fatalf("promote = %d %s", got.code, got.raw)
	}
	reopened, err := ledger.Open(filepath.Join(s.root, "runs.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	count, last, err := reopened.WeftInternalErrors()
	if err != nil || count != 1 || last.Route != "POST /v2/tickets/"+id+"/edit" ||
		!strings.Contains(last.Reason, "source is the authenticated caller") || last.At == "" {
		t.Fatalf("internal errors = %d %+v, %v", count, last, err)
	}

	server.Intercept(func(w http.ResponseWriter, _ *http.Request) bool {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{"kind": "bad_request", "error": "refused:\n" + strings.Repeat("日", 1000)})
		return true
	})
	s.service.checkTKWrites(context.Background())
	if check, err = ReadTKWrites(s.store, url); err != nil || *check.Accepted {
		t.Fatalf("a long refusal: %+v, %v", check, err)
	}
	s.errorBody(http.MethodGet, "/v2/tickets/loom/"+strings.Repeat("a%0A", 1000), http.StatusInternalServerError, "malformed")
	if count, last, err = s.store.WeftInternalErrors(); err != nil || count != 2 || !strings.HasPrefix(last.Route, "GET /v2/tickets/loom/a a") {
		t.Fatalf("a long route = %d %+v, %v", count, last, err)
	}
	for _, text := range []string{check.Reason, last.Reason, last.Route} {
		if len(text) > maxFaultBytes || len(text) < maxFaultBytes-utf8.UTFMax || !utf8.ValidString(text) || strings.Contains(text, "\n") {
			t.Errorf("recorded %d bytes: %q", len(text), text)
		}
	}
	for _, reason := range []string{check.Reason, last.Reason} {
		if !strings.Contains(reason, "refused: 日") {
			t.Errorf("reason = %q, want the server's words", reason)
		}
	}
	server.Intercept(nil)

	server.Stop()
	s.service.checkTKWrites(context.Background())
	if _, err := ReadTKWrites(s.store, url); err == nil || !strings.Contains(err.Error(), "unavailable") {
		t.Fatalf("an unreachable server: %v", err)
	}
	config, err := os.ReadFile(s.tkConfig)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.tkConfig, []byte("server: tk.invalid\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s.service.checkTKWrites(context.Background())
	if err := os.WriteFile(s.tkConfig, config, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadTKWrites(s.store, url); err == nil || !strings.Contains(err.Error(), "not an http(s) URL") {
		t.Fatalf("a config the check could not read: %v", err)
	}
}
