package tkclient

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/provider/tkconfig"
	"shuttle/internal/tkclient/tkservertest"
)

func client(t *testing.T, config string) *Client {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := tkconfig.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	return New(cfg)
}

// One graph serves every read until the server's revision moves, each read
// asks the server, and a server that cannot answer fails the read whatever
// graph is held.
func TestSnapshotFollowsTheServer(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "tickets", "weft"), 0o755); err != nil {
		t.Fatal(err)
	}
	server := tkservertest.Start(t, root)
	c, ctx := client(t, server.Config()), context.Background()

	var created ticket.Ticket
	if err := c.Call(ctx, "ticket_create", map[string]any{"project": "weft", "title": "Held graph"}, &created); err != nil {
		t.Fatal(err)
	}
	server.Requests()
	first, err := c.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := first.Get(created.ID); !ok || !first.Complete {
		t.Fatalf("snapshot holds %d tickets, complete %t, want %s", len(first.Tickets), first.Complete, created.ID)
	}
	again, err := c.Snapshot(ctx)
	if err != nil || again != first {
		t.Fatalf("an unmoved graph was read again: %v", err)
	}
	if got, want := server.Requests(), []string{"GET /api/status", "GET /api/graph", "GET /api/status"}; !slices.Equal(got, want) {
		t.Fatalf("requests = %v, want %v", got, want)
	}

	server.Call("ticket_edit", map[string]any{"id": created.ID, "title": "Moved graph"})
	moved, err := c.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := moved.Get(created.ID); got == nil || got.Title != "Moved graph" {
		t.Fatalf("ticket after a hosted edit = %+v", got)
	}

	// A write held to a state the ticket has left is the conflict a local
	// store refuses with.
	err = c.Call(ctx, "ticket_edit", map[string]any{"id": created.ID, "title": "Late", "precondition": "stale"}, nil)
	var refusal *Error
	if !errors.Is(err, ticket.ErrConflict) || !errors.As(err, &refusal) || refusal.Status != http.StatusConflict {
		t.Fatalf("stale edit = %v, want ticket.ErrConflict", err)
	}

	server.Stop()
	if snap, err := c.Snapshot(ctx); snap != nil || err == nil || !strings.Contains(err.Error(), server.URL) {
		t.Fatalf("snapshot of a stopped server = %v, %v", snap, err)
	}
}

// Each published kind pkg/ticket has an error for unwraps to it, any other to
// nothing, and no refusal carries the token.
func TestErrorKinds(t *testing.T) {
	var status int
	var body string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("the-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	c := client(t, "server: "+server.URL+"\nserver_token_file: "+token+"\n")
	known := []error{ticket.ErrConflict, ticket.ErrActionConflict, ticket.ErrTransitionNotPermitted}
	for _, test := range []struct {
		status int
		body   string
		kind   string
		want   error
	}{
		{http.StatusConflict, `{"error":"moved","kind":"precondition_conflict"}`, "precondition_conflict", ticket.ErrConflict},
		{http.StatusConflict, `{"error":"moved","kind":"conflict"}`, "conflict", ticket.ErrConflict},
		{http.StatusConflict, `{"error":"used","kind":"action_conflict"}`, "action_conflict", ticket.ErrActionConflict},
		{http.StatusUnprocessableEntity, `{"error":"no","kind":"transition_not_permitted"}`, "transition_not_permitted", ticket.ErrTransitionNotPermitted},
		{http.StatusConflict, `{"error":"held","kind":"claim_conflict"}`, "claim_conflict", nil},
		{http.StatusNotFound, `{"error":"gone","kind":"not_found"}`, "not_found", nil},
		{http.StatusUnauthorized, `{"error":"who","kind":"unauthenticated"}`, "unauthenticated", nil},
		{http.StatusServiceUnavailable, `{"error":"unread","kind":"unavailable"}`, "unavailable", nil},
		{http.StatusBadGateway, "<html>", "", nil},
	} {
		status, body = test.status, test.body
		err := c.Call(context.Background(), "ticket_show", map[string]any{}, nil)
		var refusal *Error
		if !errors.As(err, &refusal) || refusal.Kind != test.kind || refusal.Status != test.status {
			t.Fatalf("%d %s = %v", test.status, test.body, err)
		}
		for _, target := range known {
			if errors.Is(err, target) != (target == test.want) {
				t.Errorf("%d %s: errors.Is(%v) = %t", test.status, test.body, target, errors.Is(err, target))
			}
		}
		if strings.Contains(err.Error(), "the-secret") {
			t.Errorf("the refusal carries the token: %v", err)
		}
	}

	if err := os.Chmod(token, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Status(context.Background()); err == nil || !strings.Contains(err.Error(), "chmod 600") {
		t.Fatalf("a token file others can read = %v", err)
	}
}
