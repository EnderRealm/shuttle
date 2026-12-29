// Package tkclient calls the /api of the tk server a hosted machine's tickets
// are on (docs/api.md in github.com/EnderRealm/ticket is the contract). It
// holds no store and falls back to none: a server that cannot be reached, or
// that cannot read its store, is an error the caller refuses on.
package tkclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/provider/tkconfig"
)

// requestTimeout bounds one request, so a server that accepts and never
// answers is unavailable rather than a hang.
const requestTimeout = 30 * time.Second

// maxErrorBytes bounds how much of a refusal's body is read.
const maxErrorBytes = 64 << 10

// The error kinds (docs/api.md, Errors) that pkg/ticket has an error for.
const (
	kindConflict               = "conflict"
	kindPreconditionConflict   = "precondition_conflict"
	kindActionConflict         = "action_conflict"
	kindTransitionNotPermitted = "transition_not_permitted"
	kindNotFound               = "not_found"
	kindRefused                = "refused"
)

// Error is a refusal the server answered. Kind is the published kind, or ""
// where the answer carried none, as a proxy's 502 does.
type Error struct {
	Server  string
	Status  int
	Kind    string
	Message string
}

func (e *Error) Error() string {
	if e.Status >= http.StatusInternalServerError {
		return fmt.Sprintf("tk server %s is unavailable: %s", e.Server, e.Message)
	}
	return fmt.Sprintf("tk server %s: %s", e.Server, e.Message)
}

// Unwrap is the error pkg/ticket returns for the same refusal by a local
// store, so a caller branches on one whichever answered.
func (e *Error) Unwrap() error {
	switch e.Kind {
	case kindConflict, kindPreconditionConflict:
		return ticket.ErrConflict
	case kindActionConflict:
		return ticket.ErrActionConflict
	case kindTransitionNotPermitted:
		return ticket.ErrTransitionNotPermitted
	}
	return nil
}

// Client is one tk server as this machine calls it. It keeps the last graph it
// read, so a caller holding on to one Client refetches the graph only when the
// server's revision has moved.
type Client struct {
	server    string
	tokenFile string

	// fetching admits one graph fetch at a time: callers that find the graph
	// moved wait for the first one's.
	fetching chan struct{}

	mu       sync.Mutex
	held     *ticket.Snapshot
	revision string
}

// New is a client of the server cfg names.
func New(cfg tkconfig.Config) *Client {
	return &Client{server: cfg.Server, tokenFile: cfg.ServerTokenFile, fetching: make(chan struct{}, 1)}
}

// Serves is whether the client calls the server cfg names, as cfg names it.
func (c *Client) Serves(cfg tkconfig.Config) bool {
	return c.server == cfg.Server && c.tokenFile == cfg.ServerTokenFile
}

// Status is the revision of the graph the server holds now, and whether that
// graph is every ticket there is.
type Status struct {
	Snapshot string `json:"snapshot"`
	Complete bool   `json:"complete"`
}

// Status asks the server for its current revision.
func (c *Client) Status(ctx context.Context) (Status, error) {
	var status Status
	err := c.call(ctx, http.MethodGet, "/api/status", nil, &status)
	return status, err
}

// Snapshot is the server's whole graph as it reads now. Every call asks the
// server; the graph is fetched only where the revision it answers is not the
// one held. The snapshot is shared between callers, who must not change it or
// its tickets, and may be incomplete, which is the caller's to refuse.
func (c *Client) Snapshot(ctx context.Context) (*ticket.Snapshot, error) {
	status, err := c.Status(ctx)
	if err != nil {
		return nil, err
	}
	if snap := c.heldAt(status); snap != nil {
		return snap, nil
	}
	select {
	case c.fetching <- struct{}{}:
	case <-ctx.Done():
		return nil, fmt.Errorf("tk server %s: wait for the graph: %w", c.server, ctx.Err())
	}
	defer func() { <-c.fetching }()
	if snap := c.heldAt(status); snap != nil {
		return snap, nil
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	resp, err := c.do(ctx, http.MethodGet, "/api/graph?full=true", nil, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	snap, err := ticket.SnapshotFromGraph(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("tk server %s: %w", c.server, err)
	}
	revision := snap.Revision()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.held, c.revision = snap, revision
	return snap, nil
}

func (c *Client) heldAt(status Status) *ticket.Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.held != nil && c.revision == status.Snapshot && c.held.Complete == status.Complete {
		return c.held
	}
	return nil
}

// Call runs one of the server's ticket operations, POST /api/<tool>, with args
// as its JSON arguments, and decodes the result into out unless it is nil.
func (c *Client) Call(ctx context.Context, tool string, args, out any) error {
	body, err := json.Marshal(args)
	if err != nil {
		return err
	}
	return c.call(ctx, http.MethodPost, "/api/"+tool, body, out)
}

// Events holds one connection to the server's event stream and calls moved for
// each revision it announces, until ctx or the stream ends. The connection
// resumes from the graph held, so the server announces at once any revision
// missed since that was read. An event carries no diff: the caller reads the
// graph again.
func (c *Client) Events(ctx context.Context, moved func()) error {
	header := http.Header{}
	c.mu.Lock()
	if c.revision != "" {
		header.Set("Last-Event-ID", c.revision)
	}
	c.mu.Unlock()
	resp, err := c.do(ctx, http.MethodGet, "/api/events", nil, header)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	lines := bufio.NewScanner(resp.Body)
	for lines.Scan() {
		if strings.HasPrefix(lines.Text(), "id:") {
			moved()
		}
	}
	if err := lines.Err(); err != nil {
		return fmt.Errorf("tk server %s: event stream: %w", c.server, err)
	}
	return fmt.Errorf("tk server %s: the event stream ended", c.server)
}

func (c *Client) call(ctx context.Context, method, path string, body []byte, out any) error {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	resp, err := c.do(ctx, method, path, body, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if out == nil {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("tk server %s: decode the answer to %s %s: %w", c.server, method, path, err)
	}
	return nil
}

// do sends one request and is its 200 response, whose body the caller closes.
// The token goes in the Authorization header and nowhere else.
func (c *Client) do(ctx context.Context, method, path string, body []byte, header http.Header) (*http.Response, error) {
	token, err := c.token()
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, c.server+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	for key, values := range header {
		req.Header[key] = values
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("tk server %s is unreachable: %w", c.server, err)
	}
	if resp.StatusCode == http.StatusOK {
		return resp, nil
	}
	defer resp.Body.Close()
	refusal := &Error{Server: c.server, Status: resp.StatusCode}
	var answer struct {
		Error string `json:"error"`
		Kind  string `json:"kind"`
	}
	data, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
	if json.Unmarshal(data, &answer) != nil || answer.Error == "" {
		refusal.Message = fmt.Sprintf("%s %s answered %s", method, path, resp.Status)
	} else {
		refusal.Kind, refusal.Message = answer.Kind, answer.Error
	}
	return nil, refusal
}

// token reads the bearer token, on every request so a replaced one is picked
// up with no restart. A file with any group or other permission bit is
// refused, as tk refuses it.
func (c *Client) token() (string, error) {
	info, err := os.Stat(c.tokenFile)
	if err != nil {
		return "", fmt.Errorf("tk server token file: %w", err)
	}
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		return "", fmt.Errorf("tk server token file %s is mode %04o: it must be readable and writable by its owner alone (chmod 600)", c.tokenFile, perm)
	}
	data, err := os.ReadFile(c.tokenFile)
	if err != nil {
		return "", fmt.Errorf("tk server token file: %w", err)
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", fmt.Errorf("tk server token file %s is empty", c.tokenFile)
	}
	return token, nil
}
