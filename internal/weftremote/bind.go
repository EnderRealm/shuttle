package weftremote

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"regexp"
	"strings"

	"shuttle/internal/gitenv"
	"shuttle/internal/ledger"
	"shuttle/internal/sandbox"
)

// projectBindCapability is §5.10's extension.
const projectBindCapability = "project_bind"

var projectBind = regexp.MustCompile(`^/v2/projects/([^/]+)/bind$`)

// Bound is a bind its Binder has provisioned and written, the restart hold
// up and the updater's lock held: what is left is the restart.
type Bound struct {
	// Checkout is the hosted checkout the binding names.
	Checkout string
	// Restart hands the restart, the hold and the lock to a helper that
	// outlives this daemon, and returns once it is started. Where it fails,
	// the hold is already down.
	Restart func() error
	// Release takes the hold down and drops the lock, for a bind whose
	// restart is never handed off.
	Release func()
}

// Binder is `shuttle weft bind`'s provisioning and write for project, cloned
// from origin, with each step written to log. A refusal that is a
// *RestartBlocked is restart_blocked; any other is bind_failed. Either leaves
// config.json as it was.
type Binder func(ctx context.Context, project, origin string, log io.Writer) (*Bound, error)

// RestartBlocked is a bind refused because the restart it ends in would kill
// work, or cannot be held: §5.10's restart_blocked.
type RestartBlocked struct{ Err error }

func (e *RestartBlocked) Error() string { return e.Err.Error() }
func (e *RestartBlocked) Unwrap() error { return e.Err }

// SetBinder is the bind POST /v2/projects/{project}/bind runs. It is set
// before Serve.
func (s *Service) SetBinder(b Binder) {
	s.binder = b
}

// handleProjectBind binds an unavailable no_binding project (§5.10). The
// request is held open for the clone, outside stateMu; the 202 is recorded
// under its key before the restart is handed off, so a client cut off by the
// restart reads it from its retry.
func (s *Service) handleProjectBind(w http.ResponseWriter, r *http.Request, project string) {
	key := r.Header.Get("Idempotency-Key")
	keySum := sha256.Sum256([]byte(key))
	keyHash := hex.EncodeToString(keySum[:])
	if validIdempotencyKey(key) {
		defer s.awaitBind(key, keyHash, project)()
	}
	var bound *Bound
	handedOff := false
	s.mutateV2(w, r, func(body []byte, key string) (v2Commit, error) {
		var req struct {
			ContractVersion string `json:"contract_version"`
		}
		if err := decodeV2(body, &req); err != nil {
			return refusedBy(err), nil
		}
		c, err := s.clientCatalog()
		if err != nil {
			return nil, err
		}
		p := c.byName[project]
		if p == nil {
			return refused("project_not_found", "no project %s is registered in %s on this host", project, s.cfg.Paths.TKConfig), nil
		}
		if p.State != projectUnavailable || p.ReasonCode != "no_binding" {
			state := p.State
			if p.ReasonCode != "" {
				state += " " + p.ReasonCode
			}
			return refused("project_not_unbound", "%s is %s, not %s no_binding: it is bound already, to %s, and a bind writes no binding over another; nothing provisioned",
				project, state, projectUnavailable, s.cfg.Weft.Repositories[project]), nil
		}
		if p.tkPath == "" {
			return refused("no_origin", "%s is registered in %s with no path, so there is no checkout to read an origin from; nothing provisioned",
				project, s.cfg.Paths.TKConfig), nil
		}
		origin, printed := gitOrigin(p.tkPath)
		if origin == "" {
			return refused("no_origin", "%s's path in %s, %s, has no git origin: git remote get-url origin printed %s; nothing provisioned",
				project, s.cfg.Paths.TKConfig, p.tkPath, printed), nil
		}
		if s.binder == nil {
			return nil, errors.New("no binder is set, so no bind can run")
		}
		// A client cut off during the clone retries with its key; the bind it
		// started runs on, and its response is what that retry reads.
		steps := &bindLog{s: s, prefix: fmt.Sprintf("weft bind host=%s key=%s project=%s: ", s.hostID, keyHash, project)}
		b, err := s.binder(context.WithoutCancel(r.Context()), project, origin, steps)
		steps.flush()
		var blocked *RestartBlocked
		switch {
		case errors.As(err, &blocked):
			return refused("restart_blocked", "%s", strings.TrimPrefix(err.Error(), "bind: ")), nil
		case err != nil:
			return refused("bind_failed", "%s", strings.TrimPrefix(err.Error(), "bind: ")), nil
		}
		bound = b
		repository := b.Checkout
		if canonical, err := sandbox.CanonicalRepository(repository); err == nil {
			repository = canonical
		}
		return func(*ledger.WeftTx) (v2Outcome, error) {
			return v2Outcome{
				status: http.StatusAccepted,
				fields: map[string]any{"bind": map[string]any{
					"project": project, "origin": origin, "repository_id": sandbox.RepositoryID(repository),
					"repository": repository, "restart": "pending",
				}},
				after: func() {
					handedOff = true
					if f, ok := w.(http.Flusher); ok {
						f.Flush()
					}
					if err := b.Restart(); err != nil {
						s.log.Printf("weft bind host=%s key=%s project=%s: %v", s.hostID, keyHash, project, err)
						return
					}
					s.log.Printf("weft bind host=%s key=%s project=%s: restart handed off; the daemon restarts once the helper has waited out this response", s.hostID, keyHash, project)
				},
			}, nil
		}, nil
	})
	if bound != nil && !handedOff {
		// The 202 was not recorded: config.json is written and the daemon
		// reads it at its next start.
		bound.Release()
		s.log.Printf("weft bind host=%s key=%s project=%s: the response was not recorded, so the restart was not handed off; config.json is written, and the daemon reads it at its next start", s.hostID, keyHash, project)
	}
}

// awaitBind makes the bind under key the only one in flight under it,
// waiting out one already running, and returns what ends it. A client cut off
// during the clone resends with its key; without this its retry would run the
// bind again, be refused the updater's lock, and record restart_blocked under
// the key ahead of the bind that holds it. Once the first has ended, its
// response is recorded and the retry replays it.
func (s *Service) awaitBind(key, keyHash, project string) func() {
	id := s.tokenID + "\x00" + key
	s.bindsMu.Lock()
	for {
		running, ok := s.binds[id]
		if !ok {
			break
		}
		s.bindsMu.Unlock()
		s.log.Printf("weft bind host=%s key=%s project=%s: waiting for the bind in flight under this key", s.hostID, keyHash, project)
		<-running
		s.bindsMu.Lock()
	}
	done := make(chan struct{})
	s.binds[id] = done
	s.bindsMu.Unlock()
	return func() {
		s.bindsMu.Lock()
		delete(s.binds, id)
		s.bindsMu.Unlock()
		close(done)
	}
}

// bindLog writes each line a bind prints to the host's log as it is printed,
// so a clone that runs for minutes is followed there step by step.
type bindLog struct {
	s       *Service
	prefix  string
	pending []byte
}

// flush writes a last line the bind printed with no newline.
func (l *bindLog) flush() {
	l.Write([]byte{'\n'})
}

func (l *bindLog) Write(p []byte) (int, error) {
	l.pending = append(l.pending, p...)
	for {
		i := bytes.IndexByte(l.pending, '\n')
		if i < 0 {
			return len(p), nil
		}
		if line := strings.TrimSpace(string(l.pending[:i])); line != "" {
			l.s.log.Print(l.prefix + line)
		}
		l.pending = l.pending[i+1:]
	}
}

// gitOrigin is what `git remote get-url origin` prints in dir, "" with what
// git printed instead where it names none.
func gitOrigin(dir string) (origin, printed string) {
	c := exec.Command("git", "-C", dir, "remote", "get-url", "origin")
	c.Env = gitenv.Env()
	out, err := c.Output()
	origin = strings.TrimSpace(string(out))
	var exit *exec.ExitError
	switch {
	case errors.As(err, &exit) && len(bytes.TrimSpace(exit.Stderr)) > 0:
		return "", strings.TrimSpace(string(exit.Stderr))
	case err != nil:
		return "", err.Error()
	case origin == "":
		return "", "nothing"
	}
	return origin, ""
}
