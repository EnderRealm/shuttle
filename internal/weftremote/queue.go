package weftremote

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/ledger"
	"shuttle/internal/sandbox"
)

var (
	runCommand         = regexp.MustCompile(`^/v2/runs/([^/]+)/(answer|stop|resume|reconcile|dismiss|fresh)$`)
	entryCancel        = regexp.MustCompile(`^/v2/queue/([^/]+)/cancel$`)
	entryDismiss       = regexp.MustCompile(`^/v2/queue/([^/]+)/dismiss$`)
	repositoryContinue = regexp.MustCompile(`^/v2/repositories/([^/]+)/continue$`)
)

// settledEntryWindow is how long a settled entry stays listed (§6.3).
const settledEntryWindow = 12 * time.Hour

// v2Commit is a mutation's work inside its one ledger transaction. A
// *ledger.WeftRefusal it returns is answered and recorded like any other
// response; any other error rolls everything back and is a 500.
type v2Commit func(t *ledger.WeftTx) (v2Outcome, error)

// v2Outcome is a successful mutation: its status, its body's fields — the
// read envelope is added — what runs once the transaction commits, and what
// undoes the commit's work outside the ledger when the transaction does not.
type v2Outcome struct {
	status  int
	fields  map[string]any
	after   func()
	abandon func()
}

func refused(code, format string, args ...any) v2Commit {
	return func(*ledger.WeftTx) (v2Outcome, error) {
		return v2Outcome{}, &ledger.WeftRefusal{Code: code, Message: fmt.Sprintf(format, args...)}
	}
}

func refusedBy(err error) v2Commit {
	return func(*ledger.WeftTx) (v2Outcome, error) { return v2Outcome{}, err }
}

// refusalStatus is §4.2's status for a code.
func refusalStatus(code string) int {
	switch {
	case code == "malformed":
		return http.StatusBadRequest
	case strings.HasSuffix(code, "_not_found"):
		return http.StatusNotFound
	case code == "upgrade_required":
		return http.StatusUpgradeRequired
	case code == "capability_not_served":
		return http.StatusNotImplemented
	case code == "bind_failed":
		return http.StatusInternalServerError
	}
	return http.StatusConflict
}

// commitCatalog is the tk read a mutation's commit is judged on: read is
// prepare's, made outside any lock, and now is that catalog as tk reads once
// the commit has its turn (currentCatalog). prepare sets read only with a
// commit that uses now; while it is nil tk is not asked again. A ticket write
// on the tk server sets write instead, which reads the server, writes it and
// reads it back at the same point, for the commit to record. So does a notebook
// write, whose release may be one, and, with ahead set, a ticket write on the
// local store.
type commitCatalog struct {
	read, now *catalog
	write     func() error
	ahead     bool
}

// mutateV2 is every v2 POST and PUT (§4.2, §6.3): a replay returns the
// original status and body and does nothing; otherwise prepare validates the
// body and reads tk outside any lock, and its commit runs in one ledger
// transaction with the idempotency record, so an admission, its dispatch and
// the response it returned are one durable fact. The workers that dispatch
// claimed start only after the commit. Each line logged names the host, the
// key's SHA-256, and the entries and runs it touched — never the token or an
// answer's text.
func (s *Service) mutateV2(w http.ResponseWriter, r *http.Request, prepare func(body []byte, key string) (v2Commit, error)) {
	s.mutateV2Limit(w, r, maxRequestBytes, new(commitCatalog), prepare)
}

// mutateV2Current is mutateV2 for a request whose commit admits or dispatches
// on on.now, or writes a ticket or a notebook.
func (s *Service) mutateV2Current(w http.ResponseWriter, r *http.Request, on *commitCatalog, prepare func(body []byte, key string) (v2Commit, error)) {
	s.mutateV2Limit(w, r, maxRequestBytes, on, prepare)
}

// mutateV2Limit is mutateV2Current for a body of at most limit bytes. on is
// made current, or its write made, under stateMu and before the transaction
// opens: the transaction holds SQLite's write lock and the store's one
// connection, which a slow tk server must not keep from the rest of the host.
func (s *Service) mutateV2Limit(w http.ResponseWriter, r *http.Request, limit int64, on *commitCatalog, prepare func(body []byte, key string) (v2Commit, error)) {
	key := r.Header.Get("Idempotency-Key")
	if !validIdempotencyKey(key) {
		s.v2Error(w, http.StatusBadRequest, "idempotency_key_missing", "Idempotency-Key must be printable ASCII and at most 128 bytes")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		s.v2Error(w, http.StatusBadRequest, "malformed", "request body is too large")
		return
	}
	keySum := sha256.Sum256([]byte(key))
	keyHash := hex.EncodeToString(keySum[:])
	bodySHA := ledger.BodySHA(body)
	s.stateMu.RLock()
	prior, err := s.store.GetWeftRequest(s.tokenID, key)
	s.stateMu.RUnlock()
	if err == nil {
		s.replayV2(w, r, prior, bodySHA, keyHash)
		return
	}
	if !errors.Is(err, sql.ErrNoRows) {
		s.v2Internal(w, err)
		return
	}
	commit, err := prepare(body, key)
	if err != nil {
		s.log.Printf("weft service host=%s key=%s: %s %s: %v", s.hostID, keyHash, r.Method, r.URL.Path, err)
		s.v2Internal(w, err)
		return
	}
	var (
		status  int
		doc     []byte
		outcome v2Outcome
		spawn   []string
		changes []ledger.WeftChange
	)
	prior = nil
	s.stateMu.Lock()
	if on.read != nil || on.write != nil {
		// A key recorded while this request waited for the lock is replayed,
		// which needs nothing of tk.
		_, err = s.store.GetWeftRequest(s.tokenID, key)
		switch {
		case !errors.Is(err, sql.ErrNoRows):
		case on.write != nil:
			err = on.write()
		default:
			on.now, err = s.currentCatalog(on.read)
		}
	}
	if err == nil {
		err = s.store.WeftTx(func(t *ledger.WeftTx) error {
			recorded, err := t.Request(s.tokenID, key)
			if err == nil {
				prior = recorded
				return nil
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			err = t.Refusable(func() error {
				var err error
				outcome, err = commit(t)
				return err
			})
			var refusal *ledger.WeftRefusal
			var fields map[string]any
			switch {
			case errors.As(err, &refusal):
				status, outcome = refusalStatus(refusal.Code), v2Outcome{}
				fields = map[string]any{"contract_version": ServiceVersion,
					"error": map[string]any{"code": refusal.Code, "message": refusal.Message}}
			case err != nil:
				return err
			default:
				asOf, err := t.AsOf()
				if err != nil {
					return err
				}
				status, fields = outcome.status, outcome.fields
				fields["contract_version"], fields["host_id"], fields["as_of"] = ServiceVersion, s.hostID, asOf
			}
			if doc, err = json.Marshal(fields); err != nil {
				return err
			}
			doc = append(doc, '\n')
			spawn, changes = t.Spawn, t.Changes
			return t.PutRequest(ledger.WeftRequest{
				TokenID: s.tokenID, Key: key, Method: r.Method, Path: r.URL.Path,
				BodySHA: bodySHA, Status: status, Response: doc,
				CreatedAt: time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
			})
		})
	}
	s.stateMu.Unlock()
	if err != nil {
		if outcome.abandon != nil {
			outcome.abandon()
		}
		s.log.Printf("weft service host=%s key=%s: %s %s: %v", s.hostID, keyHash, r.Method, r.URL.Path, err)
		s.v2Internal(w, err)
		return
	}
	if prior != nil {
		s.replayV2(w, r, prior, bodySHA, keyHash)
		return
	}
	s.log.Printf("weft service host=%s key=%s: %s %s %d", s.hostID, keyHash, r.Method, r.URL.Path, status)
	s.logChanges(keyHash, changes)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(doc)
	s.spawn(spawn)
	if outcome.after != nil {
		outcome.after()
	}
}

func (s *Service) replayV2(w http.ResponseWriter, r *http.Request, prior *ledger.WeftRequest, bodySHA, keyHash string) {
	if prior.Method != r.Method || prior.Path != r.URL.Path || prior.BodySHA != bodySHA {
		s.v2Error(w, http.StatusUnprocessableEntity, "idempotency_key_reused",
			"Idempotency-Key was already used for "+prior.Method+" "+prior.Path+" with another body")
		return
	}
	s.log.Printf("weft service host=%s key=%s: %s %s replayed %d", s.hostID, keyHash, r.Method, r.URL.Path, prior.Status)
	w.Header().Set("Idempotent-Replayed", "true")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(prior.Status)
	_, _ = w.Write(prior.Response)
}

func (s *Service) logChanges(keyHash string, changes []ledger.WeftChange) {
	if keyHash == "" {
		keyHash = "-"
	}
	for _, c := range changes {
		run := c.RunID
		if run == "" {
			run = "-"
		}
		entry := c.EntryID
		if entry == "" {
			entry = "-"
		}
		line := fmt.Sprintf("weft queue host=%s key=%s entry=%s run=%s: %s %s %s", s.hostID, keyHash, entry, run, c.Action, c.Kind, c.Ticket)
		if c.Detail != "" {
			line += " (" + strings.TrimSpace(c.Detail) + ")"
		}
		s.log.Print(line)
	}
}

func (s *Service) spawn(runs []string) {
	for _, id := range runs {
		go s.segments.Start(id)
	}
}

// decodeV2 reads a weft-service/v2 body (§1, §2.5): a body naming another
// version is 426 before anything else is read, one naming none is 400, every
// declared key must be present, and an undeclared one is refused by name.
func decodeV2(body []byte, dst any, keys ...string) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil || fields == nil {
		return &ledger.WeftRefusal{Code: "malformed", Message: "the body is not a JSON object"}
	}
	raw, ok := fields["contract_version"]
	if !ok {
		return &ledger.WeftRefusal{Code: "malformed", Message: "the body has no contract_version"}
	}
	var version string
	if err := json.Unmarshal(raw, &version); err != nil {
		return &ledger.WeftRefusal{Code: "malformed", Message: "contract_version is not a string"}
	}
	if version != ServiceVersion {
		return &ledger.WeftRefusal{Code: "upgrade_required", Message: upgradeMessage(version)}
	}
	for _, key := range keys {
		if _, ok := fields[key]; !ok {
			return &ledger.WeftRefusal{Code: "malformed", Message: "the body has no " + key}
		}
	}
	if err := decodeStrict(body, dst); err != nil {
		return &ledger.WeftRefusal{Code: "malformed", Message: err.Error()}
	}
	return nil
}

// dispatchConfig is dispatch against one tk read: entries are revalidated
// against it, runs are minted pending their landing while it is served, and
// while cleanup is served a retained run whose ticket it reads finished — a
// trial run's, in its own store — is cleaned by the host (§6.8, §11.7). Over a
// bindingCatalog, which holds no tickets, it dispatches trial entries alone.
func (s *Service) dispatchConfig(c *catalog) ledger.WeftDispatch {
	d := s.segments.dispatchBase()
	d.TrialOnly = c.snap == nil
	d.Check = s.entryCheck(c)
	if s.served("cleanup") {
		d.Finished, d.TrialFinished = c.finished, c.trials.finished
		d.Failed, d.TrialFailed = c.failed, c.trials.failed
	}
	return d
}

// cleanupDispatch is dispatchConfig over a fresh tk read, for a commit that may
// make a retained run qualify for host-started cleanup (§6.8) and has no read
// of its own. Where trial says the run is a trial's, only its own store can
// make it qualify and the read is readBindings. A client's command logs the
// projects the read leaves out, as clientCatalog does. While cleanup is not
// served nothing is read. Either way the dispatch base, which cleans nothing, is
// answered; a read that fails, or that the tk server does not answer in
// cleanupReadTimeout, is logged against what and owes the next dispatch's pass
// over every retained run, which is how the run this commit could not evaluate
// is reached.
func (s *Service) cleanupDispatch(what string, client bool, trial func() (bool, error)) ledger.WeftDispatch {
	if !s.served("cleanup") {
		return s.segments.dispatchBase()
	}
	own, err := trial()
	var c *catalog
	switch {
	case err != nil:
	case own:
		c, err = s.readBindings()
	default:
		ctx, cancel := context.WithTimeout(context.Background(), cleanupReadTimeout)
		defer cancel()
		c, err = s.readCatalogWithin(ctx)
	}
	if err != nil {
		s.cleanupOwed.Store(true)
		s.log.Printf("weft cleanup host=%s: %s evaluated no run for host cleanup, tk could not be read; the next dispatch owes the pass: %v", s.hostID, what, err)
		return s.segments.dispatchBase()
	}
	if client {
		s.logLeftOut(c)
	}
	return s.dispatchConfig(c)
}

// entryCheck is dispatch's and the catalog event's revalidation (§6.3): the
// project still bound to the repository the entry was admitted for, and the
// ticket still eligible as tk reads it. A reconcile repairs a landing in the
// repository the run was recorded in, whatever tk says now. A cleanup removes
// its run's worktree from the repository the run was created in, so it is
// held to that repository still resolving as recorded, not to the project's
// binding, which may have moved since the run was retained, nor to the
// project's registration or its ticket, which a landing may have finished
// (§6.8). A trial entry is held to its own checkout and store instead (§11.7).
func (s *Service) entryCheck(c *catalog) func(*ledger.WeftEntry) (string, string) {
	return func(e *ledger.WeftEntry) (string, string) {
		if e.Kind == ledger.WeftEntryReconcile {
			return "", ""
		}
		if e.Trial.Checkout != "" {
			return c.trials.check(e)
		}
		if e.Kind == ledger.WeftEntryCleanup {
			repo, err := sandbox.CanonicalRepository(e.Repository)
			if err != nil {
				return ledger.WeftInvalidBinding, fmt.Sprintf("%s (%s), the repository %s was admitted for, no longer resolves: %v",
					e.Repository, e.RepositoryID, e.ID, err)
			}
			if id := sandbox.RepositoryID(repo); id != e.RepositoryID {
				return ledger.WeftInvalidBinding, fmt.Sprintf("%s (%s), the repository %s was admitted for, now resolves to %s (%s)",
					e.Repository, e.RepositoryID, e.ID, repo, id)
			}
			return "", ""
		}
		p := c.byName[e.Project]
		if p == nil {
			return ledger.WeftInvalidBinding, fmt.Sprintf("project %s is no longer registered in %s", e.Project, s.cfg.Paths.TKConfig)
		}
		if p.RepositoryID != e.RepositoryID {
			now := "no checkout"
			if p.Repository != "" {
				now = p.Repository + " (" + p.RepositoryID + ")"
			}
			return ledger.WeftInvalidBinding, fmt.Sprintf("project %s is now bound to %s, not %s (%s), which %s was admitted for",
				e.Project, now, e.Repository, e.RepositoryID, e.ID)
		}
		t, ok := c.snap.Get(e.Ticket)
		if !ok {
			return ledger.WeftInvalidTicket, e.Ticket + " is no longer in tk"
		}
		reasons := tkEligibility(c.snap, p, t)
		if e.Kind == ledger.WeftEntryLaunch || e.Kind == ledger.WeftEntryFrontier {
			reasons = append(reasons, claimIneligibility(t)...)
		}
		if len(reasons) > 0 {
			return ledger.WeftInvalidTicket, describeIneligible(e.Ticket, reasons)
		}
		return "", ""
	}
}

func describeIneligible(id string, reasons []map[string]any) string {
	parts := make([]string, 0, len(reasons))
	for _, r := range reasons {
		if r["code"] == "status" {
			parts = append(parts, fmt.Sprintf("%s is %s in tk", id, r["detail"]))
			continue
		}
		parts = append(parts, fmt.Sprintf("%s is not eligible: %s (%s)", id, r["code"], r["detail"]))
	}
	return strings.Join(parts, "; ")
}

// dispatch is one pass after a commit that may have freed a slot, a
// reservation or a pause: a segment settled, or the daemon started. An owed
// cleanup pass is taken before tk is read, so the read it runs under is newer
// than the miss that owed it; one read too early to see that miss leaves it.
func (s *Service) dispatch() {
	owed := s.cleanupOwed.Swap(false)
	c, err := s.readCatalog()
	if err != nil {
		if owed {
			s.cleanupOwed.Store(true)
		}
		s.log.Printf("weft dispatch host=%s: nothing dispatched, tk could not be read: %v", s.hostID, err)
		return
	}
	s.dispatchWith(c, owed)
}

// dispatchWith is dispatch against c; owed is a cleanup pass taken before c
// was read, which this pass runs or puts back.
func (s *Service) dispatchWith(c *catalog, owed bool) {
	// worker_bin is re-probed when it changed (§2.6), so the capabilities a
	// client reads follow the installed worker. A re-probe that turns cleanup
	// served ends every finished parked run and evaluates every retained run,
	// as a restart does (§6.5, §6.8). While cleanup is not served an owed pass
	// is dropped: the turn that serves it again runs that pass.
	s.segments.refreshWorker()
	served := s.served("cleanup")
	prev := s.cleanupServed.Swap(served)
	turned := served && !prev
	d := s.dispatchConfig(c)
	owed = owed && d.Finished != nil && !turned
	var spawn []string
	var changes []ledger.WeftChange
	s.stateMu.Lock()
	now, err := s.currentCatalog(c)
	if err == nil {
		if now != c {
			c, d = now, s.dispatchConfig(now)
		}
		err = s.store.WeftTx(func(t *ledger.WeftTx) error {
			if turned {
				if err := t.EndFinishedParked(nil, c.finished, c.trials.finished); err != nil {
					return err
				}
			}
			if turned || owed {
				if err := t.CleanFinished(nil, d); err != nil {
					return err
				}
			}
			if err := t.Dispatch(d); err != nil {
				return err
			}
			spawn, changes = t.Spawn, t.Changes
			return nil
		})
	}
	s.stateMu.Unlock()
	if err != nil {
		// The pass the turn or a miss owed is retried by the next dispatch.
		if turned {
			s.cleanupServed.Store(false)
		}
		if owed {
			s.cleanupOwed.Store(true)
		}
		s.log.Printf("weft dispatch host=%s: %v", s.hostID, err)
		return
	}
	s.logChanges("", changes)
	s.spawn(spawn)
}

// Restart is §12's steps 3, 4, 5 and 7, which follow the restart pass the
// daemon has already run (steps 1 and 2) and precede the listener and any
// dispatch; then the worker probe (§2.6), the retention prune (§8.1) and the
// Codex allowance probe, which runs in the background (§5.3). The reconciles
// step 2 claimed start here, with the runs step 5 minted; then every parked
// run whose ticket tk reads finished is ended (§6.5) and every retained run of
// every project is evaluated for host-started cleanup (§6.8), which picks up
// runs parked or retained before either shipped and changes missed while the
// daemon was down, all before dispatch. Last, the catalog is recorded.
func (s *Service) Restart() error {
	if err := s.interruptTerminals(); err != nil {
		return err
	}
	s.stateMu.Lock()
	released, changes, spawn, err := s.store.RestartWeftQueue(s.segments.dispatchBase(), archiveHead)
	s.stateMu.Unlock()
	if err != nil {
		return err
	}
	for _, r := range released {
		s.log.Printf("weft restart host=%s: released %s, held by gone %s %s since %s",
			s.hostID, r.Repository, r.HolderKind, r.HolderID, r.AcquiredAt)
	}
	s.logChanges("", changes)
	s.stateMu.Lock()
	err = s.pruneRetention()
	s.stateMu.Unlock()
	if err != nil {
		return err
	}
	s.segments.refreshWorker()
	s.probeCodex(true)
	s.spawn(spawn)
	// Cleanup counts as served from here only once this pass has run over a
	// tk read: until then the first dispatch that reads tk sees a turn and
	// runs it (§6.8).
	s.cleanupServed.Store(false)
	c, err := s.readCatalog()
	if err != nil {
		s.log.Printf("weft restart host=%s: restart ended no parked run and evaluated no run for host cleanup, tk could not be read: %v", s.hostID, err)
		return nil
	}
	d := s.dispatchConfig(c)
	s.stateMu.Lock()
	err = s.store.WeftTx(func(t *ledger.WeftTx) error {
		if err := t.EndFinishedParked(nil, c.finished, c.trials.finished); err != nil {
			return err
		}
		if err := t.CleanFinished(nil, d); err != nil {
			return err
		}
		spawn, changes = t.Spawn, t.Changes
		return nil
	})
	s.stateMu.Unlock()
	if err != nil {
		return err
	}
	if d.Finished != nil {
		s.cleanupServed.Store(true)
	}
	s.logChanges("", changes)
	s.spawn(spawn)
	// §12 step 7: the catalog event of a project the restarting bind bound,
	// and of any other whose digest moved while the daemon was down, is
	// written before the listener accepts, so a reconnect replays it.
	s.stateMu.Lock()
	err = s.recordCatalog(c)
	s.stateMu.Unlock()
	return err
}

// archiveHead is the commit ref names in repo, or "" when there is none.
func archiveHead(repo, ref string) (string, error) {
	out, err := exec.Command("git", "-C", repo, "rev-parse", "--verify", "--quiet", ref+"^{commit}").Output()
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() == 1 && len(out) == 0 {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

type revisionRequest struct {
	ContractVersion string `json:"contract_version"`
	Revision        int64  `json:"revision"`
}

func (s *Service) admission(key string) ledger.WeftAdmission {
	return ledger.WeftAdmission{TokenID: s.tokenID, RequestKey: key}
}

// handleLaunch admits one ticket (§6.3).
func (s *Service) handleLaunch(w http.ResponseWriter, r *http.Request) {
	var on commitCatalog
	s.mutateV2Current(w, r, &on, func(body []byte, key string) (v2Commit, error) {
		var req struct {
			ContractVersion string             `json:"contract_version"`
			Ticket          string             `json:"ticket"`
			RepositoryID    *string            `json:"repository_id"`
			Checkout        *folderRef         `json:"checkout"`
			Environment     *launchEnvironment `json:"environment"`
		}
		if err := decodeV2(body, &req, "ticket", "repository_id", "checkout", "environment"); err != nil {
			return refusedBy(err), nil
		}
		trial := req.Checkout != nil || req.Environment != nil
		if trial && !s.served("trial_launch") {
			message, _ := s.notServedMessage(s.capabilities(), "trial_launch")
			return refused("capability_not_served", "%s", message), nil
		}
		switch {
		case trial && req.Checkout == nil:
			return refused("malformed", "environment is a checkout launch's: name the checkout it runs against"), nil
		case trial && req.RepositoryID != nil:
			return refused("malformed", "a launch names repository_id or checkout, not both: a checkout launch's repository is derived from the checkout"), nil
		case trial && (req.Environment == nil || req.Environment.TKStoreRoot == nil):
			return refused("malformed", "a checkout launch must name environment.tk_store_root, the store its ticket is read from"), nil
		case !trial && req.RepositoryID == nil:
			return refused("malformed", "repository_id is required: only a checkout launch names none"), nil
		}
		project, slug, _ := strings.Cut(req.Ticket, "/")
		if slug == "" || strings.Contains(slug, "/") {
			return refused("malformed", "ticket must be a qualified project/id"), nil
		}
		if trial {
			return s.trialCommit(req.Ticket, project, req.Checkout, req.Environment, key)
		}
		c, err := s.clientCatalog()
		if err != nil {
			return nil, err
		}
		if _, err := s.launchProject(c, req.Ticket, *req.RepositoryID); err != nil {
			return refusedBy(err), nil
		}
		on.read = c
		return func(tx *ledger.WeftTx) (v2Outcome, error) {
			p, err := s.launchProject(on.now, req.Ticket, *req.RepositoryID)
			if err != nil {
				return v2Outcome{}, err
			}
			a := s.admission(key)
			a.Kind, a.Ticket, a.Project, a.RepositoryID, a.Repository = ledger.WeftEntryLaunch, req.Ticket, p.Name, p.RepositoryID, p.Repository
			entry, err := tx.Admit(a)
			if err != nil {
				return v2Outcome{}, err
			}
			if err := tx.Dispatch(s.dispatchConfig(on.now)); err != nil {
				return v2Outcome{}, err
			}
			if entry, err = tx.Entry(entry.ID); err != nil {
				return v2Outcome{}, err
			}
			return v2Outcome{status: http.StatusAccepted, fields: map[string]any{"entry": entry.Resource()}}, nil
		}, nil
	})
}

// launchProject is the project a launch of the ticket runs in, or the refusal
// of one c does not hold eligible in the repository the client named.
func (s *Service) launchProject(c *catalog, id, repositoryID string) (*catalogProject, error) {
	project, _ := ticket.ParseNamespacedID(id)
	p := c.byName[project]
	if p == nil {
		return nil, refusal("project_not_found", "%s is not registered on host %s", project, s.hostID)
	}
	t, ok := c.snap.Get(id)
	if !ok {
		return nil, refusal("ticket_not_found", "%s was not found on host %s", id, s.hostID)
	}
	if reasons := append(tkEligibility(c.snap, p, t), claimIneligibility(t)...); len(reasons) > 0 {
		return nil, refusal("ticket_not_eligible", "%s", describeIneligible(id, reasons))
	}
	if p.RepositoryID != repositoryID {
		return nil, refusal("binding_changed", "project %s is bound to %s (%s), not %s; read the project again",
			project, p.Repository, p.RepositoryID, repositoryID)
	}
	return p, nil
}

// frontierForm is why a frontier request names neither or both of a project
// and an epic, or "" where it names exactly one (§6.4).
func frontierForm(project, epic string) string {
	switch {
	case project != "" && epic != "":
		return "a frontier names a project or an epic, exactly one: this one names both"
	case project == "" && epic == "":
		return "a frontier names a project or an epic, exactly one: this one names neither"
	}
	return ""
}

// noBook is the book_not_found message for an epic no open book has.
func (s *Service) noBook(c *catalog, epic string) string {
	t, ok := c.snap.Get(epic)
	if !ok {
		return fmt.Sprintf("no open book has the epic %s: it is not a ticket on host %s", epic, s.hostID)
	}
	return fmt.Sprintf("no open book has the epic %s: %s", epic, bookIssue(t))
}

// handleFrontier is the frontier preview of a project or of a book's epic
// (§6.4).
func (s *Service) handleFrontier(w http.ResponseWriter, project, epic string) {
	if message := frontierForm(project, epic); message != "" {
		s.v2Error(w, http.StatusBadRequest, "malformed", message)
		return
	}
	v, err := s.readCatalogView()
	if err != nil {
		s.catalogError(w, err)
		return
	}
	if epic != "" {
		b := v.books[epic]
		if b == nil {
			s.v2Error(w, http.StatusNotFound, "book_not_found", s.noBook(v.catalog, epic))
			return
		}
		s.read(w, v.asOf, map[string]any{"frontier": map[string]any{
			"epic": epic, "revision": b.revision, "tickets": b.tickets,
			"admissible": b.admissible, "capacity": v.capacity.Resource(),
		}})
		return
	}
	p := v.byName[project]
	if p == nil {
		s.v2Error(w, http.StatusNotFound, "project_not_found", project+" is not registered on host "+s.hostID)
		return
	}
	tickets, admissible := v.frontier(p)
	s.read(w, v.asOf, map[string]any{"frontier": map[string]any{
		"project": p.Name, "catalog_revision": p.Revision, "tickets": tickets,
		"admissible": admissible, "capacity": v.capacity.Resource(),
	}})
}

// handleFrontierSubmit admits a confirmed frontier: only the admissible list
// the project or the book shows now, at the revision the preview was computed
// at.
func (s *Service) handleFrontierSubmit(w http.ResponseWriter, r *http.Request) {
	var on commitCatalog
	s.mutateV2Current(w, r, &on, func(body []byte, key string) (v2Commit, error) {
		var req struct {
			ContractVersion string   `json:"contract_version"`
			Project         string   `json:"project"`
			CatalogRevision *int64   `json:"catalog_revision"`
			Epic            string   `json:"epic"`
			Revision        *int64   `json:"revision"`
			Tickets         []string `json:"tickets"`
		}
		if err := decodeV2(body, &req, "tickets"); err != nil {
			return refusedBy(err), nil
		}
		if message := frontierForm(req.Project, req.Epic); message != "" {
			return refused("malformed", "%s", message), nil
		}
		switch {
		case req.Project != "" && req.CatalogRevision == nil:
			return refused("malformed", "the body has no catalog_revision"), nil
		case req.Epic != "" && req.Revision == nil:
			return refused("malformed", "the body has no revision"), nil
		}
		v, err := s.readCatalogView()
		if err != nil {
			return nil, err
		}
		if req.Epic != "" {
			b := v.books[req.Epic]
			if b == nil {
				return refused("book_not_found", "%s", s.noBook(v.catalog, req.Epic)), nil
			}
			if *req.Revision != b.revision {
				return refused("revision_conflict", "the book of %s is at revision %d, not %d: preview its frontier again",
					req.Epic, b.revision, *req.Revision), nil
			}
			if !slices.Equal(req.Tickets, b.admissible) {
				return refused("revision_conflict", "the book of %s at revision %d admits [%s] and the confirmation named [%s]: preview its frontier again",
					req.Epic, b.revision, strings.Join(b.admissible, ", "), strings.Join(req.Tickets, ", ")), nil
			}
			on.read = v.catalog
			return s.admitFrontier(&on, req.Epic, b.admissible, key), nil
		}
		p := v.byName[req.Project]
		if p == nil {
			return refused("project_not_found", "%s is not registered on host %s", req.Project, s.hostID), nil
		}
		_, admissible := v.frontier(p)
		if *req.CatalogRevision != p.Revision {
			return refused("revision_conflict", "the frontier of %s is at catalog revision %d and the confirmation was for %d. Preview again and confirm what is shown",
				p.Name, p.Revision, *req.CatalogRevision), nil
		}
		if !slices.Equal(req.Tickets, admissible) {
			return refused("revision_conflict", "the frontier of %s at catalog revision %d admits [%s] and the confirmation named [%s]. Preview again and confirm what is shown",
				p.Name, p.Revision, strings.Join(admissible, ", "), strings.Join(req.Tickets, ", ")), nil
		}
		on.read = v.catalog
		return s.admitFrontier(&on, p.Name, admissible, key), nil
	})
}

// admitFrontier is the commit of a confirmed frontier of, a project or an
// epic: one frontier entry per admissible ticket under one selection, each
// bound to its own project's repository, then dispatch, so tickets that share
// a repository wait behind its holder. Where tk has moved since the frontier
// was confirmed, one of its tickets that is no longer on it refuses the whole
// selection.
func (s *Service) admitFrontier(on *commitCatalog, of string, admissible []string, key string) v2Commit {
	return func(tx *ledger.WeftTx) (v2Outcome, error) {
		c := on.now
		if c != on.read {
			if err := s.stillOnFrontier(c, of, admissible); err != nil {
				return v2Outcome{}, err
			}
		}
		items := make([]ledger.WeftAdmission, 0, len(admissible))
		for _, id := range admissible {
			ns, _ := ticket.ParseNamespacedID(id)
			p := c.byName[ns]
			a := s.admission(key)
			a.Ticket, a.Project, a.RepositoryID, a.Repository = id, p.Name, p.RepositoryID, p.Repository
			items = append(items, a)
		}
		selection, entries, err := tx.AdmitFrontier(of, items)
		if err != nil {
			return v2Outcome{}, err
		}
		if err := tx.Dispatch(s.dispatchConfig(c)); err != nil {
			return v2Outcome{}, err
		}
		listed := make([]map[string]any, 0, len(entries))
		for _, e := range entries {
			if e, err = tx.Entry(e.ID); err != nil {
				return v2Outcome{}, err
			}
			listed = append(listed, e.Resource())
		}
		return v2Outcome{status: http.StatusAccepted, fields: map[string]any{"selection_id": selection, "entries": listed}}, nil
	}
}

// stillOnFrontier refuses a selection of of's frontier, as the ledger refuses
// one its own guard finds moved, where c no longer holds one of its tickets on
// tk's frontier and eligible.
func (s *Service) stillOnFrontier(c *catalog, of string, selected []string) error {
	onFrontier := map[string]*ticket.Ticket{}
	for _, t := range c.snap.Frontier() {
		onFrontier[t.ID] = t
	}
	for _, id := range selected {
		ns, _ := ticket.ParseNamespacedID(id)
		p, t := c.byName[ns], onFrontier[id]
		detail := ""
		if p == nil || t == nil {
			detail = id + " is no longer on it"
		} else if reasons := tkEligibility(c.snap, p, t); len(reasons) > 0 {
			detail = describeIneligible(id, reasons)
		}
		if detail != "" {
			return refusal("revision_conflict", "the frontier of %s changed since the preview: %s. Preview again and confirm what is shown", of, detail)
		}
	}
	return nil
}

func queueResource(q *ledger.WeftQueue) map[string]any {
	entries := make([]map[string]any, 0, len(q.Entries))
	for _, e := range q.Entries {
		entries = append(entries, e.Resource())
	}
	return map[string]any{"revision": q.Revision, "capacity": q.Capacity.Resource(), "entries": entries}
}

func (s *Service) handleQueue(w http.ResponseWriter) {
	s.stateMu.RLock()
	q, err := s.store.WeftQueue(time.Now().Add(-settledEntryWindow))
	var asOf int64
	if err == nil {
		asOf, err = s.store.WeftAsOf()
	}
	s.stateMu.RUnlock()
	if err != nil {
		s.v2Internal(w, err)
		return
	}
	s.read(w, asOf, map[string]any{"queue": queueResource(q)})
}

func (s *Service) handleCancel(w http.ResponseWriter, r *http.Request, entryID string) {
	s.mutateV2(w, r, func(body []byte, _ string) (v2Commit, error) {
		var req revisionRequest
		if err := decodeV2(body, &req, "revision"); err != nil {
			return refusedBy(err), nil
		}
		if !validProtocolID(entryID) {
			return refused("entry_not_found", "%s is not a queue entry on host %s", entryID, s.hostID), nil
		}
		d := s.cleanupDispatch("cancel", true, func() (bool, error) { return s.trialEntry(entryID) })
		return func(tx *ledger.WeftTx) (v2Outcome, error) {
			entry, err := tx.CancelEntry(entryID, req.Revision)
			if err != nil {
				return v2Outcome{}, err
			}
			// An entry naming a run no longer waits on it: the run may now
			// qualify for host cleanup (§6.8). A cancelled cleanup held it.
			run := entry.RunID.String
			if entry.Kind == ledger.WeftEntryFresh {
				run = entry.Supersedes.String
			}
			if run != "" && entry.Kind != ledger.WeftEntryCleanup {
				if err := tx.CleanFinishedRun(run, d); err != nil {
					return v2Outcome{}, err
				}
			}
			return v2Outcome{status: http.StatusOK, fields: map[string]any{"entry": entry.Resource()}}, nil
		}, nil
	})
}

func (s *Service) handleClear(w http.ResponseWriter, r *http.Request) {
	s.mutateV2(w, r, func(body []byte, _ string) (v2Commit, error) {
		var req revisionRequest
		if err := decodeV2(body, &req, "revision"); err != nil {
			return refusedBy(err), nil
		}
		return func(tx *ledger.WeftTx) (v2Outcome, error) {
			if err := tx.ClearQueue(req.Revision); err != nil {
				return v2Outcome{}, err
			}
			q, err := tx.Queue(time.Now().Add(-settledEntryWindow))
			if err != nil {
				return v2Outcome{}, err
			}
			return v2Outcome{status: http.StatusOK, fields: map[string]any{"queue": queueResource(q)}}, nil
		}, nil
	})
}

// handleDismiss takes one settled entry out of the listing (§6.3); its run,
// that run's history and its result are untouched.
func (s *Service) handleDismiss(w http.ResponseWriter, r *http.Request, entryID string) {
	s.mutateV2(w, r, func(body []byte, _ string) (v2Commit, error) {
		var req revisionRequest
		if err := decodeV2(body, &req, "revision"); err != nil {
			return refusedBy(err), nil
		}
		if !validProtocolID(entryID) {
			return refused("entry_not_found", "entry %s is not on this host", entryID), nil
		}
		return func(tx *ledger.WeftTx) (v2Outcome, error) {
			entry, err := tx.DismissEntry(entryID, req.Revision)
			if err != nil {
				return v2Outcome{}, err
			}
			return v2Outcome{status: http.StatusOK, fields: map[string]any{"entry": entry.Resource()}}, nil
		}, nil
	})
}

// handleDismissSettled takes every settled entry the listing holds out of it
// (§6.3), against the queue revision the client was shown.
func (s *Service) handleDismissSettled(w http.ResponseWriter, r *http.Request) {
	s.mutateV2(w, r, func(body []byte, _ string) (v2Commit, error) {
		var req revisionRequest
		if err := decodeV2(body, &req, "revision"); err != nil {
			return refusedBy(err), nil
		}
		return func(tx *ledger.WeftTx) (v2Outcome, error) {
			settledSince := time.Now().Add(-settledEntryWindow)
			if err := tx.DismissSettled(req.Revision, settledSince); err != nil {
				return v2Outcome{}, err
			}
			q, err := tx.Queue(settledSince)
			if err != nil {
				return v2Outcome{}, err
			}
			return v2Outcome{status: http.StatusOK, fields: map[string]any{"queue": queueResource(q)}}, nil
		}, nil
	})
}

// handleCapacity sets the cap (§6.1); a raise dispatches in the same
// transaction.
func (s *Service) handleCapacity(w http.ResponseWriter, r *http.Request) {
	var on commitCatalog
	s.mutateV2Current(w, r, &on, func(body []byte, _ string) (v2Commit, error) {
		var req struct {
			ContractVersion string `json:"contract_version"`
			Cap             int    `json:"cap"`
			Revision        int64  `json:"revision"`
		}
		if err := decodeV2(body, &req, "cap", "revision"); err != nil {
			return refusedBy(err), nil
		}
		if req.Cap < 1 {
			return refused("malformed", "cap must be at least 1, not %d", req.Cap), nil
		}
		// Every live segment runs as its own agent user, so a cap above them
		// could never be met.
		if users := len(s.cfg.Weft.AgentUsers); req.Cap > users {
			return refused("malformed", "cap %d is more than the %d agent user(s) in weft.agent_users; each live segment runs as its own", req.Cap, users), nil
		}
		c, err := s.clientCatalog()
		if err != nil {
			return nil, err
		}
		on.read = c
		return func(tx *ledger.WeftTx) (v2Outcome, error) {
			if err := tx.SetCapacity(req.Cap, req.Revision); err != nil {
				return v2Outcome{}, err
			}
			if err := tx.Dispatch(s.dispatchConfig(on.now)); err != nil {
				return v2Outcome{}, err
			}
			q, err := tx.Queue(time.Now().Add(-settledEntryWindow))
			if err != nil {
				return v2Outcome{}, err
			}
			return v2Outcome{status: http.StatusOK, fields: map[string]any{"queue": queueResource(q)}}, nil
		}, nil
	})
}

func (s *Service) handleRunCommand(w http.ResponseWriter, r *http.Request, runID, command string) {
	var on commitCatalog
	s.mutateV2Current(w, r, &on, func(body []byte, key string) (v2Commit, error) {
		switch command {
		case "answer":
			return s.answerCommit(&on, body, key, runID)
		case "dismiss", "fresh":
			return s.retainedCommit(&on, body, key, runID, command)
		}
		var req revisionRequest
		if err := decodeV2(body, &req, "revision"); err != nil {
			return refusedBy(err), nil
		}
		if !validProtocolID(runID) {
			return refused("run_not_found", "%s is not a run on host %s", runID, s.hostID), nil
		}
		if command == "stop" {
			d := s.cleanupDispatch("stop", true, func() (bool, error) { return s.trialRun(runID) })
			return func(tx *ledger.WeftTx) (v2Outcome, error) {
				live, err := tx.StopRun(runID, req.Revision)
				if err != nil {
					return v2Outcome{}, err
				}
				// A parked run stopped here invalidated the entries waiting
				// on it and has no process: it may now qualify (§6.8).
				if !live {
					if err := tx.CleanFinishedRun(runID, d); err != nil {
						return v2Outcome{}, err
					}
				}
				run, err := tx.GetWeftRun(runID)
				if err != nil {
					return v2Outcome{}, err
				}
				resource, err := v2Run(run, tx)
				if err != nil {
					return v2Outcome{}, err
				}
				outcome := v2Outcome{status: http.StatusOK, fields: map[string]any{"run": resource}}
				if live {
					outcome.after = func() { go s.segments.Stop(runID) }
				}
				return outcome, nil
			}, nil
		}
		c, err := s.runCatalog(runID)
		if err != nil {
			return nil, err
		}
		on.read = c
		return func(tx *ledger.WeftTx) (v2Outcome, error) {
			var entry *ledger.WeftEntry
			var err error
			if command == "reconcile" {
				entry, err = tx.AdmitReconcile(runID, req.Revision, s.admission(key))
			} else {
				entry, err = tx.AdmitResume(runID, req.Revision, directoryExists, s.admission(key))
			}
			if err != nil {
				return v2Outcome{}, err
			}
			if err := tx.Dispatch(s.dispatchConfig(on.now)); err != nil {
				return v2Outcome{}, err
			}
			if entry, err = tx.Entry(entry.ID); err != nil {
				return v2Outcome{}, err
			}
			return v2Outcome{status: http.StatusAccepted, fields: map[string]any{"entry": entry.Resource()}}, nil
		}, nil
	})
}

// answerCommit records an answer once against its pending question and
// queues it (§6.5). The request carries a legacy answer or structured
// answers, never both; either is held to its question's form, and
// structured answers to its options, before anything is recorded.
func (s *Service) answerCommit(on *commitCatalog, body []byte, key, runID string) (v2Commit, error) {
	var req struct {
		ContractVersion string         `json:"contract_version"`
		QuestionID      string         `json:"question_id"`
		Answer          *string        `json:"answer"`
		Answers         []choiceAnswer `json:"answers"`
	}
	if err := decodeV2(body, &req, "question_id"); err != nil {
		return refusedBy(err), nil
	}
	if !validProtocolID(req.QuestionID) {
		return refused("malformed", "question_id is not well formed"), nil
	}
	switch {
	case req.Answer != nil && req.Answers == nil:
		if strings.TrimSpace(*req.Answer) == "" || len(*req.Answer) > maxAnswerBytes || !utf8.ValidString(*req.Answer) {
			return refused("malformed", "answer must be non-empty UTF-8 of at most %d bytes", maxAnswerBytes), nil
		}
	case req.Answer == nil && req.Answers != nil:
		if len(body) > maxAnswerBytes {
			return refused("malformed", "an answers request must be at most %d bytes", maxAnswerBytes), nil
		}
	default:
		return refused("malformed", "the body must carry exactly one of answer and answers"), nil
	}
	if !validProtocolID(runID) {
		return refused("run_not_found", "%s is not a run on host %s", runID, s.hostID), nil
	}
	c, err := s.runCatalog(runID)
	if err != nil {
		return nil, err
	}
	on.read = c
	return func(tx *ledger.WeftTx) (v2Outcome, error) {
		// A question that is missing or another run's is RecordAnswer's to
		// refuse; its form is checked only against this run's question.
		var answers json.RawMessage
		asked, err := tx.WeftQuestion(req.QuestionID)
		switch {
		case err == nil && asked.RunID == runID:
			if answers, err = answerFor(asked, req.Answers); err != nil {
				return v2Outcome{}, err
			}
		case err != nil && !errors.Is(err, sql.ErrNoRows):
			return v2Outcome{}, err
		}
		question, entry, err := tx.RecordAnswer(runID, req.QuestionID, text(req.Answer), answers, s.admission(key))
		if err != nil {
			return v2Outcome{}, err
		}
		if err := tx.Dispatch(s.dispatchConfig(on.now)); err != nil {
			return v2Outcome{}, err
		}
		if entry, err = tx.Entry(entry.ID); err != nil {
			return v2Outcome{}, err
		}
		if question, err = tx.WeftQuestion(question.ID); err != nil {
			return v2Outcome{}, err
		}
		return v2Outcome{status: http.StatusAccepted, fields: map[string]any{
			"question": v2Question(question), "entry": entry.Resource(),
		}}, nil
	}, nil
}

// retainedCommit queues cleanup (§6.8) or fresh work (§6.7) over a retained
// run, against the worktree — and for fresh, the head — the confirmation
// showed.
func (s *Service) retainedCommit(on *commitCatalog, body []byte, key, runID, command string) (v2Commit, error) {
	type dismissRequest struct {
		ContractVersion    string `json:"contract_version"`
		Revision           int64  `json:"revision"`
		AuthorizedWorktree string `json:"authorized_worktree"`
	}
	var req struct {
		dismissRequest
		AuthorizedHead string `json:"authorized_head"`
	}
	var err error
	if command == "fresh" {
		err = decodeV2(body, &req, "revision", "authorized_worktree", "authorized_head")
	} else {
		err = decodeV2(body, &req.dismissRequest, "revision", "authorized_worktree")
	}
	if err != nil {
		return refusedBy(err), nil
	}
	// The head is what an archive of a run with none is written at (§6.7).
	if command == "fresh" && !commitPattern.MatchString(req.AuthorizedHead) {
		return refused("malformed", "authorized_head must be a commit: 40 lowercase hex digits"), nil
	}
	if !validProtocolID(runID) {
		return refused("run_not_found", "%s is not a run on host %s", runID, s.hostID), nil
	}
	c, err := s.runCatalog(runID)
	if err != nil {
		return nil, err
	}
	on.read = c
	return func(tx *ledger.WeftTx) (v2Outcome, error) {
		var entry *ledger.WeftEntry
		var err error
		if command == "fresh" {
			entry, err = tx.AdmitFresh(runID, req.Revision, req.AuthorizedWorktree, req.AuthorizedHead, s.admission(key))
		} else {
			entry, err = tx.AdmitCleanup(runID, req.Revision, req.AuthorizedWorktree, directoryExists, s.admission(key))
		}
		if err != nil {
			return v2Outcome{}, err
		}
		if err := tx.Dispatch(s.dispatchConfig(on.now)); err != nil {
			return v2Outcome{}, err
		}
		if entry, err = tx.Entry(entry.ID); err != nil {
			return v2Outcome{}, err
		}
		return v2Outcome{status: http.StatusAccepted, fields: map[string]any{"entry": entry.Resource()}}, nil
	}, nil
}

func directoryExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}
