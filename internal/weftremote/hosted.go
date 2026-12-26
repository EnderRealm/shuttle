package weftremote

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/ledger"
	"shuttle/internal/provider/tkconfig"
	"shuttle/internal/tkclient"
)

const (
	// lockedReadTimeout bounds what is asked of the tk server while stateMu is
	// held, which every other request of the host waits behind: a read, or a
	// ticket write with the reads before and after it. No ledger transaction is
	// open during one, so the store and other processes' writes to the same file
	// do not wait.
	lockedReadTimeout = 10 * time.Second
	// cleanupReadTimeout bounds a read of the tk server a stop, a cancel or a
	// reap waits behind and goes on without (cleanupDispatch).
	cleanupReadTimeout = 3 * time.Second
	// tkEventRetry is how long an ended event stream waits to be opened again.
	tkEventRetry = time.Second
)

// tkClient is the client of the tk server cfg names, the same one for as long
// as cfg names the same server, so the graph it holds is reused.
func (s *Service) tkClient(cfg tkconfig.Config) *tkclient.Client {
	s.hostedTKMu.Lock()
	defer s.hostedTKMu.Unlock()
	if s.hostedTK == nil || !s.hostedTK.Serves(cfg) {
		s.hostedTK = tkclient.New(cfg)
	}
	return s.hostedTK
}

// hostedSnapshot is one complete read of the tk server cfg names. The snapshot
// is shared with every other read at its revision: nothing changes its tickets.
func (s *Service) hostedSnapshot(ctx context.Context, cfg tkconfig.Config) (*ticket.Snapshot, error) {
	snap, err := s.tkClient(cfg).Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	if problems := tkclient.SnapshotProblems(snap); len(problems) > 0 {
		return nil, &incompleteReadError{diagnostics: problems}
	}
	return snap, nil
}

// hostedCatalog is one complete read of the tk server cfg names, as a catalog.
func (s *Service) hostedCatalog(ctx context.Context, cfg tkconfig.Config) (*catalog, error) {
	snap, err := s.hostedSnapshot(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return s.catalogOf(cfg, nil, snap)
}

// currentCatalog is c as tk reads now, for a commit that admits or dispatches
// on it. The caller holds stateMu and has not opened the commit's transaction,
// which would hold the ledger's write lock for as long as the tk server takes
// to answer, past the busy_timeout of any other process writing it. A local
// read is made just before the lock is taken; one of the tk server is a round
// trip older, and another client may have written since, so the server is asked
// again and a graph that moved is read whole. A server that cannot answer, or
// answers incomplete, fails the commit. A bindingCatalog holds nothing of tk's
// to be current.
func (s *Service) currentCatalog(c *catalog) (*catalog, error) {
	if c.store != nil || c.snap == nil {
		return c, nil
	}
	cfg, err := tkconfig.Load(s.cfg.Paths.TKConfig)
	if err != nil {
		return nil, err
	}
	if !cfg.Hosted() {
		return s.readCatalog()
	}
	ctx, cancel := context.WithTimeout(context.Background(), lockedReadTimeout)
	defer cancel()
	snap, err := s.hostedSnapshot(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if snap == c.snap {
		return c, nil
	}
	return s.catalogOf(cfg, nil, snap)
}

// bindingCatalog is the registered projects and the checkouts they are bound
// to, for a client request that judges no ticket of the host catalog: the
// folder picker, a trial launch, and what is done to a trial run after it
// (§11.7). It logs what it leaves out, as clientCatalog does.
func (s *Service) bindingCatalog() (*catalog, error) {
	c, err := s.readBindings()
	if err != nil {
		return nil, err
	}
	s.logLeftOut(c)
	return c, nil
}

// readBindings is bindingCatalog's read. Bindings are this host's own config,
// so in hosted mode the tk server is not asked, and the catalog holds no
// tickets.
func (s *Service) readBindings() (*catalog, error) {
	cfg, err := tkconfig.Load(s.cfg.Paths.TKConfig)
	if err != nil {
		return nil, err
	}
	if !cfg.Hosted() {
		return s.readCatalog()
	}
	return s.catalogOf(cfg, nil, nil)
}

// trialRun is whether a trial launch minted the run, so its ticket is in its
// own store and not in the host catalog (§11.7).
func (s *Service) trialRun(runID string) (bool, error) {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	trial, err := s.store.WeftRunTrial(runID)
	return trial.Checkout != "", err
}

// trialEntry is trialRun for a queue entry; an entry the host does not hold is
// none.
func (s *Service) trialEntry(entryID string) (bool, error) {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	entry, err := s.store.WeftEntry(entryID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return entry.Trial.Checkout != "", nil
}

// runCatalog is the tk read a client's command on the run is judged against:
// clientCatalog, or for a trial run bindingCatalog.
func (s *Service) runCatalog(runID string) (*catalog, error) {
	trial, err := s.trialRun(runID)
	if err != nil {
		return nil, err
	}
	if trial {
		return s.bindingCatalog()
	}
	return s.clientCatalog()
}

// segmentSettled is dispatch once a segment of the run settled. In hosted mode
// a trial run's dispatches the trial entries alone and asks the tk server
// nothing. Entries of the host catalog may wait on the slot it freed, so where
// one waits the watch is woken to dispatch it.
func (s *Service) segmentSettled(runID string) {
	cfg, err := tkconfig.Load(s.cfg.Paths.TKConfig)
	if err != nil || !cfg.Hosted() {
		s.dispatch()
		return
	}
	trial, err := s.trialRun(runID)
	if err != nil || !trial {
		s.dispatch()
		return
	}
	c, err := s.readBindings()
	if err != nil {
		s.log.Printf("weft dispatch host=%s: nothing dispatched after trial run %s: %v", s.hostID, runID, err)
		return
	}
	var spawn []string
	var changes []ledger.WeftChange
	hostWaits := false
	s.stateMu.Lock()
	err = s.store.WeftTx(func(t *ledger.WeftTx) error {
		if err := t.Dispatch(s.dispatchConfig(c)); err != nil {
			return err
		}
		entries, err := t.PendingEntries()
		if err != nil {
			return err
		}
		for _, e := range entries {
			hostWaits = hostWaits || e.State == ledger.WeftEntryWaiting
		}
		spawn, changes = t.Spawn, t.Changes
		return nil
	})
	s.stateMu.Unlock()
	if err != nil {
		s.log.Printf("weft dispatch host=%s: %v", s.hostID, err)
		return
	}
	s.logChanges("", changes)
	s.spawn(spawn)
	if hostWaits {
		s.wakeWatch()
	}
}

// wakeWatch starts a pass of watchCatalog before its next tick.
func (s *Service) wakeWatch() {
	select {
	case s.tkMoved <- struct{}{}:
	default:
	}
}

// followTK subscribes to the events of the tk server while tk's config names
// one, so a hosted change is a catalog event when the server announces it
// rather than at the next poll. The stream only wakes the watch, which reads
// the graph whole; while it is down the watch's interval still does, as it
// does after the config names another server, until the open stream ends.
func (s *Service) followTK(ctx context.Context) {
	reported := ""
	for {
		message, wait := "", s.catalogPoll
		cfg, err := tkconfig.Load(s.cfg.Paths.TKConfig)
		if err == nil && cfg.Hosted() {
			message = s.tkClient(cfg).Events(ctx, s.wakeWatch).Error()
			wait = tkEventRetry
		}
		if ctx.Err() != nil {
			return
		}
		if message != "" && message != reported {
			s.log.Printf("weft catalog host=%s: %s; trying again every %s", s.hostID, message, tkEventRetry)
		}
		reported = message
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}
