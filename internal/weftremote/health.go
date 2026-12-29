package weftremote

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"shuttle/internal/ledger"
	"shuttle/internal/provider/tkconfig"
	"shuttle/internal/tkclient"
)

// TKWritesInterval is how often the host checks, after the check at its start,
// that the tk server accepts its writes.
const TKWritesInterval = 5 * time.Minute

// tkWritesStale is how old a check can be and still be reported: past it the
// daemon has missed checks and the answer may no longer hold.
const tkWritesStale = 3 * TKWritesInterval

// maxFaultBytes is the most a recorded route or reason holds. A route is as
// long as the client's path, and a reason can quote a tk server's whole answer
// or name every file a partial read left out.
const maxFaultBytes = 512

// faultText is s as the ledger records it for `shuttle status`: one line, of at
// most maxFaultBytes.
func faultText(s string) string {
	return cutUTF8(oneLine(s), maxFaultBytes)
}

// TKWrites is one check of whether the tk server accepts the host's writes.
// Server is empty where tk's config could not be read to name one. Accepted is
// nil where the check could not tell, and Reason is why it is not true.
type TKWrites struct {
	Server    string    `json:"server"`
	Accepted  *bool     `json:"accepted"`
	Reason    string    `json:"reason"`
	CheckedAt time.Time `json:"checked_at"`
}

// ReadTKWrites is the daemon's last check of the server's writes, or why there
// is no answer to report.
func ReadTKWrites(store *ledger.Store, server string) (*TKWrites, error) {
	stored, err := store.WeftTKWrites()
	if err != nil {
		return nil, err
	}
	if stored == "" {
		return nil, errors.New("the daemon has not checked the tk server's writes since it started")
	}
	var check TKWrites
	if err := json.Unmarshal([]byte(stored), &check); err != nil {
		return nil, fmt.Errorf("the stored check of the tk server's writes: %w", err)
	}
	switch {
	case check.Server != "" && check.Server != server:
		return nil, fmt.Errorf("the daemon has not checked %s: its last check was of %q", server, check.Server)
	case time.Since(check.CheckedAt) > tkWritesStale:
		return nil, fmt.Errorf("the daemon has not checked the tk server's writes since %s", check.CheckedAt.Format(time.RFC3339))
	case check.Accepted == nil:
		return nil, errors.New(check.Reason)
	}
	return &check, nil
}

// watchTKWrites checks at once, and then on an interval, that the tk server
// accepts the host's writes, and logs each change of answer.
func (s *Service) watchTKWrites(ctx context.Context) {
	ticker := time.NewTicker(s.tkWritesPoll)
	defer ticker.Stop()
	reported := ""
	for {
		message := s.checkTKWrites(ctx)
		if ctx.Err() != nil {
			return
		}
		if message != "" && message != reported {
			s.log.Printf("weft tk writes host=%s: %s", s.hostID, message)
		}
		reported = message
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// checkTKWrites stores one check and is why the server was not found to accept
// writes, or "". A host on a local store has no server to check.
func (s *Service) checkTKWrites(ctx context.Context) string {
	check := TKWrites{CheckedAt: time.Now().UTC()}
	cfg, err := tkconfig.Load(s.cfg.Paths.TKConfig)
	if err == nil {
		if !cfg.Hosted() {
			return ""
		}
		check.Server = cfg.Server
		bounded, cancel := context.WithTimeout(ctx, lockedReadTimeout)
		defer cancel()
		err = s.tkClient(cfg).CheckWrites(bounded, writeSource())
	}
	if ctx.Err() != nil {
		return ""
	}
	if accepted := err == nil; accepted || tkclient.WriteRefused(err) {
		check.Accepted = &accepted
	}
	if err != nil {
		check.Reason = faultText(err.Error())
	}
	stored, err := json.Marshal(check)
	if err != nil {
		return err.Error()
	}
	s.recordTKWrites(string(stored))
	return check.Reason
}

func (s *Service) recordTKWrites(check string) {
	if err := s.store.SetWeftTKWrites(check); err != nil {
		s.log.Printf("weft tk writes host=%s: record: %v", s.hostID, err)
	}
}

// recordInternal records the request w answers as one the service could not. A
// ledger that cannot be written changes nothing of the answer.
func (s *Service) recordInternal(w http.ResponseWriter, reason string) {
	route, _ := s.routes.Load(w)
	name, _ := route.(string)
	if err := s.store.RecordWeftInternalError(faultText(name), faultText(reason)); err != nil {
		s.log.Printf("weft service host=%s: record internal error: %v", s.hostID, err)
	}
}
