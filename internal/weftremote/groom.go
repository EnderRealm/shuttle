package weftremote

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"shuttle/internal/runner"
)

// maxGroomAttempts bounds the groomer runs the filer launches for one report,
// and for each of its rounds.
const maxGroomAttempts = runner.MaxGroomAttempts

// Groomer grooms a filed report's ticket through one groomer run, and is the
// run's id, "" where none was claimed, and why the groom failed:
// runner.ErrNoGroomDue where the report waits on none. A failed groom leaves
// the ticket as it was, in reportStateGrooming.
type Groomer func(ctx context.Context, reportID string) (string, error)

// SetGroomer is the groom launched for each filed report. It is set before
// Serve; unset, no report is groomed.
func (s *Service) SetGroomer(g Groomer) {
	s.groomer = g
}

// groomReports grooms the filed reports, one at a time, until ctx ends: once
// at start, so a restart resumes what the last process left, again after each
// report is filed or sent back with a note, and every reportRetry while a
// failed groom has attempts left. It runs apart from the filer, which never
// waits on a groom.
func (s *Service) groomReports(ctx context.Context) {
	for {
		var retry <-chan time.Time
		if !s.groomFiledReports(ctx) {
			retry = time.After(s.reportRetry)
		}
		select {
		case <-ctx.Done():
			return
		case <-s.groomWake:
		case <-retry:
		}
	}
}

// wakeGroomer has groomReports look again.
func (s *Service) wakeGroomer() {
	select {
	case s.groomWake <- struct{}{}:
	default:
	}
}

// groomFiledReports launches one groom for each filed report no groom has
// written that has attempts left, a Fail's failed ticket aside, then one for
// each other report that may wait on the answer to a note, and is whether none
// is left to retry.
func (s *Service) groomFiledReports(ctx context.Context) bool {
	reports, err := s.store.UngroomedSnagReports(maxGroomAttempts)
	if err != nil {
		s.log.Printf("snag groom host=%s: filed reports could not be read, retrying every %s: %v", s.hostID, s.reportRetry, err)
		return false
	}
	done, groomed := true, map[string]bool{}
	for _, stored := range reports {
		if ctx.Err() != nil {
			return true
		}
		// A Fail's recorded ticket is the one it failed, which is not the
		// report's to groom.
		var report snagReport
		if json.Unmarshal(stored.Body, &report) == nil && report.failed(stored.Ticket) {
			continue
		}
		groomed[stored.ID] = true
		done = s.groomReport(ctx, stored.ID) && done
	}
	awaiting, err := s.store.ReportsAwaitingRework(maxGroomAttempts)
	if err != nil {
		s.log.Printf("snag groom host=%s: rework rounds could not be read, retrying every %s: %v", s.hostID, s.reportRetry, err)
		return false
	}
	for _, reportID := range awaiting {
		if ctx.Err() != nil {
			return true
		}
		if !groomed[reportID] {
			done = s.groomReport(ctx, reportID) && done
		}
	}
	return done
}

// groomReport launches one groom of the report, and is whether it is not to be
// retried: it was groomed, waits on no groom, or has had its attempts. The
// groom logs its own launch and outcome; a report whose last attempt failed is
// logged here once, by id and run, and left in reportStateGrooming. A last
// attempt whose groom the ticket holds, or may, is left to the next pass, which
// records it without a run. A groom that stops before claiming a run (the gate
// skipped it, the ledger could not be read) is logged here by report id when
// its reason changes, never with the words, a note or the picture.
func (s *Service) groomReport(ctx context.Context, reportID string) bool {
	runID, err := s.groomer(ctx, reportID)
	if runID == "" && err != nil && !errors.Is(err, runner.ErrNoGroomDue) {
		if reason := err.Error(); s.groomReasons[reportID] != reason {
			s.groomReasons[reportID] = reason
			s.log.Printf("snag groom host=%s: report %s is not groomed yet, retrying every %s: %s", s.hostID, reportID, s.reportRetry, reason)
		}
		return false
	}
	delete(s.groomReasons, reportID)
	if err == nil || runID == "" {
		return true
	}
	var failed *runner.GroomFailure
	if !errors.As(err, &failed) || failed.Attempts < maxGroomAttempts || failed.Written {
		return false
	}
	s.log.Printf("snag groom host=%s: report %s run %s: retries exhausted after %d attempts, the ticket stays in %s; shuttle groom %s runs it again",
		s.hostID, reportID, runID, failed.Attempts, reportStateGrooming, reportID)
	return !failed.Unanswered
}
