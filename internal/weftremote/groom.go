package weftremote

import (
	"context"
	"encoding/json"
	"time"
)

// maxGroomAttempts bounds the groomer runs the filer launches for one report;
// `shuttle groom` runs one past it.
const maxGroomAttempts = 3

// Groomer grooms a filed report's ticket through one groomer run, and is the
// run's id, "" where none was claimed, and why the groom failed. A failed
// groom leaves the ticket as filed, in reportStateGrooming.
type Groomer func(ctx context.Context, reportID string) (string, error)

// SetGroomer is the groom launched for each filed report. It is set before
// Serve; unset, no report is groomed.
func (s *Service) SetGroomer(g Groomer) {
	s.groomer = g
}

// groomReports grooms the filed reports, one at a time, until ctx ends: once
// at start, so a restart resumes what the last process left, again after each
// report is filed, and every reportRetry while a failed groom has attempts
// left. It runs apart from the filer, which never waits on a groom.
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

// groomFiledReports launches one groom for each filed report no groom has
// written that has attempts left, a Fail's failed ticket aside, and is whether
// none is left to retry. The groom logs its own launch and outcome; a report
// whose last attempt failed is logged here once, by id and run, and left in
// reportStateGrooming. A groom that stops before claiming a run (the gate
// skipped it, the ledger could not be read) is logged here by report id when
// its reason changes, never with the words or the picture.
func (s *Service) groomFiledReports(ctx context.Context) bool {
	reports, err := s.store.UngroomedSnagReports(maxGroomAttempts)
	if err != nil {
		s.log.Printf("snag groom host=%s: filed reports could not be read, retrying every %s: %v", s.hostID, s.reportRetry, err)
		return false
	}
	done := true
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
		runID, err := s.groomer(ctx, stored.ID)
		if err == nil {
			delete(s.groomReasons, stored.ID)
			continue
		}
		if runID == "" {
			if reason := err.Error(); s.groomReasons[stored.ID] != reason {
				s.groomReasons[stored.ID] = reason
				s.log.Printf("snag groom host=%s: report %s is not groomed yet, retrying every %s: %s", s.hostID, stored.ID, s.reportRetry, reason)
			}
			done = false
			continue
		}
		delete(s.groomReasons, stored.ID)
		if after, readErr := s.store.SnagReport(stored.ID); readErr == nil && after.GroomAttempts >= maxGroomAttempts {
			s.log.Printf("snag groom host=%s: report %s run %s: retries exhausted after %d attempts, the ticket stays in %s; shuttle groom %s runs it again",
				s.hostID, stored.ID, runID, after.GroomAttempts, reportStateGrooming, stored.ID)
			continue
		}
		done = false
	}
	return done
}
