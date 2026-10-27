package reap

import (
	"errors"
	"fmt"
	"slices"
	"syscall"
	"time"
)

// segmentEnvVar is the variable SegmentEnv sets.
const segmentEnvVar = "SHUTTLE_SEGMENT"

// SegmentEnv is the environment entry the host sets on a hosted segment's
// worker, naming the segment by its run directory. Every process the worker
// starts inherits it — weft's CommandWorker passes its whole environment on to
// the git and tk it runs unsandboxed — so it still names the segment's process
// tree once the worker is gone and its children, which lead process groups of
// their own, have been reparented away from it.
func SegmentEnv(runDir string) string { return segmentEnvVar + "=" + runDir }

// readEnviron is the kernel's answer for a process's environment. A var so a
// test can drive a lookup that fails, which no process a test starts produces
// on demand.
var readEnviron = processEnviron

// ContainTree establishes that no process of this user carries the segment's
// SegmentEnv, killing every one that does: what is left of the segment's
// process tree once its worker's process group is gone — a git push the
// worker started for a landing step, still moving the remote it pushes to.
//
// Each carrier is stopped, re-verified by its kernel start time as the
// process the scan listed, and killed; a pid handed on between the scan and
// the signal is continued and recorded as released. The sweep rescans until
// one scan finds no carrier and read every listed process's environment, so a
// child forked before its parent was stopped is found by the next scan. A
// lookup that errors on a process still live establishes nothing and fails
// the sweep, as does a carrier still live after the grace period: the caller
// keeps the segment unsettled while it lives.
func ContainTree(runDir string) (Containment, error) {
	entry := SegmentEnv(runDir)
	var c Containment
	killed := map[int]time.Time{}
	deadline := time.Now().Add(killGrace)
	for {
		carriers, stable, err := scanCarriers(entry)
		if err != nil {
			return c, err
		}
		if len(carriers) == 0 && stable {
			return c, nil
		}
		if time.Now().After(deadline) {
			if len(carriers) == 0 {
				return c, fmt.Errorf("process tree of %s did not hold still for a scan within %s", runDir, killGrace)
			}
			left := make([]int, len(carriers))
			for i, m := range carriers {
				left[i] = m.PID
				if c.Names == nil {
					c.Names = map[int]string{}
				}
				c.Names[m.PID] = m.Comm
			}
			return c, fmt.Errorf("%d process(es) of %s still live after %s: %s", len(carriers), runDir, killGrace, c.pids(left))
		}
		for _, m := range carriers {
			if start, ok := killed[m.PID]; ok && start.Equal(m.Start) {
				continue
			}
			ok, err := killCarrier(m, &c)
			if err != nil {
				return c, err
			}
			if ok {
				killed[m.PID] = m.Start
			}
		}
		time.Sleep(killPoll)
	}
}

// killCarrier stops m, and kills it once the kernel says the pid is still the
// process the scan listed. It reports whether it sent the kill.
func killCarrier(m member, c *Containment) (bool, error) {
	if err := sendSignal(m.PID, syscall.SIGSTOP); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return false, nil
		}
		return false, fmt.Errorf("stop %d: %w", m.PID, err)
	}
	now, _, err := readState(m.PID)
	if errors.Is(err, errProcessGone) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if c.Names == nil {
		c.Names = map[int]string{}
	}
	c.Names[m.PID] = m.Comm
	if !now.Start.Equal(m.Start) {
		return false, release(m.PID, c)
	}
	c.Stopped = append(c.Stopped, m.PID)
	if err := sendSignal(m.PID, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		return false, fmt.Errorf("kill %d: %w", m.PID, err)
	}
	c.Killed = append(c.Killed, m.PID)
	return true, nil
}

// scanCarriers is every process of this user whose environment holds entry,
// and whether the scan read every listed process's environment. A read that
// errors on a pid no longer the listed process — one exiting or reused under
// the read — makes the scan unstable rather than evidence of absence; on the
// listed process still live it is the sweep's error.
func scanCarriers(entry string) ([]member, bool, error) {
	procs, err := listUser()
	if err != nil {
		return nil, false, err
	}
	var carriers []member
	stable := true
	for _, p := range procs {
		env, err := readEnviron(p.PID)
		if err != nil {
			if sameProcess(p) {
				return nil, false, err
			}
			stable = false
			continue
		}
		if slices.Contains(env, entry) {
			carriers = append(carriers, p)
		}
	}
	return carriers, stable, nil
}
