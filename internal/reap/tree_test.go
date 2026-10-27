package reap

import (
	"errors"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"
)

// fakeTree stands in for the kernel's process table under ContainTree: env is
// each live pid's environment, and a pid in immortal outlives SIGKILL.
type fakeTree struct {
	env      map[int][]string
	immortal map[int]bool
	unread   map[int]bool
	signals  map[int][]syscall.Signal
}

func (f *fakeTree) install(t *testing.T) {
	t.Helper()
	start := time.Unix(1_700_000_000, 0)
	f.signals = map[int][]syscall.Signal{}
	priorList, priorEnv, priorState, priorSignal, priorGrace := listUser, readEnviron, readState, sendSignal, killGrace
	listUser = func() ([]member, error) {
		var procs []member
		for pid := range f.env {
			procs = append(procs, member{PID: pid, Start: start, Comm: "git"})
		}
		return procs, nil
	}
	readEnviron = func(pid int) ([]string, error) {
		if f.unread[pid] {
			return nil, errors.New("kern.procargs2: invalid argument")
		}
		return f.env[pid], nil
	}
	readState = func(pid int) (member, bool, error) {
		if _, ok := f.env[pid]; !ok {
			return member{}, false, errProcessGone
		}
		return member{PID: pid, Start: start}, false, nil
	}
	sendSignal = func(pid int, sig syscall.Signal) error {
		f.signals[pid] = append(f.signals[pid], sig)
		if sig == syscall.SIGKILL && !f.immortal[pid] {
			delete(f.env, pid)
		}
		return nil
	}
	killGrace = 100 * time.Millisecond
	t.Cleanup(func() {
		listUser, readEnviron, readState, sendSignal, killGrace = priorList, priorEnv, priorState, priorSignal, priorGrace
	})
}

func TestContainTreeKillsOnlyTheSegmentsProcesses(t *testing.T) {
	f := &fakeTree{env: map[int][]string{
		1: {"PATH=/usr/bin", SegmentEnv("/runs/a")},
		2: {"PATH=/usr/bin", SegmentEnv("/runs/b")},
		3: {"PATH=/usr/bin"},
	}}
	f.install(t)
	c, err := ContainTree("/runs/a")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(c.Stopped, []int{1}) || !reflect.DeepEqual(c.Killed, []int{1}) ||
		!reflect.DeepEqual(f.signals, map[int][]syscall.Signal{1: {syscall.SIGSTOP, syscall.SIGKILL}}) {
		t.Fatalf("containment %s, signals %v: want only pid 1 stopped and killed", c, f.signals)
	}
}

func TestContainTreeFailsWhileACarrierLives(t *testing.T) {
	f := &fakeTree{env: map[int][]string{1: {SegmentEnv("/runs/a")}}, immortal: map[int]bool{1: true}}
	f.install(t)
	c, err := ContainTree("/runs/a")
	if err == nil || !strings.Contains(err.Error(), "still live") || !strings.Contains(err.Error(), "1(git)") {
		t.Fatalf("err = %v, want the live carrier named", err)
	}
	if !reflect.DeepEqual(c.Killed, []int{1}) {
		t.Fatalf("killed %v, want pid 1 signalled once", c.Killed)
	}
}

func TestContainTreeFailsOnAnUnreadableLiveProcess(t *testing.T) {
	f := &fakeTree{env: map[int][]string{1: {SegmentEnv("/runs/a")}, 2: nil}, unread: map[int]bool{2: true}}
	f.install(t)
	if _, err := ContainTree("/runs/a"); err == nil || !strings.Contains(err.Error(), "procargs2") {
		t.Fatalf("err = %v, want the failed read", err)
	}
}
