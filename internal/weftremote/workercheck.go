package weftremote

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"shuttle/internal/ledger"
)

// workerCommandsFixture is weft's fixture of what the host writes to a worker:
// it matches the event fixtures' names and holds none.
const workerCommandsFixture = "worker-commands.ndjson"

// extensionFixtures is the directory, beside weft's other fixtures, of what a
// worker sends a host that asked for its extensions (§11.8).
const extensionFixtures = "extensions"

// WorkerCheck is what CheckWorker found: Refused, one line for each thing this
// host cannot read, and Unchecked, one for each part that could not be read at
// all. A worker is readable only when both are empty.
type WorkerCheck struct {
	Version            string
	Fixtures, Events   int
	Refused, Unchecked []string
}

// CheckWorker holds a worker binary to the supervisor's version probe, and
// that build's weft-worker/v2 event fixtures to the rules the supervisor holds
// a segment's events to, for a caller outside the daemon. Each fixture is a
// file, or a directory whose worker-*.ndjson, and those of its extensions
// directory, are read. What depends on the launched run, the ledger or the
// order of events is not checked.
func CheckWorker(bin string, fixtures []string) *WorkerCheck {
	c := &WorkerCheck{}
	c.probe(bin)
	for _, fixture := range fixtures {
		paths, err := eventFixtures(fixture)
		if err != nil {
			c.Unchecked = append(c.Unchecked, err.Error())
			continue
		}
		for _, path := range paths {
			c.read(path)
		}
	}
	if c.Fixtures == 0 && len(c.Unchecked) == 0 {
		c.Unchecked = append(c.Unchecked, "no fixture named holds worker events")
	}
	return c
}

func (c *WorkerCheck) probe(bin string) {
	// exec looks a bare name up on PATH; the caller named a file.
	path, err := filepath.Abs(bin)
	if err != nil {
		c.Unchecked = append(c.Unchecked, fmt.Sprintf("worker %s: %v", bin, err))
		return
	}
	info := probeWorker(path)
	c.Version = info.Version
	switch {
	case info.unanswered:
		c.Unchecked = append(c.Unchecked, fmt.Sprintf("worker %s: %s", bin, info.Failure))
	case info.Failure != "":
		c.Refused = append(c.Refused, fmt.Sprintf("worker %s: %s", bin, info.Failure))
	case !info.speaks(WorkerContractV2):
		c.Refused = append(c.Refused, fmt.Sprintf("worker %s: does not speak %s, the contract the fixtures' events are held to", bin, WorkerContractV2))
	}
}

// eventFixtures are the event fixtures path names.
func eventFixtures(path string) ([]string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		if filepath.Base(path) == workerCommandsFixture {
			return nil, nil
		}
		return []string{path}, nil
	}
	var paths []string
	for _, dir := range []string{path, filepath.Join(path, extensionFixtures)} {
		entries, err := os.ReadDir(dir)
		if dir != path && errors.Is(err, os.ErrNotExist) {
			continue // the fixtures of a weft from before its extensions
		}
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if ok, _ := filepath.Match("worker-*.ndjson", entry.Name()); ok && !entry.IsDir() && entry.Name() != workerCommandsFixture {
				paths = append(paths, filepath.Join(dir, entry.Name()))
			}
		}
	}
	if len(paths) == 0 {
		return nil, fmt.Errorf("%s: holds no worker-*.ndjson event fixture", path)
	}
	return paths, nil
}

func (c *WorkerCheck) read(path string) {
	doc, err := os.ReadFile(path)
	if err != nil {
		c.Unchecked = append(c.Unchecked, err.Error())
		return
	}
	// weft's .json fixtures are one event each, indented; a worker writes it
	// on one line.
	if filepath.Ext(path) == ".json" {
		var line bytes.Buffer
		if json.Compact(&line, doc) == nil {
			doc = line.Bytes()
		}
	}
	var (
		kind         string
		refused      []string
		line, events int
	)
	scanner := eventScanner(bytes.NewReader(doc))
	for scanner.Scan() {
		line++
		name, err := eventName(scanner.Bytes())
		if name != "" {
			events++
		}
		if name == "observed" || name == "reconciled" {
			kind = ledger.WeftSegmentReconcile
		}
		if err == nil {
			err = checkEvent(name, scanner.Bytes(), kind, line == 1)
		}
		if err != nil {
			refused = append(refused, fmt.Sprintf("%s:%d: event %q: %v", path, line, name, err))
		}
	}
	if err := scanner.Err(); err != nil {
		refused = append(refused, fmt.Sprintf("%s:%d: %v", path, line+1, err))
	} else if events == 0 {
		c.Unchecked = append(c.Unchecked, path+": holds no worker events")
		return
	}
	c.Fixtures++
	c.Events += events
	c.Refused = append(c.Refused, refused...)
}

// workerEvent is an event with the rules it is held to whatever segment
// carried it, which its handler applies too.
type workerEvent interface {
	header() envelope
	check() error
}

func (e envelope) header() envelope { return e }

// check is checkOutcome plus the landing's form, which the ledger holds a
// recorded landing to.
func (e *endedV2Event) check() error {
	if err := e.checkOutcome(); err != nil {
		return err
	}
	return e.Landing.landing().Check()
}

// check is the landing's form, which the ledger holds a recorded landing to.
func (e *reconciledEvent) check() error { return e.Landing.landing().Check() }

// workerEvents are the events of every weft-worker/v2 stream: v2Handlers',
// reconcileHandlers' and maintenanceHandlers'.
var workerEvents = map[string]func() workerEvent{
	"hello":            func() workerEvent { return &helloV2Event{} },
	"stage":            func() workerEvent { return &stageV2Event{} },
	"output":           func() workerEvent { return &outputEvent{} },
	"liveness":         func() workerEvent { return &livenessEvent{} },
	"allowance":        func() workerEvent { return &allowanceEvent{} },
	"parked":           func() workerEvent { return &parkedEvent{} },
	"handoff":          func() workerEvent { return &handoffEvent{} },
	"graded":           func() workerEvent { return &gradedEvent{} },
	"summarized":       func() workerEvent { return &summarizedEvent{} },
	"land_intent":      func() workerEvent { return &landIntentEvent{} },
	"land_step_result": func() workerEvent { return &landStepResultEvent{} },
	"ended":            func() workerEvent { return &endedV2Event{} },
	"observed":         func() workerEvent { return &observedEvent{} },
	"reconciled":       func() workerEvent { return &reconciledEvent{} },
	"maintained":       func() workerEvent { return &maintainedEvent{} },
}

// checkEvent holds one line to its event's strict decoding, envelope and own
// rules. kind is the segment kind the fixture has shown itself to be of, ""
// for a pipeline segment; first is whether the line is the fixture's first.
func checkEvent(name string, line []byte, kind string, first bool) error {
	declared := workerEvents[name]
	if declared == nil {
		return errUndeclaredEvent
	}
	event := declared()
	if err := decodeEvent(line, event, name); err != nil {
		return err
	}
	// The segment is the one the event names. A launched one always has a run
	// id and numbers from 1, so an event without them still matches none.
	e := event.header()
	r := &segmentStream{
		contract: WorkerContractV2, run: &ledger.WeftRun{ID: cmp.Or(e.RunID, "-")},
		segment: ledger.WeftSegment{Segment: max(e.Segment, 1), Kind: kind}, seq: max(e.Seq, 1),
	}
	var err error
	switch event := event.(type) {
	case *endedV2Event:
		err = validateEnvelopeAt(e, r.contract, r.run, r.segment, r.seq, "", first && event.Failure != nil)
	case *landIntentEvent, *landStepResultEvent:
		err = r.landEnvelope(e)
	case *maintainedEvent:
		r.segment.Kind = event.Op
		err = r.maintenanceEnvelope(e)
	case *observedEvent, *reconciledEvent:
		err = r.maintenanceEnvelope(e)
	default:
		err = r.envelope(e)
	}
	if err != nil {
		return err
	}
	return event.check()
}
