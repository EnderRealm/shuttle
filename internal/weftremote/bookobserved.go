package weftremote

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"shuttle/internal/agentdef"
	"shuttle/internal/observer"
	"shuttle/internal/runner"
	"shuttle/internal/schedule"
)

// bookNotebooks is every entry of the notebooks Shuttle holds, as the watch
// of tk last read them, and the reason last logged for each held_notebook
// registration that could not be read.
type bookNotebooks struct {
	mu      sync.Mutex
	entries []*heldEntry
	logged  map[string]string
}

// heldEntry is a held notebook's entry and when the observer holding it next
// looks: the zero time where no agent schedules it.
type heldEntry struct {
	*observer.Entry
	next time.Time
}

func newBookNotebooks() *bookNotebooks {
	return &bookNotebooks{logged: map[string]string{}}
}

// SetAgents is the agent definitions the daemon's scheduler fires, which say
// when each observer next looks (§5.9). It is set before Serve.
func (s *Service) SetAgents(defs []*agentdef.Definition) {
	s.agents = defs
}

// read is the entries as last read; nothing here touches a notebook, so a
// catalog record inside a transaction can make it.
func (b *bookNotebooks) read() []*heldEntry {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.entries
}

// readNotebooks reads every notebook Shuttle holds, outside any lock or
// transaction, and names in the host's log each registration whose notebook
// no book is joined with, once for each reason.
func (s *Service) readNotebooks(now time.Time) {
	var entries []*heldEntry
	for _, name := range slices.Sorted(maps.Keys(s.cfg.Observers)) {
		if !s.cfg.Observers[name].HeldNotebook {
			continue
		}
		// A held notebook runs no domain command, so no HOME is passed for one.
		listed, err := runner.ObserverEntries(context.Background(), s.home, "", s.cfg, name)
		reason := ""
		if err != nil {
			reason = err.Error()
		}
		s.notebooks.mu.Lock()
		changed := s.notebooks.logged[name] != reason
		s.notebooks.logged[name] = reason
		s.notebooks.mu.Unlock()
		if err != nil {
			if changed {
				s.log.Printf("weft book host=%s: observer %q's notebook is joined into no book: %s", s.hostID, name, reason)
			}
			continue
		}
		next := s.nextLook(name, now)
		for _, e := range listed {
			entries = append(entries, &heldEntry{Entry: e, next: next})
		}
	}
	s.notebooks.mu.Lock()
	s.notebooks.entries = entries
	s.notebooks.mu.Unlock()
}

// nextLook is the next slot of any agent whose observer is the registration
// named, or the zero time where none schedules it.
func (s *Service) nextLook(name string, now time.Time) time.Time {
	var next time.Time
	for _, def := range s.agents {
		if def.Manifest.Observer == nil || def.Manifest.Observer.Config != name {
			continue
		}
		if at, err := schedule.Next(def, now); err == nil && !at.IsZero() && (next.IsZero() || at.Before(next)) {
			next = at
		}
	}
	return next
}

// entryTicket is the ticket an entry's actions name: the experiment's where
// one is registered, else the question's (observer-contract §11).
func entryTicket(e *observer.Entry) string {
	if e.Experiment != nil && e.Experiment.Ticket != "" {
		return e.Experiment.Ticket
	}
	if e.Question != nil {
		return e.Question.Ticket
	}
	return ""
}

// entryQuestion is the entry's question in the observer's words.
func entryQuestion(e *observer.Entry) string {
	if e.Question != nil {
		return e.Question.Question
	}
	return e.Finding.Question
}

// prefer is whether e is taken over held for one place in a book: the first
// in id order, unless it is retired and e is not.
func prefer(held, e *heldEntry) bool {
	return held == nil || held.State == observer.StateRetired && e.State != observer.StateRetired
}

// latest is the entry's newest observation, or nil where nothing was read.
func latest(e *heldEntry) *observer.Assessment {
	if n := len(e.Observations); n > 0 {
		return e.Observations[n-1]
	}
	return nil
}

// notebookTime is an observation's time as the host serves one: an instant,
// or the calendar date a carried-over reading was written on, as it stands.
func notebookTime(at string) string {
	if t, err := time.Parse(time.RFC3339, at); err == nil {
		return formatTime(t)
	}
	return at
}

// oneLine is s with its whitespace runs, line breaks included, as one space.
func oneLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// observationFacts is what an observation read, one line each: a person's
// facts as stated, and each reading of the observer's bundle as
// `name: value unit`, or `name: unavailable (reason)` where it could not be
// taken, since the row has no other place to say so.
func observationFacts(a *observer.Assessment) []string {
	facts := []string{}
	for _, fact := range a.Facts {
		facts = append(facts, oneLine(fact))
	}
	if a.Evidence == nil {
		return facts
	}
	for _, r := range a.Evidence.Readings {
		if r.Value == nil {
			facts = append(facts, oneLine(r.Name+": unavailable ("+r.Unavailable+")"))
			continue
		}
		facts = append(facts, oneLine(r.Name+": "+strconv.FormatFloat(*r.Value, 'f', -1, 64)+" "+r.Unit))
	}
	return facts
}

// observedGroup is the Observed group a step's entry is served under, or ""
// for a step none holds, which then carries no entry.
func observedGroup(x *bookStep) string {
	switch {
	case x.kind == kindEvent && x.state != stepDone:
		return "on_event"
	case x.kind == kindEvent:
		return "finished"
	case x.kind == kindCode && (x.state == stepDone || x.state == stepReopened):
		return "effect"
	}
	return ""
}

// bookObserved is the notebook narrowed to the book (§5.9): the entry each
// step is watched under, by step id; the Observed groups; each exit criterion
// with the entry asking it verbatim of the epic; and the reading, the newest
// assessment of the epic's other questions, its standing question, or nil.
func bookObserved(epic string, steps []*bookStep, criteria []string, entries []*heldEntry) (
	stepEntry map[string]string, observed map[string]any, exitCriteria []map[string]any, reading any) {
	byTicket := map[string]*heldEntry{}
	asked := map[string]*heldEntry{}
	for _, e := range entries {
		ticket := entryTicket(e.Entry)
		if ticket == "" {
			continue
		}
		if prefer(byTicket[ticket], e) {
			byTicket[ticket] = e
		}
		if ticket == epic && e.Question != nil && slices.Contains(criteria, e.Question.Question) && prefer(asked[e.Question.Question], e) {
			asked[e.Question.Question] = e
		}
	}

	stepEntry = map[string]string{}
	groups := map[string][]map[string]any{"on_event": {}, "finished": {}, "effect": {}}
	for _, x := range steps {
		e, group := byTicket[x.t.ID], observedGroup(x)
		if e == nil || group == "" {
			continue
		}
		stepEntry[x.id] = e.ID
		row := map[string]any{
			"step": x.id, "entry": e.ID, "question": entryQuestion(e.Entry), "outcome": nil, "read_at": nil, "next_at": nil,
			"facts": []string{},
		}
		if last := latest(e); last != nil {
			row["outcome"], row["read_at"], row["facts"] = last.Outcome, notebookTime(last.At), observationFacts(last)
		}
		if e.State == observer.StateObserving && !e.next.IsZero() {
			row["next_at"] = formatTime(e.next)
		}
		groups[group] = append(groups[group], row)
	}
	observed = map[string]any{"on_event": groups["on_event"], "finished": groups["finished"], "effect": groups["effect"]}

	exitCriteria = []map[string]any{}
	for _, criterion := range criteria {
		row := map[string]any{"criterion": criterion, "entry": nil, "outcome": nil, "read": nil}
		if e := asked[criterion]; e != nil {
			row["entry"] = e.ID
			if last := latest(e); last != nil {
				read := strings.Join(observationFacts(last), "; ")
				if read == "" {
					read = oneLine(last.Interpretation)
				}
				row["outcome"], row["read"] = last.Outcome, read
			}
		}
		exitCriteria = append(exitCriteria, row)
	}

	exit := map[*heldEntry]bool{}
	for _, e := range asked {
		exit[e] = true
	}
	var newest *observer.Assessment
	var newestAt time.Time
	for _, e := range entries {
		if e.Question == nil || entryTicket(e.Entry) != epic || exit[e] {
			continue
		}
		for _, a := range e.Observations {
			at, err := time.Parse(time.RFC3339, a.At)
			if a.Kind() == observer.ObservationAssessment && err == nil && (newest == nil || at.After(newestAt)) {
				newest, newestAt = a, at
			}
		}
	}
	if newest != nil {
		reading = map[string]any{"text": newest.Interpretation, "at": formatTime(newestAt)}
	}
	return stepEntry, observed, exitCriteria, reading
}
