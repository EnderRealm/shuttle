package weftremote

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/EnderRealm/ticket/v8/pkg/ticket"

	"shuttle/internal/agentdef"
	"shuttle/internal/config"
	"shuttle/internal/observer"
)

// harness is the observer whose notebook the observed tests hold.
var harness = observer.Identity{Domain: "harness", Observer: "shuttle"}

// harnessAgent is the agent that runs the harness observer: once a year, at
// 04:00 UTC on 1 January, so its next slot is known.
func harnessAgent() *agentdef.Definition {
	return &agentdef.Definition{Name: "harness-observer", Manifest: agentdef.Manifest{
		Triggers: []agentdef.Trigger{{Kind: "cron", Expression: "0 4 1 1 *", Timezone: "UTC"}},
		Observer: &agentdef.Observer{Config: "harness"},
	}}
}

// harnessNext is harnessAgent's next slot after now, as served.
func harnessNext(now time.Time) string {
	at := time.Date(now.UTC().Year(), 1, 1, 4, 0, 0, 0, time.UTC)
	if !at.After(now) {
		at = at.AddDate(1, 0, 0)
	}
	return formatTime(at)
}

// observedStudio is a book host holding the harness observer's notebook under
// a held_notebook registration, its agent scheduled.
type observedStudio struct {
	*bookHost
	held observer.Held
	n    int
}

func newObservedStudio(t *testing.T) *observedStudio {
	t.Helper()
	b := newBookStudio(t)
	definition := filepath.Join(b.root, "harness-observer.json")
	if err := os.WriteFile(definition, []byte(`{"contract_version":"observer-run/v1","revision":"r1",`+
		`"identity":{"domain":"harness","observer":"shuttle"},"questions":[],"instructions":"Watch the harness."}`), 0o600); err != nil {
		t.Fatal(err)
	}
	b.cfg.Observers = map[string]config.Observer{"harness": {Definition: definition, HeldNotebook: true}}
	b.service.SetAgents([]*agentdef.Definition{harnessAgent()})
	return &observedStudio{bookHost: b, held: observer.Held{Dir: filepath.Join(b.root, "notebooks", "harness", "shuttle"), Identity: harness}}
}

// request is the next request against the notebook's current revision.
func (o *observedStudio) request() observer.Request {
	o.t.Helper()
	revision, err := o.held.Revision(context.Background())
	if err != nil {
		o.t.Fatal(err)
	}
	o.n++
	return observer.Request{Identity: harness, Revision: revision, RequestID: fmt.Sprintf("req-%d", o.n)}
}

// ask registers harness/shuttle/<name>, the question, about the ticket.
func (o *observedStudio) ask(name, tk, question string) string {
	o.t.Helper()
	id := harness.Qualify(name)
	if _, err := o.held.Register(context.Background(), o.request(), &observer.Question{
		Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: harness, ID: id,
		Subject: observer.Subject{Kind: "agent", Instance: "daily"}, Question: question, Reading: "Read the estate.",
		Changes: "Whether the step is finished.", Speed: observer.SpeedFast, Asked: "2026-10-01",
		Author: observer.Author{Kind: observer.AuthorHuman, Ref: "steve"}, Ticket: tk,
	}); err != nil {
		o.t.Fatal(err)
	}
	return id
}

// activate registers a live experiment on the entry for the ticket, live
// from 2026-10-01 and needing three opportunities over 72 hours.
func (o *observedStudio) activate(id, tk string) {
	o.t.Helper()
	subject := observer.Subject{Kind: "agent", Instance: "daily"}
	if _, err := o.held.Activate(context.Background(), o.request(), &observer.Experiment{
		Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: harness, QuestionID: id,
		Author: observer.Author{Kind: observer.AuthorWorker, Ref: tk}, Ticket: tk, ExpectedEffect: "the count falls to zero",
		Activation:  &observer.Activation{Kind: observer.ActivationRestart, At: "2026-10-01T00:00:00Z", Instance: "daily", Reference: "daily-restart-1"},
		Observation: observer.Observation{MinDuration: "72h", Opportunity: "a nightly report", MinOpportunities: 3},
		Evidence: observer.Requirements{Readings: []string{"flagged"}, Baseline: &observer.Baseline{
			Subject: subject, Method: observer.Method{Name: "count", Revision: "v1"},
			Scope:  observer.Scope{Collection: "tickets", Snapshot: "git 4b81ef0"},
			Window: observer.Window{Start: "2026-09-27T00:00:00Z", End: "2026-09-30T00:00:00Z", Timezone: "UTC"},
			Source: tk, Readings: []observer.Reading{{Name: "flagged", Value: ptr(3.0), Unit: "count"}},
		}},
	}); err != nil {
		o.t.Fatal(err)
	}
}

func ptr(v float64) *float64 { return &v }

// assess records the observer's reading of the entry at the instant, over
// 2026-10-01 to 2026-10-05, with each reading given.
func (o *observedStudio) assess(id, outcome, interpretation, at string, readings ...observer.Reading) {
	o.t.Helper()
	if _, err := o.held.Record(context.Background(), o.request(), &observer.Assessment{
		Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: harness, QuestionID: id,
		Outcome: outcome, Interpretation: interpretation, At: at,
		Evidence: &observer.Bundle{
			Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: harness,
			Subject: observer.Subject{Kind: "agent", Instance: "daily"}, Method: observer.Method{Name: "count", Revision: "v1"},
			Window:  observer.Window{Start: "2026-10-01T00:00:00Z", End: "2026-10-05T00:00:00Z", Timezone: "UTC"},
			Scope:   observer.Scope{Collection: "tickets", Snapshot: "git 9f2c1ab"},
			Sources: []observer.Source{{Kind: "file", Ref: "tickets.jsonl"}}, Coverage: observer.Coverage{Observed: 4, Available: 4},
			Readings: readings,
		},
	}); err != nil {
		o.t.Fatal(err)
	}
}

// state records a person's observation of the entry, the facts as stated.
func (o *observedStudio) state(id, outcome, at string, facts ...string) {
	o.t.Helper()
	if _, err := o.held.Record(context.Background(), o.request(), &observer.Assessment{
		Envelope: observer.Envelope{ContractVersion: observer.ContractVersion}, Identity: harness, QuestionID: id,
		Author: &observer.Author{Kind: observer.AuthorHuman, Ref: "steve"}, Outcome: outcome, Facts: facts, At: at,
	}); err != nil {
		o.t.Fatal(err)
	}
}

// observedRows is each Observed row of the book by its group.
func observedRows(book map[string]any) map[string][]any {
	rows := map[string][]any{}
	for group, list := range book["observed"].(map[string]any) {
		rows[group] = list.([]any)
	}
	return rows
}

// A book's questions are served in the three groups — events not yet done,
// events done, and code steps done or reopened whose effect is watched — each
// row with its latest outcome, facts and when it was read, and when the
// observer looks again while the entry is observing. A step's entry is the
// one whose experiment, else question, names its ticket; a step no group
// holds carries none.
func TestBookObservedGroups(t *testing.T) {
	o := newObservedStudio(t)
	o.child("weft/event-0002", ticket.StatusBacklog, 2, waitingOn("harness/shuttle/build-everywhere"))
	o.child("weft/finished-0003", ticket.StatusBacklog, 2, waitingOn("harness/shuttle/installed"))
	o.child("loom/landed-0004", ticket.StatusReady, 2)
	o.child("loom/reopened-0005", ticket.StatusReady, 2)
	o.child("ticket/unread-0006", ticket.StatusReady, 2)
	o.child("warp/ready-0007", ticket.StatusReady, 2)
	o.child("warp/unwatched-0008", ticket.StatusReady, 2)
	order := []string{"weft/event-0002", "weft/finished-0003", "loom/landed-0004", "loom/reopened-0005", "ticket/unread-0006",
		"warp/ready-0007", "warp/unwatched-0008"}
	o.publish(bookEpic, "839fa46734d042f9", "Book", bookDoc(bookEpic, order[:2], order[2:]))
	o.land("loom/landed-0004")
	o.land("loom/reopened-0005")
	o.land("ticket/unread-0006")
	o.land("warp/unwatched-0008")
	o.apply("weft/finished-0003", ticket.TransitionFinish, func(r *ticket.ActionRequest) { r.ActionID = observer.FinishActionID })
	o.apply("loom/reopened-0005", ticket.TransitionReopen, func(r *ticket.ActionRequest) { r.ActionID = observer.ReopenActionID })

	everywhere := o.ask("build-everywhere", "weft/event-0002", "Build 151 or later is on every device.")
	o.assess(everywhere, observer.OutcomeInsufficient, "The iPhone was not read.", "2026-10-02T09:48:30-07:00",
		observer.Reading{Name: "studio_build", Value: ptr(151), Unit: "build"},
		observer.Reading{Name: "iphone_build", Unavailable: "the phone was\nasleep"})
	installed := o.ask("installed", "weft/finished-0003", "tk 8.13.0 or later is installed.")
	o.assess(installed, observer.OutcomeEffectObserved, "Both read 8.13.", "2026-10-02T14:58:00Z",
		observer.Reading{Name: "tk_version", Value: ptr(8.13), Unit: "version"})
	// The landed step is watched under its experiment, whose question names
	// no ticket.
	shown := o.ask("testing-shown", "", "A ticket that lands with a test: criterion reads testing.")
	o.activate(shown, "loom/landed-0004")
	o.state(shown, observer.OutcomeEffectObserved, "2026-10-02T13:00:00Z", "Four landings read testing.", "None read done.")
	unflagged := o.ask("unflagged", "loom/reopened-0005", "New tickets stop being flagged.")
	o.activate(unflagged, "loom/reopened-0005")
	o.assess(unflagged, observer.OutcomeEffectAbsent, "Three of nine are still flagged.", "2026-10-05T16:58:00Z",
		observer.Reading{Name: "flagged", Value: ptr(3), Unit: "count"})
	unread := o.ask("unread", "ticket/unread-0006", "The new status reaches the phone.")
	o.ask("ready", "warp/ready-0007", "The ready step's effect shows.")
	o.tick()

	book := o.book(bookEpic)
	steps := stepsOf(book)
	next := harnessNext(time.Now())
	row := func(step, entry, question string, outcome, readAt, nextAt any, facts ...any) map[string]any {
		if facts == nil {
			facts = []any{}
		}
		return map[string]any{"step": steps[step]["id"], "entry": entry, "question": question, "outcome": outcome,
			"read_at": readAt, "next_at": nextAt, "facts": facts}
	}
	want := map[string][]any{
		"on_event": {row("weft/event-0002", everywhere, "Build 151 or later is on every device.", observer.OutcomeInsufficient,
			"2026-10-02T16:48:30.000Z", next, "studio_build: 151 build", "iphone_build: unavailable (the phone was asleep)")},
		"finished": {row("weft/finished-0003", installed, "tk 8.13.0 or later is installed.", observer.OutcomeEffectObserved,
			"2026-10-02T14:58:00.000Z", nil, "tk_version: 8.13 version")},
		"effect": {
			row("loom/landed-0004", shown, "A ticket that lands with a test: criterion reads testing.", observer.OutcomeEffectObserved,
				"2026-10-02T13:00:00.000Z", nil, "Four landings read testing.", "None read done."),
			row("loom/reopened-0005", unflagged, "New tickets stop being flagged.", observer.OutcomeEffectAbsent,
				"2026-10-05T16:58:00.000Z", nil, "flagged: 3 count"),
			row("ticket/unread-0006", unread, "The new status reaches the phone.", nil, nil, next),
		},
	}
	if got := observedRows(book); !reflect.DeepEqual(got, want) {
		t.Fatalf("observed = %v\nwant %v", got, want)
	}
	for id, entry := range map[string]any{"weft/event-0002": everywhere, "weft/finished-0003": installed, "loom/landed-0004": shown,
		"loom/reopened-0005": unflagged, "ticket/unread-0006": unread, "warp/ready-0007": nil, "warp/unwatched-0008": nil} {
		if steps[id]["entry"] != entry {
			t.Errorf("%s entry = %v, want %v", id, steps[id]["entry"], entry)
		}
	}
	if steps["loom/reopened-0005"]["state"] != stepReopened || steps["weft/finished-0003"]["finished_by"] != "observer" {
		t.Fatalf("steps = %v, want the reopened step and the event the observer finished", steps)
	}

	// A new reading raises the book's revision, and its row reads it.
	revision := book["revision"]
	o.assess(everywhere, observer.OutcomeEffectObserved, "Every device reads 151.", "2026-10-03T08:00:00Z",
		observer.Reading{Name: "iphone_build", Value: ptr(151), Unit: "build"})
	o.tick()
	book = o.book(bookEpic)
	if book["revision"].(float64) <= revision.(float64) {
		t.Fatalf("revision %v after a reading, want past %v", book["revision"], revision)
	}
	got := observedRows(book)["on_event"][0].(map[string]any)
	if got["outcome"] != observer.OutcomeEffectObserved || got["read_at"] != "2026-10-03T08:00:00.000Z" || got["next_at"] != nil ||
		!reflect.DeepEqual(got["facts"], []any{"iphone_build: 151 build"}) {
		t.Fatalf("on_event row after the reading = %v", got)
	}
}

// Each exit criterion carries the outcome of the question the epic asks in
// the criterion's words and a line of what was read; a criterion asked but
// not read yet carries its entry alone, and one no question asks verbatim
// carries none.
func TestBookExitCriteriaOutcomes(t *testing.T) {
	o := newObservedStudio(t)
	o.child("weft/step-0002", ticket.StatusReady, 2)
	criteria := []string{"Every landing reads testing.", "A test is decided within a day.", "Nothing is flagged."}
	o.publish(bookEpic, "839fa46734d042f9", "Book", criteriaDoc(criteria, "weft/step-0002"))
	held := o.ask("testing-held", bookEpic, criteria[0])
	o.assess(held, observer.OutcomeInsufficient, "Neither landing has been decided.", "2026-10-02T10:00:00Z",
		observer.Reading{Name: "landings", Value: ptr(2), Unit: "count"}, observer.Reading{Name: "decided", Value: ptr(0), Unit: "count"})
	decided := o.ask("decided-in-a-day", bookEpic, criteria[1])
	// Reworded, or about another ticket: neither asks the criterion.
	o.ask("reworded", bookEpic, "Nothing is flagged any more.")
	o.ask("elsewhere", "weft/step-0002", criteria[2])
	o.tick()

	want := []any{
		map[string]any{"criterion": criteria[0], "entry": held, "outcome": observer.OutcomeInsufficient, "read": "landings: 2 count; decided: 0 count"},
		map[string]any{"criterion": criteria[1], "entry": decided, "outcome": nil, "read": nil},
		map[string]any{"criterion": criteria[2], "entry": nil, "outcome": nil, "read": nil},
	}
	if got := o.book(bookEpic)["exit_criteria"]; !reflect.DeepEqual(got, want) {
		t.Fatalf("exit_criteria = %v\nwant %v", got, want)
	}

	// A person's observation is read as the facts they stated.
	o.state(decided, observer.OutcomeEffectObserved, "2026-10-03T09:00:00Z", "Both tests were decided on 2026-10-02.", "Neither waited a day.")
	o.tick()
	got := o.book(bookEpic)["exit_criteria"].([]any)[1].(map[string]any)
	if got["outcome"] != observer.OutcomeEffectObserved || got["read"] != "Both tests were decided on 2026-10-02.; Neither waited a day." {
		t.Fatalf("exit criterion after the observation = %v", got)
	}
}

// criteriaDoc is bookDoc of one phase of the tickets, with the exit criteria.
func criteriaDoc(criteria []string, tickets ...string) []byte {
	doc := string(bookDoc(bookEpic, tickets))
	quoted := `"` + strings.Join(criteria, `","`) + `"`
	return []byte(strings.Replace(doc, `"exit_criteria":["Every step lands."]`, `"exit_criteria":[`+quoted+`]`, 1))
}

// Where we are is the newest of the observer's readings across the epic's
// questions that ask no exit criterion, with when it was written: neither a
// person's observation nor a reading of an exit criterion or of a step is
// the book's reading.
func TestBookWhereWeAreIsLatestReading(t *testing.T) {
	o := newObservedStudio(t)
	o.child("weft/step-0002", ticket.StatusReady, 2)
	o.publish(bookEpic, "839fa46734d042f9", "Book", criteriaDoc([]string{"Every landing reads testing."}, "weft/step-0002"))
	standing := o.ask("where-we-are", bookEpic, "Where does the testing book stand?")
	other := o.ask("where-else", bookEpic, "What is left of the testing book?")
	exit := o.ask("testing-held", bookEpic, "Every landing reads testing.")
	step := o.ask("step", "weft/step-0002", "The step's effect shows.")
	o.assess(standing, observer.OutcomeInsufficient, "s1 is in review.", "2026-10-02T08:00:00Z",
		observer.Reading{Name: "open", Value: ptr(3), Unit: "steps"})
	o.assess(other, observer.OutcomeInsufficient, "s1 landed; s2 waits on the phone.", "2026-10-02T09:59:12-07:00",
		observer.Reading{Name: "open", Value: ptr(2), Unit: "steps"})
	o.assess(standing, observer.OutcomeInsufficient, "An older reading recorded later.", "2026-10-02T12:00:00Z",
		observer.Reading{Name: "open", Value: ptr(2), Unit: "steps"})
	o.assess(exit, observer.OutcomeInsufficient, "A reading of the exit criterion.", "2026-10-02T20:00:00Z",
		observer.Reading{Name: "landings", Value: ptr(2), Unit: "count"})
	o.assess(step, observer.OutcomeInsufficient, "A reading of the step.", "2026-10-02T21:00:00Z",
		observer.Reading{Name: "flagged", Value: ptr(1), Unit: "count"})
	o.state(standing, observer.OutcomeInsufficient, "2026-10-02T22:00:00Z", "A person's word is not the observer's reading.")
	o.tick()

	want := map[string]any{"text": "s1 landed; s2 waits on the phone.", "at": "2026-10-02T16:59:12.000Z"}
	if got := o.book(bookEpic)["reading"]; !reflect.DeepEqual(got, want) {
		t.Fatalf("reading = %v, want %v", got, want)
	}
}

// A book whose questions have never been read serves its groups empty of
// readings and no reading, as does one whose notebook cannot be read, which
// is named once in the host's log.
func TestBookWithoutReadingsServesNone(t *testing.T) {
	o := newObservedStudio(t)
	o.child("weft/event-0002", ticket.StatusBacklog, 2, waitingOn("harness/shuttle/build-everywhere"))
	o.child("loom/landed-0003", ticket.StatusReady, 2)
	o.publish(bookEpic, "839fa46734d042f9", "Book", criteriaDoc([]string{"Every landing reads testing."}, "weft/event-0002", "loom/landed-0003"))
	o.land("loom/landed-0003")
	o.tick()
	book := o.book(bookEpic)
	empty := map[string]any{"on_event": []any{}, "finished": []any{}, "effect": []any{}}
	if book["observed"] == nil || !reflect.DeepEqual(book["observed"], empty) || book["reading"] != nil ||
		!reflect.DeepEqual(book["exit_criteria"], []any{map[string]any{"criterion": "Every landing reads testing.", "entry": nil, "outcome": nil, "read": nil}}) {
		t.Fatalf("book with an empty notebook: observed %v, exit %v, reading %v", book["observed"], book["exit_criteria"], book["reading"])
	}

	// Asked, and never read.
	event := o.ask("build-everywhere", "weft/event-0002", "Build 151 is everywhere.")
	exit := o.ask("testing-held", bookEpic, "Every landing reads testing.")
	o.ask("where-we-are", bookEpic, "Where does the book stand?")
	o.tick()
	book = o.book(bookEpic)
	rows := observedRows(book)
	wantRow := map[string]any{"step": stepsOf(book)["weft/event-0002"]["id"], "entry": event, "question": "Build 151 is everywhere.",
		"outcome": nil, "read_at": nil, "next_at": harnessNext(time.Now()), "facts": []any{}}
	if len(rows["on_event"]) != 1 || !reflect.DeepEqual(rows["on_event"][0], wantRow) || len(rows["finished"]) != 0 || len(rows["effect"]) != 0 {
		t.Fatalf("observed never read = %v, want %v alone", rows, wantRow)
	}
	if book["reading"] != nil ||
		!reflect.DeepEqual(book["exit_criteria"], []any{map[string]any{"criterion": "Every landing reads testing.", "entry": exit, "outcome": nil, "read": nil}}) {
		t.Fatalf("never read: exit %v, reading %v", book["exit_criteria"], book["reading"])
	}

	// A notebook that cannot be read: the book is still served, without it.
	o.cfg.Observers = map[string]config.Observer{"harness": {Definition: filepath.Join(o.root, "missing.json"), HeldNotebook: true}}
	o.tick()
	o.tick()
	book = o.book(bookEpic)
	if !reflect.DeepEqual(book["observed"], empty) || book["reading"] != nil || stepsOf(book)["weft/event-0002"]["entry"] != nil {
		t.Fatalf("book with its notebook unread = %v", book)
	}
	if n := strings.Count(o.logs.String(), `observer "harness"'s notebook is joined into no book: observer "harness" definition: `); n != 1 {
		t.Fatalf("logged the unread notebook %d times, want once:\n%s", n, o.logs.String())
	}
}
