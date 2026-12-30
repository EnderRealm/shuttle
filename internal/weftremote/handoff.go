package weftremote

import (
	"encoding/json"
	"fmt"
	"slices"
)

// handoff is what a finished run hands over (§8.5): what its review closed on
// and what let it through. A pointer is a field that may be neither missing
// nor null, nullable one that may be null alone; an enumeration refuses both
// as undeclared.
type handoff struct {
	Candidate    *handoffCandidate           `json:"candidate"`
	Policy       *string                     `json:"policy"`
	AcceptanceID *string                     `json:"acceptance_id"`
	Checks       []handoffCheck              `json:"checks"`
	Review       *handoffReview              `json:"review"`
	Rulings      []handoffRuling             `json:"rulings"`
	Answers      []handoffAnswer             `json:"answers"`
	Deferrals    []handoffDeferral           `json:"deferrals"`
	FailedTest   nullable[handoffFailedTest] `json:"failed_test"`
	Picture      nullable[string]            `json:"picture"`
}

type handoffCandidate struct {
	ID     *string `json:"id"`
	Commit string  `json:"commit"`
	Base   string  `json:"base"`
}

type handoffCheck struct {
	Name      *string          `json:"name"`
	Kind      string           `json:"kind"`
	Criterion nullable[string] `json:"criterion"`
	Status    string           `json:"status"`
	ExitCode  nullable[int64]  `json:"exit_code"`
}

type handoffReview struct {
	Round   *int64        `json:"round"`
	Verdict *string       `json:"verdict"`
	Lenses  []handoffLens `json:"lenses"`
}

type handoffLens struct {
	Lens     *string          `json:"lens"`
	Verdict  *string          `json:"verdict"`
	Context  *string          `json:"context"`
	Received []*string        `json:"received"`
	Model    nullable[string] `json:"model"`
	Session  nullable[string] `json:"session"`
}

type handoffRuling struct {
	Lens    *string `json:"lens"`
	Finding *string `json:"finding"`
	Reason  *string `json:"reason"`
}

type handoffAnswer struct {
	Stage    *string `json:"stage"`
	Question *string `json:"question"`
	Answer   *string `json:"answer"`
}

type handoffDeferral struct {
	Finding *string          `json:"finding"`
	Ticket  nullable[string] `json:"ticket"`
}

type handoffFailedTest struct {
	Checks []*string `json:"checks"`
	Note   *string   `json:"note"`
}

type handoffEvent struct {
	envelope
	Handoff *handoff `json:"handoff"`
}

func (e *handoffEvent) check() error {
	if e.Handoff == nil {
		return fmt.Errorf("handoff field handoff is missing or null")
	}
	return e.Handoff.check()
}

// check holds a document to the contract's shape. Its failures name positions
// only, as decodeEvent's do.
func (h *handoff) check() error {
	if h.Candidate == nil || h.Policy == nil || h.AcceptanceID == nil || h.Checks == nil || h.Review == nil ||
		h.Rulings == nil || h.Answers == nil || h.Deferrals == nil || !h.FailedTest.present || !h.Picture.present {
		return fmt.Errorf("handoff lacks a required field")
	}
	switch {
	case h.Candidate.ID == nil:
		return fmt.Errorf("handoff candidate lacks a required field")
	case !commitPattern.MatchString(h.Candidate.Commit) || !commitPattern.MatchString(h.Candidate.Base):
		return fmt.Errorf("handoff candidate names a commit or base that is not a commit")
	case h.Review.Round == nil || h.Review.Verdict == nil || h.Review.Lenses == nil:
		return fmt.Errorf("handoff review lacks a required field")
	}
	for i, c := range h.Checks {
		switch {
		case c.Name == nil || !c.Criterion.present || !c.ExitCode.present:
			return fmt.Errorf("handoff checks[%d] lacks a required field", i)
		case !oneOf(c.Kind, "suite", "acceptance"):
			return fmt.Errorf("handoff checks[%d].kind is not one the contract declares", i)
		case !oneOf(c.Status, "passed", "waiting", "unverified", "failed"):
			return fmt.Errorf("handoff checks[%d].status is not one the contract declares", i)
		}
	}
	for i, l := range h.Review.Lenses {
		if l.Lens == nil || l.Verdict == nil || l.Context == nil || l.Received == nil || slices.Contains(l.Received, nil) ||
			!l.Model.present || !l.Session.present {
			return fmt.Errorf("handoff review.lenses[%d] lacks a required field", i)
		}
	}
	for i, r := range h.Rulings {
		if r.Lens == nil || r.Finding == nil || r.Reason == nil {
			return fmt.Errorf("handoff rulings[%d] lacks a required field", i)
		}
	}
	for i, a := range h.Answers {
		if a.Stage == nil || a.Question == nil || a.Answer == nil {
			return fmt.Errorf("handoff answers[%d] lacks a required field", i)
		}
	}
	for i, d := range h.Deferrals {
		switch {
		case d.Finding == nil || !d.Ticket.present:
			return fmt.Errorf("handoff deferrals[%d] lacks a required field", i)
		case d.Ticket.value != nil && !ticketPattern.MatchString(*d.Ticket.value):
			return fmt.Errorf("handoff deferrals[%d].ticket is not a ticket id", i)
		}
	}
	if t := h.FailedTest.value; t != nil && (t.Checks == nil || slices.Contains(t.Checks, nil) || t.Note == nil) {
		return fmt.Errorf("handoff failed_test lacks a required field")
	}
	return nil
}

// handoffEvent is what the run's review closed on (§8.5): once, ahead of the
// graded of a run that finished, from a worker asked for it.
func (r *segmentStream) handoffEvent(line []byte) error {
	var event handoffEvent
	if err := decodeEvent(line, &event, "handoff"); err != nil {
		return err
	}
	if err := r.envelope(event.envelope); err != nil {
		return err
	}
	if err := r.afterHello("handoff"); err != nil {
		return err
	}
	switch {
	case !r.worker.has(extensionHandoff):
		return fmt.Errorf("handoff from a segment launched without %s %s", extensionsFlag, extensionHandoff)
	case r.handed:
		return fmt.Errorf("handoff twice in one segment")
	case r.graded != nil:
		return fmt.Errorf("handoff after graded")
	}
	if err := event.check(); err != nil {
		return err
	}
	doc, err := json.Marshal(event.Handoff)
	if err != nil {
		return err
	}
	r.s.stateMu.Lock()
	err = r.s.store.RecordWeftHandoff(r.run.ID, doc)
	r.s.stateMu.Unlock()
	if err != nil {
		return err
	}
	r.handed = true
	r.s.log.Printf("weft handoff %s: recorded, %d checks", r.ids(), len(event.Handoff.Checks))
	return nil
}
