package weftremote

import (
	"encoding/json"
	"fmt"
)

const (
	verifyStage = "verify"

	// A verification's outcomes: only recorded and unrecorded carry a report
	// tk's commands produced.
	verificationRecorded   = "recorded"
	verificationUnrecorded = "unrecorded"
	verificationRefused    = "refused"
	verificationFailed     = "failed"
	verificationCancelled  = "cancelled"

	criterionNotRun = "not_run"
)

// verification is a run's batch verification of its ticket's criteria (§8.4).
// Candidate, AcceptanceID and each criterion's Text are required: a missing or
// null one is refused, not read as "".
type verification struct {
	Outcome      string                  `json:"outcome"`
	Dir          nullable[string]        `json:"dir"`
	Candidate    *string                 `json:"candidate"`
	AcceptanceID *string                 `json:"acceptance_id"`
	Detail       nullable[string]        `json:"detail"`
	Criteria     []verificationCriterion `json:"criteria"`
}

type verificationCriterion struct {
	Index    int             `json:"index"`
	Text     *string         `json:"text"`
	Kind     string          `json:"kind"`
	Status   string          `json:"status"`
	ExitCode nullable[int64] `json:"exit_code"`
}

// nullable is a field that may be null and may not be missing, which a pointer
// alone cannot tell apart.
type nullable[T any] struct {
	present bool
	value   *T
}

// UnmarshalJSON decodes strictly itself: an outer decoder's refusal of
// undeclared keys does not reach a type that decodes its own value.
func (n *nullable[T]) UnmarshalJSON(data []byte) error {
	n.present = true
	return decodeStrict(data, &n.value)
}

func (n nullable[T]) MarshalJSON() ([]byte, error) { return json.Marshal(n.value) }

// stageVerification is the verification a stage event reported, held to §8.4,
// as it is stored and served; nil for an event without one. Its failures name
// positions only, as decodeEvent's do.
func stageVerification(event stageEvent, reported json.RawMessage) (json.RawMessage, error) {
	if reported == nil {
		return nil, nil
	}
	var v verification
	if err := decodeEvent(reported, &v, "stage verification"); err != nil {
		return nil, err
	}
	if event.Stage != verifyStage {
		return nil, fmt.Errorf("stage verification is carried by a stage other than %s", verifyStage)
	}
	if !oneOf(event.State, "done", "failed", "stopped") {
		return nil, fmt.Errorf("stage verification is carried by a stage that has not ended")
	}
	if err := v.check(); err != nil {
		return nil, err
	}
	// weft settles the stage done only for a recorded report.
	if event.State == "done" && v.Outcome != verificationRecorded {
		return nil, fmt.Errorf("stage verification of a done stage is not recorded")
	}
	return json.Marshal(v)
}

func (v *verification) check() error {
	if !oneOf(v.Outcome, verificationRecorded, verificationUnrecorded, verificationRefused, verificationFailed, verificationCancelled) {
		return fmt.Errorf("stage verification outcome is not one the contract declares")
	}
	if !v.Dir.present || v.Candidate == nil || v.AcceptanceID == nil || !v.Detail.present || v.Criteria == nil {
		return fmt.Errorf("stage verification lacks a required field")
	}
	if (v.Outcome == verificationRecorded) != (v.Detail.value == nil) {
		return fmt.Errorf("stage verification detail must be null exactly when the report was recorded")
	}
	reported := oneOf(v.Outcome, verificationRecorded, verificationUnrecorded)
	for i, c := range v.Criteria {
		switch {
		case c.Index != i+1:
			return fmt.Errorf("stage verification criteria[%d].index is out of the ticket's order from 1", i)
		case c.Text == nil || !c.ExitCode.present:
			return fmt.Errorf("stage verification criteria[%d] lacks a required field", i)
		case !oneOf(c.Kind, "verify", "test", "judged"):
			return fmt.Errorf("stage verification criteria[%d].kind is not one the contract declares", i)
		case !oneOf(c.Status, "pass", "fail", "refused", "unverified", "waiting", criterionNotRun):
			return fmt.Errorf("stage verification criteria[%d].status is not one the contract declares", i)
		case reported == (c.Status == criterionNotRun):
			return fmt.Errorf("stage verification criteria[%d].status must be %s exactly when the job produced no report", i, criterionNotRun)
		}
	}
	return nil
}
