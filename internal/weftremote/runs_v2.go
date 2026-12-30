package weftremote

import (
	"database/sql"
	"errors"
	"net/http"
	"strings"

	"shuttle/internal/ledger"
)

// runsPage is §4.3's history page size.
const runsPage = 100

// actionOptions are the remedies a run's action_required offers (§6.7, §7.5).
var actionOptions = map[string][]string{
	"stale_base":        {"fresh", "terminal", "dismiss"},
	"landing_unsettled": {"reconcile", "terminal", "continue"},
	"branch_exists":     {"fresh"},
	"run_halted":        {"fresh", "terminal", "dismiss"},
}

// v2RunRef is the run a catalog entry shows.
func v2RunRef(run *ledger.WeftRun) map[string]any {
	action, _ := run.Action()
	return map[string]any{
		"run_id": run.ID, "state": runState(run), "phase": ledger.WeftV2Phase(run.Phase),
		"outcome": nullString(run.Outcome), "action_required": nullString(action),
		"landing": run.SettlementState,
	}
}

// latestSegment is the segment a run reads as: its newest, of any kind. An
// archived run has none and reads as the one legacy run it was.
func latestSegment(run *ledger.WeftRun) int {
	if len(run.Segments) > 0 {
		return run.Segments[len(run.Segments)-1].Segment
	}
	if run.Origin == ledger.WeftOriginArchive {
		return ledger.WeftArchivedSegment
	}
	return 0
}

// v2RunHeader is one history row (runs.json).
func v2RunHeader(run *ledger.WeftRun) map[string]any {
	segment, questionID := latestSegment(run), any(nil)
	if run.Question != nil {
		questionID = run.Question.ID
	}
	action, _ := run.Action()
	return map[string]any{
		"run_id": run.ID, "ticket": run.Ticket, "project": run.Project,
		"repository_id": run.RepositoryID, "origin": run.Origin, "recorded_under": run.RecordedUnder,
		"archive_id": nullString(run.ArchiveID), "state": runState(run),
		"phase": ledger.WeftV2Phase(run.Phase), "outcome": nullString(run.Outcome),
		"failed": runFailed(run), "stopped": run.Stopped,
		"action_required": nullString(action), "landing": run.SettlementState,
		"disposition": run.Disposition, "segment": segment, "question_id": questionID,
		"created_at": run.CreatedAt, "updated_at": run.UpdatedAt, "ended_at": nullString(run.EndedAt),
	}
}

// v2Settlement is the run's landing as the host records it (§7.1).
func v2Settlement(run *ledger.WeftRun) map[string]any { return run.Settlement() }

func v2Halt(run *ledger.WeftRun) any {
	if !run.HaltStage.Valid || !run.HaltReason.Valid {
		return nil
	}
	return map[string]any{"stage": run.HaltStage.String, "reason": run.HaltReason.String, "detail": run.HaltDetail.String}
}

// runReader is what v2Run reads beyond the run: the store, or a queue
// transaction building the response it records.
type runReader interface {
	WeftAnswer(id string) (*ledger.WeftAnswer, error)
	LatestWeftQuestion(runID string) (*ledger.WeftQuestion, error)
}

// v2Run is the full run (run.json).
func v2Run(run *ledger.WeftRun, store runReader) (map[string]any, error) {
	var action, failure any
	if reason, detail := run.Action(); reason.Valid {
		options := actionOptions[reason.String]
		if options == nil {
			options = []string{}
		}
		action = map[string]any{"reason": reason.String, "detail": detail.String, "options": options}
	}
	// The run's failure is its pipeline's: a reconcile, cleanup or archive
	// segment after it has none of its own to report.
	if run.Phase == ledger.WeftPhaseEnded {
		for _, seg := range run.Segments {
			if oneOf(seg.Kind, "launch", "answer", "resume") {
				failure = nullString(seg.Failure)
			}
		}
	}
	segments := make([]map[string]any, 0, len(run.Segments))
	for _, seg := range run.Segments {
		started := seg.ClaimedAt
		if seg.StartedAt.Valid {
			started = seg.StartedAt.String
		}
		var answer any
		if seg.AnswerID.Valid {
			a, err := store.WeftAnswer(seg.AnswerID.String)
			if err != nil {
				return nil, err
			}
			answer = map[string]any{"question_id": a.QuestionID, "answer_id": a.ID}
		}
		// A segment recorded before its contract was is weft-remote/v1's.
		contract := ContractVersion
		if seg.WorkerContract.Valid {
			contract = seg.WorkerContract.String
		}
		segments = append(segments, map[string]any{
			"segment": seg.Segment, "kind": seg.Kind, "worker_contract": contract,
			"ledger_run_id": seg.LedgerRunID, "worker_run_id": nullString(seg.WorkerRunID),
			"run_dir": nullString(seg.RunDir), "answer": answer, "started_at": started,
			"ended_at": nullString(seg.EndedAt), "terminal": nullString(seg.Terminal),
			"failure": nullString(seg.Failure),
		})
	}
	stages := make([]map[string]any, 0, len(run.Stages))
	for _, stage := range run.Stages {
		stages = append(stages, v2Stage(stage))
	}
	// Liveness is the running segment's: a parked or ended run has no
	// attempt to be stalled in (§8.3).
	var liveness any
	if run.Phase == ledger.WeftPhaseRunning {
		liveness = rawJSON(run.Liveness)
	}
	var question any
	q, err := store.LatestWeftQuestion(run.ID)
	switch {
	case err == nil:
		question = v2Question(q)
	case !errors.Is(err, sql.ErrNoRows):
		return nil, err
	}
	resource := map[string]any{
		"run_id": run.ID, "ticket": run.Ticket, "project": run.Project,
		"repository_id": run.RepositoryID, "repo": run.Repo, "branch": run.Branch,
		"worktree": run.Worktree, "base": nullString(run.Base), "head": nullString(run.Head),
		"origin": run.Origin, "recorded_under": run.RecordedUnder, "entry_id": nullString(run.EntryID),
		"state": runState(run), "phase": ledger.WeftV2Phase(run.Phase), "outcome": nullString(run.Outcome),
		"failed": runFailed(run), "stopped": run.Stopped, "halt": v2Halt(run), "failure": failure,
		"action_required": action, "settlement": v2Settlement(run), "disposition": run.Disposition,
		"archive_ref": nullString(run.ArchiveRef), "supersedes": nullString(run.Supersedes),
		"superseded_by": nullString(run.SupersededBy), "revision": run.Revision,
		"created_at": run.CreatedAt, "updated_at": run.UpdatedAt, "ended_at": nullString(run.EndedAt),
		"liveness": liveness, "summary": rawJSON(run.Summary), "segments": segments, "stages": stages,
		"question": question,
	}
	// Only a finished run hands anything over, and any other carries no such
	// key (§8.5).
	if run.Handoff != nil && run.Outcome.String == "finished" {
		resource["handoff"] = run.Handoff
	}
	return resource, nil
}

// v2Stage is a stage row, which carries its verification where the worker
// reported one and no such key otherwise (§8.4). weft-remote/v1 declares none.
func v2Stage(s ledger.WeftStage) map[string]any {
	resource := stageResource(s)
	if s.Verification != nil {
		resource["verification"] = s.Verification
	}
	return resource
}

// v2Result is the result alone (run-result.json).
func v2Result(run *ledger.WeftRun) map[string]any {
	ids := []string{}
	for _, seg := range run.Segments {
		if seg.WorkerRunID.Valid {
			ids = append(ids, seg.WorkerRunID.String)
		}
	}
	return map[string]any{
		"run_id": run.ID, "ticket": run.Ticket, "state": runState(run), "outcome": nullString(run.Outcome),
		"failed": runFailed(run), "stopped": run.Stopped, "ended_at": nullString(run.EndedAt),
		"repo": run.Repo, "branch": run.Branch, "worktree": run.Worktree, "base": nullString(run.Base),
		"head": nullString(run.Head), "halt": v2Halt(run), "segments": len(run.Segments),
		"worker_run_ids": ids, "settlement": v2Settlement(run), "disposition": run.Disposition,
		"archive_ref": nullString(run.ArchiveRef), "summary": rawJSON(run.Summary),
	}
}

// v2Question is the question resource in the form it was asked (§6.5):
// questions and answers for a structured park, text for a legacy one.
func v2Question(q *ledger.WeftQuestion) map[string]any {
	var answer any
	if a := q.Answer; a != nil {
		given := map[string]any{
			"answer_id": a.ID, "submitted_at": a.SubmittedAt,
			"entry_id": nullString(a.EntryID), "consumed_segment": nullInt(a.ConsumedSegment),
		}
		if a.Answers != nil {
			given["answers"] = a.Answers
		} else {
			given["text"] = a.Text
		}
		answer = given
	}
	resource := map[string]any{
		"question_id": q.ID, "run_id": q.RunID, "ticket": q.Ticket, "segment": q.Segment,
		"stage": q.Stage, "occurrence": q.Occurrence, "attempt": q.Attempt,
		"asked_at": q.AskedAt, "state": q.State, "answer": answer,
	}
	if q.Questions != nil {
		resource["questions"] = q.Questions
	} else {
		resource["text"] = q.Text
	}
	return resource
}

func (s *Service) handleV2Runs(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	q := ledger.WeftRunQuery{
		Ticket: query.Get("ticket"), State: query.Get("state"), Origin: query.Get("origin"),
		Before: query.Get("before"), Limit: runsPage + 1,
	}
	if q.State != "" && !oneOf(q.State, "active", "blocked", "over") {
		s.v2Error(w, http.StatusBadRequest, "malformed", "state must be active, blocked or over")
		return
	}
	switch q.Origin {
	case "", ledger.WeftOriginHosted, ledger.WeftOriginArchive:
	default:
		s.v2Error(w, http.StatusBadRequest, "malformed", "origin must be hosted or archive")
		return
	}
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	if q.Before != "" {
		if _, err := s.store.GetWeftRun(q.Before); err != nil {
			s.v2Error(w, http.StatusBadRequest, "malformed", "before names "+q.Before+", which is not a run on host "+s.hostID)
			return
		}
	}
	runs, err := s.store.QueryWeftRuns(q)
	if err != nil {
		s.v2Internal(w, err)
		return
	}
	var next any
	if len(runs) > runsPage {
		runs = runs[:runsPage]
		next = runs[runsPage-1].ID
	}
	items := make([]map[string]any, 0, len(runs))
	for _, run := range runs {
		items = append(items, v2RunHeader(run))
	}
	asOf, err := s.store.WeftAsOf()
	if err != nil {
		s.v2Internal(w, err)
		return
	}
	s.read(w, asOf, map[string]any{"runs": items, "page": map[string]any{"next_before": next}})
}

func (s *Service) handleV2RunPath(w http.ResponseWriter, rest string) {
	runID, sub, _ := strings.Cut(rest, "/")
	if sub != "" && sub != "result" {
		s.v2Error(w, http.StatusNotFound, "malformed", "GET /v2/runs/"+rest+" is not a weft-service/v2 route on host "+s.hostID)
		return
	}
	if !validProtocolID(runID) {
		s.v2Error(w, http.StatusNotFound, "run_not_found", runID+" is not a run on host "+s.hostID)
		return
	}
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	run, err := s.store.GetWeftRun(runID)
	if err != nil {
		s.v2Error(w, http.StatusNotFound, "run_not_found", runID+" is not a run on host "+s.hostID)
		return
	}
	asOf, err := s.store.WeftAsOf()
	if err != nil {
		s.v2Internal(w, err)
		return
	}
	if sub == "result" {
		if run.Phase != ledger.WeftPhaseEnded {
			s.v2Error(w, http.StatusConflict, "run_not_over", runID+" is not over")
			return
		}
		s.read(w, asOf, map[string]any{"result": v2Result(run)})
		return
	}
	resource, err := v2Run(run, s.store)
	if err != nil {
		s.v2Internal(w, err)
		return
	}
	s.read(w, asOf, map[string]any{"run": resource})
}

func (s *Service) handleV2Questions(w http.ResponseWriter) {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	questions, err := s.store.PendingWeftQuestions()
	if err != nil {
		s.v2Internal(w, err)
		return
	}
	items := make([]map[string]any, 0, len(questions))
	for _, q := range questions {
		items = append(items, v2Question(q))
	}
	asOf, err := s.store.WeftAsOf()
	if err != nil {
		s.v2Internal(w, err)
		return
	}
	s.read(w, asOf, map[string]any{"questions": items})
}

func (s *Service) handleV2Question(w http.ResponseWriter, id string) {
	if !validProtocolID(id) {
		s.v2Error(w, http.StatusNotFound, "question_not_found", id+" is not a question on host "+s.hostID)
		return
	}
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	q, err := s.store.WeftQuestion(id)
	if err != nil {
		s.v2Error(w, http.StatusNotFound, "question_not_found", id+" is not a question on host "+s.hostID)
		return
	}
	asOf, err := s.store.WeftAsOf()
	if err != nil {
		s.v2Internal(w, err)
		return
	}
	s.read(w, asOf, map[string]any{"question": v2Question(q)})
}
