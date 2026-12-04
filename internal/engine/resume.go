package engine

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Zyrexam/Workflow-Engine/internal/store"
)

func (w *Worker) Resume(ctx context.Context, runID int64) (int64, error) {
	if err := w.validate(); err != nil {
		return 0, err
	}
	log := w.log()

	run, err := w.Store.GetRun(runID)
	if err != nil {
		return 0, err
	}
	if run.Status == store.RunStatusCompleted {
		return runID, ErrRunCompleted
	}
	switch run.Status {
	case store.RunStatusPending, store.RunStatusRunning, store.RunStatusFailed, store.RunStatusCancelled, store.RunStatusTimedOut:
	default:
		return runID, fmt.Errorf("%w: run %d status %q", ErrRunNotResumable, runID, run.Status)
	}

	wf, ok := w.Reg.Get(run.Workflow)
	if !ok {
		return runID, fmt.Errorf("%w: workflow %q of run %d is no longer registered (registered: %v)",
			ErrWorkflowNotFound, run.Workflow, runID, w.Reg.List())
	}
	if !w.Force && run.WorkflowVersion != "" && wf.Version != "" && wf.Version != run.WorkflowVersion {
		return runID, fmt.Errorf("%w: workflow %q version %q registered, %q recorded for run %d", ErrWorkflowVersion, run.Workflow, wf.Version, run.WorkflowVersion, runID)
	}
	if len(wf.Steps) != len(run.Steps) {
		return runID, fmt.Errorf("%w: workflow %q has %d steps registered, %d recorded for run %d",
			ErrWorkflowChanged, run.Workflow, len(wf.Steps), len(run.Steps), runID)
	}
	if !w.Force && run.Definition != "" && run.Definition != wf.Snapshot() {
		return runID, fmt.Errorf("%w: workflow %q registered definition differs from snapshot recorded for run %d", ErrWorkflowChanged, run.Workflow, runID)
	}
	for i := range wf.Steps {
		if wf.Steps[i].Name != run.Steps[i].Name {
			return runID, fmt.Errorf("%w: workflow %q step %d is %q registered, %q recorded for run %d",
				ErrWorkflowChanged, run.Workflow, i, wf.Steps[i].Name, run.Steps[i].Name, runID)
		}
	}

	ctx, cancelRun := withRunTimeoutRemaining(ctx, w.RunTimeout, wf.Timeout, run.StartedAt, time.Now())
	defer cancelRun()

	log.Info("resume started", "run", runID, "workflow", run.Workflow, "run_status", run.Status)
	token := fmt.Sprintf("resume-%d-%s-%s", runID, w.owner(), claimToken())
	claimed, err := w.Store.ClaimRunForResume(runID, w.owner(), token)
	if err != nil {
		return runID, err
	}
	if !claimed {
		fresh, gerr := w.Store.GetRun(runID)
		if gerr != nil {
			return runID, gerr
		}
		if fresh.Status == store.RunStatusCompleted {
			return runID, ErrRunCompleted
		}
		return runID, fmt.Errorf("%w: run %d not claimed (status %q)", ErrRunNotResumable, runID, fresh.Status)
	}
	defer w.Store.ReleaseLease(runID, token)
	ctx, cancelLease := context.WithCancel(ctx)
	defer cancelLease()
	stopHeartbeat := w.startLeaseHeartbeat(ctx, runID, token, cancelLease)
	defer stopHeartbeat()
	w.emit(Event{Kind: EventRunResumed, RunID: runID, Workflow: run.Workflow})

	start := len(run.Steps)
	for i, st := range run.Steps {
		if st.Status != store.StepStatusCompleted {
			start = i
			break
		}
	}

	outputs := make([]StepOutput, 0, len(run.Steps))
	for i := 0; i < start; i++ {
		outputs = append(outputs, parseOutput(run.Steps[i].Output))
	}

	if start == len(run.Steps) {
		if err := w.Store.SetRunStatus(runID, store.RunStatusCompleted, token); err != nil {
			return runID, err
		}
		log.Info("run completed", "run", runID, "workflow", run.Workflow)
		w.emit(Event{Kind: EventRunCompleted, RunID: runID, Workflow: run.Workflow})
		return runID, nil
	}

	attemptsBase := make([]int, len(run.Steps))
	for i, st := range run.Steps {
		attemptsBase[i] = st.Attempts
	}
	for i := start; i < len(run.Steps); i++ {
		if err := w.Store.SetStepProgress(runID, i, store.StepStatusPending, attemptsBase[i], "", token); err != nil {
			return runID, err
		}
	}

	if err := w.runSteps(ctx, log, runID, run.Workflow, wf.Steps[start:], attemptsBase[start:], start, outputs, token); err != nil {
		return runID, err
	}
	if err := w.Store.SetRunStatus(runID, store.RunStatusCompleted, token); err != nil {
		return runID, err
	}
	log.Info("run completed", "run", runID, "workflow", run.Workflow)
	w.emit(Event{Kind: EventRunCompleted, RunID: runID, Workflow: run.Workflow})
	return runID, nil
}

func (w *Worker) ResumeAllIncomplete(ctx context.Context, limit int) (map[int64]error, error) {
	if err := w.validate(); err != nil {
		return nil, err
	}
	const page = 200
	var ids []int64
	seen := map[int64]bool{}
	for _, status := range []store.RunStatus{store.RunStatusPending, store.RunStatusRunning, store.RunStatusFailed, store.RunStatusCancelled, store.RunStatusTimedOut} {
		off := 0
		for {
			runs, err := w.Store.ListRuns(string(status), page, off)
			if err != nil {
				return nil, err
			}
			if len(runs) == 0 {
				break
			}
			for _, r := range runs {
				if !seen[r.ID] {
					seen[r.ID] = true
					ids = append(ids, r.ID)
				}
			}
			if len(runs) < page {
				break
			}
			off += len(runs)
		}
	}
	if limit > 0 && len(ids) > limit {
		ids = ids[:limit]
	}
	errs := map[int64]error{}
	for _, id := range ids {
		if _, err := w.Resume(ctx, id); err != nil {
			if ctx.Err() != nil {
				return errs, ctx.Err()
			}
			if !errors.Is(err, ErrRunCompleted) {
				errs[id] = err
			}
		}
	}
	return errs, nil
}

func parseOutput(raw string) StepOutput {
	if raw == "" {
		return nil
	}
	var v StepOutput
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		return nil
	}
	return v
}

func (w *Worker) RecoverFailed(ctx context.Context, limit int) (map[int64]error, error) {
	if err := w.validate(); err != nil {
		return nil, err
	}
	letters, err := w.Store.ListDeadLetters(limit)
	if err != nil {
		return nil, err
	}
	seen := map[int64]bool{}
	errs := map[int64]error{}
	for _, d := range letters {
		if seen[d.RunID] {
			continue
		}
		seen[d.RunID] = true
		if _, err := w.Resume(ctx, d.RunID); err != nil && !errors.Is(err, ErrRunCompleted) {
			if ctx.Err() != nil {
				return errs, ctx.Err()
			}
			errs[d.RunID] = err
		}
	}
	return errs, nil
}

func claimToken() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}
