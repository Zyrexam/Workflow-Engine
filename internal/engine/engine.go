// Package engine runs durable, resumable workflows against a store.
//
// A Workflow is an ordered list of Steps. A Worker persists every run and
// step transition to the store, retries failing steps with exponential
// backoff + jitter, applies per-step and per-workflow timeouts plus an
// optional overall run deadline, recovers stale leases, and can resume
// incomplete runs after a crash from persisted state alone.
//
// Steps must be idempotent: a step interrupted mid-execution (process kill,
// timeout, cancellation) or failed retryably is re-run in full on retry and
// on resume. Only steps recorded "completed" in the store are skipped.
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/Zyrexam/Workflow-Engine/internal/store"
)

// StepFunc is a step with no explicit output. ctx carries cancellation
// (per-step timeout, run deadline, external shutdown). Return nil on success;
// return an error implementing Retryable() bool / see Permanent to control
// retry classification.
type StepFunc func(ctx context.Context) error

// StepOutput is data a step can emit. It must be JSON-serializable to be
// durable across crash recovery. Outputs are passed to later steps (see
// StepInput) and persisted on the step row.
type StepOutput = any

// StepInput is passed to a StepFnWithOutput step.
type StepInput struct {
	RunID    int64        // persisted run id
	Workflow string       // workflow name
	StepName string       // this step's name
	Index    int          // absolute 0-based index in the workflow
	Attempt  int          // 1-based attempt number for this step (cumulative across resumes)
	Previous StepOutput   // output of the immediately preceding completed step, nil if none
	Outputs  []StepOutput // outputs of all previously completed steps, in order
}

// StepFnWithOutput is a step that emits a StepOutput for later steps.
// Returning (nil, err) with err nil-output is fine; a non-nil error follows
// normal retry/permanent classification. A non-JSON-serializable output is a
// permanent error.
type StepFnWithOutput func(ctx context.Context, in StepInput) (StepOutput, error)

// Step is one named unit of work.
type Step struct {
	Name         string
	Fn           StepFunc         // simple step (no output); used if FnWithOutput is nil
	FnWithOutput StepFnWithOutput // optional richer step
	Timeout      time.Duration    // 0 = no per-step deadline
	MaxAttempts  int              // 0 = inherit Worker.Retry policy
}

// Workflow is an ordered list of steps.
type Workflow struct {
	Name    string
	Steps   []Step
	Timeout time.Duration // 0 = no per-workflow deadline (falls back to Worker.RunTimeout)
}

// Registry holds named workflows; safe for concurrent use.
type Registry struct {
	mu        sync.RWMutex
	workflows map[string]Workflow
}

func NewRegistry() *Registry {
	return &Registry{workflows: make(map[string]Workflow)}
}

// Register adds a workflow. Errors on empty name, no steps, unnamed step,
// duplicate step name, nil step function, or duplicate workflow name.
func (r *Registry) Register(w Workflow) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if w.Name == "" {
		return fmt.Errorf("workflow name is required")
	}
	if len(w.Steps) == 0 {
		return fmt.Errorf("workflow %q has no steps", w.Name)
	}
	seen := make(map[string]bool, len(w.Steps))
	for _, st := range w.Steps {
		if st.Name == "" {
			return fmt.Errorf("workflow %q has a step with no name", w.Name)
		}
		if st.Fn == nil && st.FnWithOutput == nil {
			return fmt.Errorf("workflow %q step %q has no function", w.Name, st.Name)
		}
		if seen[st.Name] {
			return fmt.Errorf("workflow %q has duplicate step name %q", w.Name, st.Name)
		}
		seen[st.Name] = true
	}
	if _, exists := r.workflows[w.Name]; exists {
		return fmt.Errorf("workflow %q already registered", w.Name)
	}
	r.workflows[w.Name] = w
	return nil
}

func (r *Registry) Get(name string) (Workflow, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	w, ok := r.workflows[name]
	return w, ok
}

func (r *Registry) List() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.workflows))
	for name := range r.workflows {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Worker executes workflows against a store.
type Worker struct {
	Store      *store.Store
	Reg        *Registry
	Log        *slog.Logger  // nil = slog.Default()
	Retry      *RetryPolicy  // nil = DefaultRetryPolicy()
	RunTimeout time.Duration // 0 = no overall run deadline
	OnEvent    func(Event)   // optional observability hook
	Owner      string        // lease owner identity; default "worker-<pid>"
}

func (w *Worker) validate() error {
	if w.Store == nil {
		return errors.New("engine: worker has no store")
	}
	if w.Reg == nil {
		return errors.New("engine: worker has no registry")
	}
	return nil
}

func (w *Worker) policy() *RetryPolicy {
	p := w.Retry
	if p == nil {
		p = &RetryPolicy{}
	}
	return p.withDefaults()
}

func (w *Worker) log() *slog.Logger {
	if w.Log == nil {
		return slog.Default()
	}
	return w.Log
}

func (w *Worker) owner() string {
	if w.Owner != "" {
		return w.Owner
	}
	return fmt.Sprintf("worker-%d", os.Getpid())
}

func (w *Worker) emit(e Event) {
	if e.Time.IsZero() {
		e.Time = time.Now()
	}
	if w.OnEvent != nil {
		w.OnEvent(e)
	}
}

// Execute starts a fresh run of the named workflow and drives every step
// through the retry policy. The run's overall deadline is
// min(ctx deadline, RunTimeout, workflow.Timeout). Returns the persisted
// runID even on error so callers can inspect/resume it.
func (w *Worker) Execute(ctx context.Context, name string) (int64, error) {
	if err := w.validate(); err != nil {
		return 0, err
	}
	log := w.log()

	wf, ok := w.Reg.Get(name)
	if !ok {
		return 0, fmt.Errorf("%w: %q (registered: %v)", ErrWorkflowNotFound, name, w.Reg.List())
	}

	ctx, cancelRun := withRunTimeout(ctx, w.RunTimeout, wf.Timeout)
	defer cancelRun()

	stepNames := make([]string, len(wf.Steps))
	for i, st := range wf.Steps {
		stepNames[i] = st.Name
	}
	runID, err := w.Store.CreateRun(wf.Name, stepNames)
	if err != nil {
		return 0, err
	}

	token, ok, err := w.Store.AcquireLease(runID, w.owner())
	if err != nil {
		return runID, fmt.Errorf("acquire lease: %w", err)
	}
	if !ok {
		return runID, fmt.Errorf("%w: could not acquire run lease for run %d", ErrRunNotResumable, runID)
	}
	defer w.Store.ReleaseLease(runID, token)

	if err := w.Store.SetRunStatus(runID, store.RunStatusRunning); err != nil {
		return runID, err
	}
	log.Info("run started", "run", runID, "workflow", name, "steps", len(wf.Steps))
	w.emit(Event{Kind: EventRunStarted, RunID: runID, Workflow: name})

	if err := w.runSteps(ctx, log, runID, name, wf.Steps, make([]int, len(wf.Steps)), 0, nil); err != nil {
		return runID, err
	}
	if err := w.Store.SetRunStatus(runID, store.RunStatusCompleted); err != nil {
		return runID, err
	}
	log.Info("run completed", "run", runID, "workflow", name)
	w.emit(Event{Kind: EventRunCompleted, RunID: runID, Workflow: name})
	return runID, nil
}

// runSteps drives steps in order. attemptsBase[i] is attempts already
// recorded for steps[i]; indexBase is the absolute index of steps[0].
// outputs seeds the outputs slice (results of already-completed steps).
// Every attempt transition is persisted. First failure that is not retryable
// or exhausts attempts fails the run.
func (w *Worker) runSteps(ctx context.Context, log *slog.Logger, runID int64, workflowName string, steps []Step, attemptsBase []int, indexBase int, outputs []StepOutput) error {
	base := w.policy()
	// outputs accumulates outputs of completed steps; absolute index runIndex
	// corresponds to outputs[runIndex] once filled.
	acc := outputs
	for i, st := range steps {
		runIndex := indexBase + i
		attempts := attemptsBase[i]
		pol := base.forStep(st)

		for {
			attempts++
			if err := w.Store.SetStepProgress(runID, runIndex, store.StepStatusRunning, attempts, ""); err != nil {
				return err
			}
			log.Info("step started", "run", runID, "step", st.Name, "index", runIndex, "attempt", attempts, "max_attempts", pol.MaxAttempts)
			w.emit(Event{Kind: EventStepStarted, RunID: runID, Workflow: workflowName, Step: st.Name, StepIndex: runIndex, Attempt: attempts, MaxAttempts: pol.MaxAttempts})

			stepCtx := ctx
			cancel := context.CancelFunc(func() {})
			if st.Timeout > 0 {
				stepCtx, cancel = context.WithTimeout(ctx, st.Timeout)
			}

			in := StepInput{
				RunID:    runID,
				Workflow: workflowName,
				StepName: st.Name,
				Index:    runIndex,
				Attempt:  attempts,
				Outputs:  append([]StepOutput(nil), acc...),
			}
			if len(acc) > 0 {
				in.Previous = acc[len(acc)-1]
			}

			start := time.Now()
			out, stepErr := w.invokeStep(stepCtx, st, in)
			cancel() // release per-step timer promptly (not deferred in a loop)
			dur := time.Since(start)

			if stepErr == nil {
				// output must be durable for cross-step + resume use
				raw, merr := marshalOutput(out)
				if merr != nil {
					return w.failStep(log, runID, workflowName, runIndex, st.Name, attempts, dur, merr)
				}
				if err := w.Store.SetStepProgress(runID, runIndex, store.StepStatusCompleted, attempts, ""); err != nil {
					return err
				}
				if err := w.Store.SetStepOutput(runID, runIndex, raw); err != nil {
					return err
				}
				// extend acc to hold output at absolute index runIndex
				for len(acc) < runIndex {
					acc = append(acc, nil)
				}
				acc = append(acc, parseOutput(raw))
				log.Info("step succeeded", "run", runID, "step", st.Name, "index", runIndex, "attempt", attempts, "duration_ms", dur.Milliseconds())
				w.emit(Event{Kind: EventStepSucceeded, RunID: runID, Workflow: workflowName, Step: st.Name, StepIndex: runIndex, Attempt: attempts, MaxAttempts: pol.MaxAttempts, Duration: dur})
				break
			}

			// record failed attempt (still "running" while retrying; final -> failed)
			if err := w.Store.SetStepProgress(runID, runIndex, store.StepStatusRunning, attempts, stepErr.Error()); err != nil {
				return err
			}
			retryable := pol.IsRetryable(stepErr)
			if !retryable || attempts >= pol.MaxAttempts || ctx.Err() != nil {
				return w.failStep(log, runID, workflowName, runIndex, st.Name, attempts, dur, stepErr)
			}
			backoff := pol.Backoff(attempts)
			log.Warn("step failed; retrying", "run", runID, "step", st.Name, "index", runIndex, "attempt", attempts, "max_attempts", pol.MaxAttempts, "backoff_ms", backoff.Milliseconds(), "error", stepErr)
			w.emit(Event{Kind: EventStepRetry, RunID: runID, Workflow: workflowName, Step: st.Name, StepIndex: runIndex, Attempt: attempts, MaxAttempts: pol.MaxAttempts, Duration: dur, Err: stepErr, Backoff: backoff})
			if sleepErr := pol.Sleep(ctx, backoff); sleepErr != nil {
				return w.failStep(log, runID, workflowName, runIndex, st.Name, attempts, dur, fmt.Errorf("backoff canceled: %w", sleepErr))
			}
		}
	}
	return nil
}

func (w *Worker) invokeStep(ctx context.Context, st Step, in StepInput) (out StepOutput, err error) {
	// A step that panics must not crash the worker or corrupt persisted
	// state; convert to a (retryable) error. cancel() in the caller still runs.
	defer func() {
		if r := recover(); r != nil {
			out = nil
			err = fmt.Errorf("step panic: %v", r)
		}
	}()
	if st.FnWithOutput != nil {
		return st.FnWithOutput(ctx, in)
	}
	if err := st.Fn(ctx); err != nil {
		return nil, err
	}
	return nil, nil
}

func (w *Worker) failStep(log *slog.Logger, runID int64, workflowName string, stepIndex int, stepName string, attempts int, dur time.Duration, stepErr error) error {
	// persist failure; these writes use the store independently of ctx so a
	// canceled run still records terminal state.
	if err := w.Store.SetStepProgress(runID, stepIndex, store.StepStatusFailed, attempts, stepErr.Error()); err != nil {
		return err
	}
	if err := w.Store.SetRunStatus(runID, store.RunStatusFailed); err != nil {
		return err
	}
	_ = w.Store.SetRunError(runID, fmt.Sprintf("step %d %q: %s", stepIndex, stepName, stepErr.Error()))
	log.Error("step failed; run failed", "run", runID, "step", stepName, "index", stepIndex, "attempts", attempts, "duration_ms", dur.Milliseconds(), "error", stepErr)
	w.emit(Event{Kind: EventStepFailed, RunID: runID, Workflow: workflowName, Step: stepName, StepIndex: stepIndex, Attempt: attempts, Duration: dur, Err: stepErr})
	w.emit(Event{Kind: EventRunFailed, RunID: runID, Workflow: workflowName, Err: stepErr})
	return fmt.Errorf("%w: step %d %q: %w", ErrStepFailed, stepIndex, stepName, stepErr)
}

// withRunTimeout applies the tightest of worker and workflow timeouts.
func withRunTimeout(ctx context.Context, workerTimeout, workflowTimeout time.Duration) (context.Context, context.CancelFunc) {
	runTimeout := workerTimeout
	if workflowTimeout > 0 && (runTimeout == 0 || workflowTimeout < runTimeout) {
		runTimeout = workflowTimeout
	}
	if runTimeout > 0 {
		return context.WithTimeout(ctx, runTimeout)
	}
	return ctx, func() {}
}

func marshalOutput(out StepOutput) (string, error) {
	if out == nil {
		return "", nil
	}
	b, err := json.Marshal(out)
	if err != nil {
		return "", Permanent(fmt.Errorf("step output is not JSON-serializable: %w", err))
	}
	return string(b), nil
}
