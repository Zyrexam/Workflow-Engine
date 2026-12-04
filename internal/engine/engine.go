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

type StepFunc func(ctx context.Context) error

type StepOutput = any

type StepInput struct {
	RunID    int64
	Workflow string
	StepName string
	Index    int
	Attempt  int
	Previous StepOutput
	Outputs  []StepOutput
	Store    RunStore
	Log      *slog.Logger
	Emit     func(Event)
}

type StepFnWithOutput func(ctx context.Context, in StepInput) (StepOutput, error)

type Step struct {
	Name         string
	Fn           StepFunc         // simple step (no output); used if FnWithOutput is nil
	FnWithOutput StepFnWithOutput // optional richer step
	Timeout      time.Duration    // 0 = no per-step deadline
	MaxAttempts  int              // 0 = inherit Worker.Retry policy
	Compensate   StepFunc
	OutputSchema func(StepOutput) error
}

type Workflow struct {
	Name    string
	Steps   []Step
	Timeout time.Duration
	Version string
}

type Registry struct {
	mu        sync.RWMutex
	workflows map[string]Workflow
}

func NewRegistry() *Registry {
	return &Registry{workflows: make(map[string]Workflow)}
}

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

type Worker struct {
	Store              RunStore
	Reg                *Registry
	Log                *slog.Logger
	Retry              *RetryPolicy  // nil = DefaultRetryPolicy()
	RunTimeout         time.Duration // 0 = no overall run deadline
	OnEvent            func(Event)
	Owner              string
	Force              bool
	heartbeatInterval  time.Duration
	heartbeatMaxErrors int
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

func (w *Worker) startLeaseHeartbeat(ctx context.Context, runID int64, token string, cancel context.CancelFunc) func() {
	done := make(chan struct{})
	interval := w.heartbeatInterval
	if interval <= 0 {
		interval = 10 * time.Second
	}
	maxErrors := w.heartbeatMaxErrors
	if maxErrors <= 0 {
		maxErrors = 3
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		consecutiveErrors := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case <-ticker.C:
				renewed, err := w.Store.RenewLease(runID, token, 30)
				if err != nil {
					consecutiveErrors++
					w.log().Error("lease renewal failed", "run", runID, "error", err)
					if consecutiveErrors >= maxErrors {
						cancel()
					}
				} else if !renewed {
					w.log().Warn("lease no longer owned", "run", runID)
					cancel()
				} else {
					consecutiveErrors = 0
				}
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() { close(done) })
	}
}

func (w *Worker) emit(e Event) {
	if e.Time.IsZero() {
		e.Time = time.Now()
	}
	if w.Store != nil {
		errStr := e.ErrString
		if e.Err != nil {
			errStr = e.Err.Error()
		}
		_ = w.Store.RecordEvent(e.RunID, string(e.Kind), e.Workflow, e.Step, e.StepIndex, e.Attempt, e.MaxAttempts, e.Duration.Nanoseconds(), e.Backoff.Nanoseconds(), errStr)
	}
	if w.OnEvent != nil {
		w.OnEvent(e)
	}
}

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
	runID, err := w.Store.CreateRun(wf.Name, stepNames, wf.Version, wf.Snapshot())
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
	ctx, cancelLease := context.WithCancel(ctx)
	defer cancelLease()
	stopHeartbeat := w.startLeaseHeartbeat(ctx, runID, token, cancelLease)
	defer stopHeartbeat()

	if err := w.Store.SetRunStatus(runID, store.RunStatusRunning, token); err != nil {
		return runID, err
	}
	log.Info("run started", "run", runID, "workflow", name, "steps", len(wf.Steps))
	w.emit(Event{Kind: EventRunStarted, RunID: runID, Workflow: name})

	if err := w.runSteps(ctx, log, runID, name, wf.Steps, make([]int, len(wf.Steps)), 0, nil, token); err != nil {
		return runID, err
	}
	if err := w.Store.SetRunStatus(runID, store.RunStatusCompleted, token); err != nil {
		return runID, err
	}
	log.Info("run completed", "run", runID, "workflow", name)
	w.emit(Event{Kind: EventRunCompleted, RunID: runID, Workflow: name})
	return runID, nil
}

func (w *Worker) runSteps(ctx context.Context, log *slog.Logger, runID int64, workflowName string, steps []Step, attemptsBase []int, indexBase int, outputs []StepOutput, leaseToken string) error {
	base := w.policy()
	acc := outputs
	for i, st := range steps {
		runIndex := indexBase + i
		attempts := attemptsBase[i]
		pol := base.forStep(st)

		for {
			attempts++
			if err := w.Store.SetStepProgress(runID, runIndex, store.StepStatusRunning, attempts, "", leaseToken); err != nil {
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
				Store:    w.Store,
				Log:      log,
				Emit:     w.emit,
			}
			if len(acc) > 0 {
				in.Previous = acc[len(acc)-1]
			}

			start := time.Now()
			out, stepErr := w.invokeStep(stepCtx, st, in)
			cancel()
			dur := time.Since(start)
			if stepErr == nil {
				if err := ctx.Err(); err != nil {
					stepErr = err
				}
			}

			if stepErr == nil {
				raw, merr := marshalOutput(out)
				if merr != nil {
					return w.failStep(ctx, log, runID, workflowName, runIndex, st.Name, attempts, dur, store.DLQOutput, merr, steps, leaseToken)
				}
				if st.OutputSchema != nil {
					if serr := st.OutputSchema(out); serr != nil {
						return w.failStep(ctx, log, runID, workflowName, runIndex, st.Name, attempts, dur, store.DLQOutput, Permanent(fmt.Errorf("output schema validation failed: %w", serr)), steps, leaseToken)
					}
				}
				if err := w.Store.CompleteStep(runID, runIndex, attempts, raw, leaseToken); err != nil {
					return err
				}
				for len(acc) < runIndex {
					acc = append(acc, nil)
				}
				acc = append(acc, parseOutput(raw))
				log.Info("step succeeded", "run", runID, "step", st.Name, "index", runIndex, "attempt", attempts, "duration_ms", dur.Milliseconds())
				w.emit(Event{Kind: EventStepSucceeded, RunID: runID, Workflow: workflowName, Step: st.Name, StepIndex: runIndex, Attempt: attempts, MaxAttempts: pol.MaxAttempts, Duration: dur})
				break
			}

			if err := w.Store.SetStepProgress(runID, runIndex, store.StepStatusRunning, attempts, stepErr.Error(), leaseToken); err != nil {
				return err
			}
			retryable := pol.IsRetryable(stepErr)
			if !retryable || attempts >= pol.MaxAttempts || ctx.Err() != nil {
				reason := store.DLQExhausted
				if !retryable {
					reason = store.DLQNonRetryable
				} else if ctx.Err() != nil {
					reason = store.DLQCanceled
				}
				return w.failStep(ctx, log, runID, workflowName, runIndex, st.Name, attempts, dur, reason, stepErr, steps, leaseToken)
			}
			backoff := pol.Backoff(attempts)
			log.Warn("step failed; retrying", "run", runID, "step", st.Name, "index", runIndex, "attempt", attempts, "max_attempts", pol.MaxAttempts, "backoff_ms", backoff.Milliseconds(), "error", stepErr)
			w.emit(Event{Kind: EventStepRetry, RunID: runID, Workflow: workflowName, Step: st.Name, StepIndex: runIndex, Attempt: attempts, MaxAttempts: pol.MaxAttempts, Duration: dur, Err: stepErr, Backoff: backoff})
			if sleepErr := pol.Sleep(ctx, backoff); sleepErr != nil {
				return w.failStep(ctx, log, runID, workflowName, runIndex, st.Name, attempts, dur, store.DLQBackoff, fmt.Errorf("backoff canceled: %w", sleepErr), steps, leaseToken)
			}
		}
	}
	return nil
}

func (w *Worker) invokeStep(ctx context.Context, st Step, in StepInput) (out StepOutput, err error) {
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

func (w *Worker) failStep(ctx context.Context, log *slog.Logger, runID int64, workflowName string, stepIndex int, stepName string, attempts int, dur time.Duration, reason string, stepErr error, steps []Step, leaseToken string) error {
	stepSt := terminalStepStatus(ctx, stepErr)
	if err := w.Store.SetStepProgress(runID, stepIndex, store.StepStatusFailed, attempts, stepErr.Error(), leaseToken); err != nil {
		return err
	}
	if err := w.Store.SetStepStatus(runID, stepIndex, stepSt, leaseToken); err != nil {
		return err
	}
	_ = w.Store.SetRunError(runID, fmt.Sprintf("step %d %q: %s", stepIndex, stepName, stepErr.Error()), leaseToken)
	if err := w.Store.SetRunStatus(runID, terminalRunStatus(stepSt), leaseToken); err != nil {
		return err
	}
	_ = w.Store.RecordDeadLetter(runID, workflowName, stepName, stepIndex, attempts, reason, stepErr.Error())
	log.Error("step failed; run failed", "run", runID, "step", stepName, "index", stepIndex, "attempts", attempts, "duration_ms", dur.Milliseconds(), "error", stepErr)
	w.emit(Event{Kind: EventStepFailed, RunID: runID, Workflow: workflowName, Step: stepName, StepIndex: stepIndex, Attempt: attempts, Duration: dur, Err: stepErr})
	w.emit(Event{Kind: EventRunFailed, RunID: runID, Workflow: workflowName, Err: stepErr})
	compErr := w.compensate(ctx, runID, workflowName, steps, stepIndex)
	err := fmt.Errorf("%w: step %d %q: %w", ErrStepFailed, stepIndex, stepName, stepErr)
	if compErr != nil {
		return errors.Join(err, compErr)
	}
	return err
}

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

func (w Workflow) Snapshot() string {
	type stepSnap struct {
		Name        string        `json:"name"`
		Timeout     time.Duration `json:"timeout_ns,omitempty"`
		MaxAttempts int           `json:"max_attempts,omitempty"`
	}
	type wfSnap struct {
		Name    string     `json:"name"`
		Version string     `json:"version,omitempty"`
		Steps   []stepSnap `json:"steps"`
	}
	snap := wfSnap{Name: w.Name, Version: w.Version, Steps: make([]stepSnap, len(w.Steps))}
	for i, st := range w.Steps {
		snap.Steps[i] = stepSnap{Name: st.Name, Timeout: st.Timeout, MaxAttempts: st.MaxAttempts}
	}
	b, _ := json.Marshal(snap)
	return string(b)
}

func withRunTimeoutRemaining(ctx context.Context, workerTimeout, workflowTimeout time.Duration, startedAt string, now time.Time) (context.Context, context.CancelFunc) {
	budget := workerTimeout
	if workflowTimeout > 0 && (budget == 0 || workflowTimeout < budget) {
		budget = workflowTimeout
	}
	if budget <= 0 {
		return ctx, func() {}
	}
	remaining := budget
	if started, err := time.Parse("2006-01-02 15:04:05", startedAt); err == nil {
		if elapsed := now.UTC().Sub(started.UTC()); elapsed > 0 {
			remaining = budget - elapsed
		}
		if remaining < 0 {
			remaining = 0
		}
	}
	return context.WithTimeout(ctx, remaining)
}

func (w *Worker) compensate(ctx context.Context, runID int64, workflowName string, steps []Step, failedIndex int) error {
	compCtx := context.WithoutCancel(ctx)
	var errs []error
	compensated := false
	for i := failedIndex - 1; i >= 0; i-- {
		st := steps[i]
		if st.Compensate == nil {
			continue
		}
		run, err := w.Store.GetRun(runID)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if i >= len(run.Steps) || run.Steps[i].Status != store.StepStatusCompleted {
			continue
		}
		if err := st.Compensate(compCtx); err != nil {
			errs = append(errs, fmt.Errorf("%w: step %d %q: %w", ErrCompensation, i, st.Name, err))
			w.emit(Event{Kind: EventStepFailed, RunID: runID, Workflow: workflowName, Step: st.Name, StepIndex: i, Err: err})
			continue
		}
		if err := w.Store.SetStepStatus(runID, i, store.StepStatusCompensated); err != nil {
			errs = append(errs, err)
			continue
		}
		compensated = true
		w.emit(Event{Kind: EventStepSucceeded, RunID: runID, Workflow: workflowName, Step: st.Name, StepIndex: i})
	}
	if len(errs) == 0 {
		if compensated {
			if err := w.Store.SetRunStatus(runID, store.RunStatusCompensated); err != nil {
				return err
			}
		}
		return nil
	}
	_ = w.Store.SetRunStatus(runID, store.RunStatusFailed)
	return errors.Join(errs...)
}

func terminalStepStatus(ctx context.Context, err error) store.StepStatus {
	if errors.Is(err, context.Canceled) || (ctx != nil && ctx.Err() == context.Canceled) {
		return store.StepStatusCancelled
	}
	if errors.Is(err, context.DeadlineExceeded) || (ctx != nil && ctx.Err() == context.DeadlineExceeded) {
		return store.StepStatusTimedOut
	}
	return store.StepStatusFailed
}

func terminalRunStatus(step store.StepStatus) store.RunStatus {
	switch step {
	case store.StepStatusCancelled:
		return store.RunStatusCancelled
	case store.StepStatusTimedOut:
		return store.RunStatusTimedOut
	default:
		return store.RunStatusFailed
	}
}

type WorkerOption func(*Worker)

func NewWorker(s *store.Store, reg *Registry, opts ...WorkerOption) *Worker {
	w := &Worker{Store: s, Reg: reg}
	for _, opt := range opts {
		opt(w)
	}
	return w
}

func WithRetry(p *RetryPolicy) WorkerOption       { return func(w *Worker) { w.Retry = p } }
func WithRunTimeout(d time.Duration) WorkerOption { return func(w *Worker) { w.RunTimeout = d } }
func WithLogger(l *slog.Logger) WorkerOption      { return func(w *Worker) { w.Log = l } }
func WithOnEvent(fn func(Event)) WorkerOption     { return func(w *Worker) { w.OnEvent = fn } }
func WithOwner(owner string) WorkerOption         { return func(w *Worker) { w.Owner = owner } }
func WithForce(f bool) WorkerOption               { return func(w *Worker) { w.Force = f } }
