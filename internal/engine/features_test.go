package engine

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Zyrexam/Workflow-Engine/internal/store"
)

func TestStepOutputFlowsToLaterSteps(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()

	var gotPrev StepOutput
	var gotOutputs []StepOutput
	if err := reg.Register(Workflow{
		Name: "flow",
		Steps: []Step{
			{Name: "produce", FnWithOutput: func(ctx context.Context, in StepInput) (StepOutput, error) {
				return map[string]any{"n": 41}, nil
			}},
			{Name: "middle", FnWithOutput: func(ctx context.Context, in StepInput) (StepOutput, error) {
				return "x", nil
			}},
			{Name: "consume", FnWithOutput: func(ctx context.Context, in StepInput) (StepOutput, error) {
				gotPrev = in.Previous
				gotOutputs = append([]StepOutput(nil), in.Outputs...)
				return nil, nil
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := (&Worker{Store: s, Reg: reg}).Execute(context.Background(), "flow"); err != nil {
		t.Fatal(err)
	}
	if gotPrev != "x" {
		t.Fatalf("Previous=%v want x", gotPrev)
	}
	if len(gotOutputs) != 2 {
		t.Fatalf("Outputs len=%d want 2: %v", len(gotOutputs), gotOutputs)
	}
	m, ok := gotOutputs[0].(map[string]any)
	if !ok || m["n"].(float64) != 41 {
		t.Fatalf("first output=%v", gotOutputs[0])
	}
}

func TestStepOutputPersisted(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	if err := reg.Register(Workflow{
		Name:  "p",
		Steps: []Step{{Name: "s", FnWithOutput: func(ctx context.Context, in StepInput) (StepOutput, error) { return []int{1, 2, 3}, nil }}},
	}); err != nil {
		t.Fatal(err)
	}
	id, err := (&Worker{Store: s, Reg: reg}).Execute(context.Background(), "p")
	if err != nil {
		t.Fatal(err)
	}
	r, _ := s.GetRun(id)
	if r.Steps[0].Output != "[1,2,3]" {
		t.Fatalf("output=%q", r.Steps[0].Output)
	}
}

func TestOutputPersistedRestoredOnResume(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()

	var restored StepOutput
	if err := reg.Register(Workflow{
		Name: "r",
		Steps: []Step{
			{Name: "a", Fn: func(ctx context.Context) error { return nil }},
			{Name: "b", FnWithOutput: func(ctx context.Context, in StepInput) (StepOutput, error) {
				restored = in.Previous
				return nil, nil
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}

	id, _ := s.CreateRun("r", []string{"a", "b"})
	s.SetStepProgress(id, 0, store.StepStatusCompleted, 1, "")
	s.SetStepOutput(id, 0, `{"key":"value"}`)
	s.SetStepProgress(id, 1, store.StepStatusPending, 0, "")

	if _, err := (&Worker{Store: s, Reg: reg}).Resume(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	m, ok := restored.(map[string]any)
	if !ok || m["key"] != "value" {
		t.Fatalf("restored output=%v", restored)
	}
}

func TestNonSerializableOutputIsPermanent(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	if err := reg.Register(Workflow{
		Name:  "bad",
		Steps: []Step{{Name: "s", FnWithOutput: func(ctx context.Context, in StepInput) (StepOutput, error) { return func() {}, nil }}},
	}); err != nil {
		t.Fatal(err)
	}
	_, err := (&Worker{Store: s, Reg: reg}).Execute(context.Background(), "bad")
	if err == nil {
		t.Fatal("expected error for non-serializable output")
	}
	if !errors.Is(err, ErrStepFailed) {
		t.Fatalf("want ErrStepFailed, got %v", err)
	}
	r, _ := s.GetRun(1)
	if r.Steps[0].Attempts != 1 {
		t.Fatalf("attempts=%d want 1 (permanent)", r.Steps[0].Attempts)
	}
}

func TestPerStepMaxAttempts(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	calls := 0
	if err := reg.Register(Workflow{
		Name: "m",
		Steps: []Step{{
			Name:        "s",
			MaxAttempts: 1,
			Fn:          func(ctx context.Context) error { calls++; return errors.New("x") },
		}},
	}); err != nil {
		t.Fatal(err)
	}
	w := &Worker{Store: s, Reg: reg, Retry: &RetryPolicy{MaxAttempts: 5, Sleep: noopSleep}}
	if _, err := w.Execute(context.Background(), "m"); err == nil {
		t.Fatal("expected failure")
	}
	if calls != 1 {
		t.Fatalf("calls=%d want 1 (per-step MaxAttempts=1 overrides worker 5)", calls)
	}
}

func noopSleep(context.Context, time.Duration) error { return nil }

func TestPerStepMaxAttemptsOverridesLower(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	calls := 0
	if err := reg.Register(Workflow{
		Name:  "m",
		Steps: []Step{{Name: "s", MaxAttempts: 4, Fn: func(ctx context.Context) error { calls++; return errors.New("x") }}},
	}); err != nil {
		t.Fatal(err)
	}
	w := &Worker{Store: s, Reg: reg, Retry: &RetryPolicy{MaxAttempts: 1, Sleep: noopSleep}}
	if _, err := w.Execute(context.Background(), "m"); err == nil {
		t.Fatal("expected failure")
	}
	if calls != 4 {
		t.Fatalf("calls=%d want 4 (per-step MaxAttempts=4 overrides worker 1)", calls)
	}
}

func TestContextCanceledNotRetryable(t *testing.T) {
	if IsRetryable(context.Canceled) {
		t.Fatal("context.Canceled must not be retryable")
	}
	if IsRetryable(context.DeadlineExceeded) == false {
		t.Log("context.DeadlineExceeded is retryable by default")
	}
}

func TestPermanentError(t *testing.T) {
	err := Permanent(errors.New("nope"))
	if IsRetryable(err) {
		t.Fatal("Permanent error must not be retryable")
	}
	var pe *PermanentError
	if !errors.As(err, &pe) {
		t.Fatal("want *PermanentError")
	}
}

func TestErrWorkflowNotFound(t *testing.T) {
	s := openStore(t)
	_, err := (&Worker{Store: s, Reg: NewRegistry()}).Execute(context.Background(), "nope")
	if !errors.Is(err, ErrWorkflowNotFound) {
		t.Fatalf("want ErrWorkflowNotFound got %v", err)
	}
}

func TestErrStepFailedWrapping(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	sentinel := errors.New("boom-sentinel")
	reg.Register(Workflow{Name: "x", Steps: []Step{{Name: "s", Fn: func(ctx context.Context) error { return sentinel }}}})
	_, err := (&Worker{Store: s, Reg: reg, Retry: &RetryPolicy{MaxAttempts: 1, Sleep: noopSleep}}).Execute(context.Background(), "x")
	if !errors.Is(err, ErrStepFailed) {
		t.Fatalf("want ErrStepFailed got %v", err)
	}
}

func TestResumeWorkflowChanged(t *testing.T) {
	s := openStore(t)
	id, _ := s.CreateRun("wf", []string{"a", "b"})
	s.SetStepProgress(id, 0, store.StepStatusCompleted, 1, "")

	reg := NewRegistry()
	reg.Register(Workflow{Name: "wf", Steps: []Step{
		{Name: "a", Fn: func(ctx context.Context) error { return nil }},
		{Name: "RENAMED", Fn: func(ctx context.Context) error { return nil }},
	}})
	_, err := (&Worker{Store: s, Reg: reg}).Resume(context.Background(), id)
	if !errors.Is(err, ErrWorkflowChanged) {
		t.Fatalf("want ErrWorkflowChanged got %v", err)
	}

	reg2 := NewRegistry()
	reg2.Register(Workflow{Name: "wf", Steps: []Step{{Name: "a", Fn: func(ctx context.Context) error { return nil }}}})
	_, err = (&Worker{Store: s, Reg: reg2}).Resume(context.Background(), id)
	if !errors.Is(err, ErrWorkflowChanged) {
		t.Fatalf("want ErrWorkflowChanged (shape) got %v", err)
	}
}

func TestOnEvent(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	reg.Register(Workflow{Name: "e", Steps: []Step{
		{Name: "a", Fn: func(ctx context.Context) error { return nil }},
		{Name: "b", Fn: func(ctx context.Context) error { return nil }},
	}})
	var kinds []EventKind
	w := &Worker{Store: s, Reg: reg, OnEvent: func(e Event) { kinds = append(kinds, e.Kind) }}
	if _, err := w.Execute(context.Background(), "e"); err != nil {
		t.Fatal(err)
	}
	joined := ""
	for _, k := range kinds {
		joined += string(k) + ","
	}
	for _, want := range []string{"run.started", "step.started", "step.succeeded", "run.completed"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("missing event %s in %s", want, joined)
		}
	}
}

func TestResumeAllIncomplete(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	reg.Register(Workflow{Name: "wf", Steps: []Step{{Name: "a", Fn: func(ctx context.Context) error { return nil }}}})

	id1, _ := s.CreateRun("wf", []string{"a"})
	id2, _ := s.CreateRun("wf", []string{"a"})
	idDone, _ := s.CreateRun("wf", []string{"a"})
	s.SetStepProgress(idDone, 0, store.StepStatusCompleted, 1, "")
	s.SetRunStatus(idDone, store.RunStatusCompleted)
	_ = id1
	_ = id2

	w := &Worker{Store: s, Reg: reg}
	errs, err := w.ResumeAllIncomplete(context.Background(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
	for _, id := range []int64{id1, id2} {
		r, _ := s.GetRun(id)
		if r.Status != store.RunStatusCompleted {
			t.Fatalf("run %d status=%s", id, r.Status)
		}
	}
	r, _ := s.GetRun(idDone)
	if r.Status != store.RunStatusCompleted {
		t.Fatal("completed run touched")
	}
}

func TestErrStepFailedWrapsUnderlying(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	sentinel := errors.New("boom-sentinel")
	reg.Register(Workflow{Name: "x", Steps: []Step{{Name: "s", Fn: func(ctx context.Context) error { return sentinel }}}})
	_, err := (&Worker{Store: s, Reg: reg, Retry: &RetryPolicy{MaxAttempts: 1, Sleep: noopSleep}}).Execute(context.Background(), "x")
	if !errors.Is(err, sentinel) {
		t.Fatalf("underlying error not wrapped: %v", err)
	}
}

func TestStepPanicRecovered(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	reg.Register(Workflow{Name: "p", Steps: []Step{{Name: "boom", Fn: func(ctx context.Context) error { panic("kaboom") }}}})
	w := &Worker{Store: s, Reg: reg, Retry: &RetryPolicy{MaxAttempts: 1, Sleep: noopSleep}}
	id, err := w.Execute(context.Background(), "p")
	if err == nil || !strings.Contains(err.Error(), "step panic") {
		t.Fatalf("panic not converted: %v", err)
	}
	if !errors.Is(err, ErrStepFailed) {
		t.Fatalf("want ErrStepFailed got %v", err)
	}
	r, _ := s.GetRun(id)
	if r.Status != store.RunStatusFailed || r.Steps[0].Status != store.StepStatusFailed {
		t.Fatalf("state after panic: %+v", r)
	}
	if !strings.Contains(r.Steps[0].LastError, "step panic") {
		t.Fatalf("last_error=%q", r.Steps[0].LastError)
	}
}

func TestEventsPersisted(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	reg.Register(Workflow{Name: "e", Steps: []Step{
		{Name: "a", Fn: func(ctx context.Context) error { return nil }},
		{Name: "b", Fn: func(ctx context.Context) error { return nil }},
	}})
	id, err := (&Worker{Store: s, Reg: reg}).Execute(context.Background(), "e")
	if err != nil {
		t.Fatal(err)
	}
	evs, err := s.ListEvents(id)
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[string]bool{}
	for _, e := range evs {
		kinds[e.Kind] = true
	}
	for _, want := range []string{"run.started", "step.started", "step.succeeded", "run.completed"} {
		if !kinds[want] {
			t.Fatalf("missing persisted event %s; got %v", want, kinds)
		}
	}
}

func TestPropFailStepRecordsDeadLetter(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	reg.Register(Workflow{Name: "wf", Steps: []Step{{Name: "s", Fn: func(ctx context.Context) error { return errors.New("x") }}}})
	w := &Worker{Store: s, Reg: reg, Retry: &RetryPolicy{MaxAttempts: 1, Sleep: noopSleep}}
	id, err := w.Execute(context.Background(), "wf")
	if err == nil {
		t.Fatal("expected failure")
	}
	dlq, _ := s.ListDeadLettersForRun(id)
	if len(dlq) != 1 {
		t.Fatalf("dlq len=%d", len(dlq))
	}
	if dlq[0].Step != "s" || dlq[0].Attempts != 1 || dlq[0].Reason == "" {
		t.Fatalf("dlq entry=%+v", dlq[0])
	}
}

func TestRecoverFailed(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	reg.Register(Workflow{Name: "wf", Steps: []Step{{Name: "a", Fn: func(ctx context.Context) error { return nil }}}})
	id, _ := s.CreateRun("wf", []string{"a"})
	s.SetStepProgress(id, 0, store.StepStatusFailed, 1, "x")
	s.SetRunStatus(id, store.RunStatusFailed)
	s.RecordDeadLetter(id, "wf", "a", 0, 1, store.DLQExhausted, "x")
	errs, err := (&Worker{Store: s, Reg: reg}).RecoverFailed(context.Background(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(errs) != 0 {
		t.Fatalf("errs=%v", errs)
	}
	r, _ := s.GetRun(id)
	if r.Status != store.RunStatusCompleted {
		t.Fatalf("not recovered: %s", r.Status)
	}
}

func TestWorkflowVersionMismatch(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	id, _ := s.CreateRun("wf", []string{"a"}, "v1", `{"name":"wf","version":"v1","steps":[{"name":"a"}]}`)
	s.SetStepProgress(id, 0, store.StepStatusCompleted, 1, "")
	reg.Register(Workflow{Name: "wf", Version: "v2", Steps: []Step{{Name: "a", Fn: func(context.Context) error { return nil }}}})
	_, err := (&Worker{Store: s, Reg: reg}).Resume(context.Background(), id)
	if !errors.Is(err, ErrWorkflowVersion) {
		t.Fatalf("want ErrWorkflowVersion got %v", err)
	}
}

func TestWorkflowSnapshotPersisted(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	reg.Register(Workflow{Name: "wf", Version: "v1", Steps: []Step{{Name: "a", MaxAttempts: 4, Fn: func(context.Context) error { return nil }}}})
	wf, _ := reg.Get("wf")
	id, err := (&Worker{Store: s, Reg: reg}).Execute(context.Background(), "wf")
	if err != nil {
		t.Fatal(err)
	}
	r, _ := s.GetRun(id)
	if r.WorkflowVersion != "v1" {
		t.Fatalf("version=%q", r.WorkflowVersion)
	}
	if r.Definition == "" || r.Definition != wf.Snapshot() {
		t.Fatalf("definition=%q", r.Definition)
	}
}

func TestWorkflowSnapshotReplayMismatch(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	reg.Register(Workflow{Name: "wf", Steps: []Step{{Name: "a", Fn: func(context.Context) error { return nil }}}})
	id, _ := s.CreateRun("wf", []string{"a"}, "", `{"name":"wf","steps":[{"name":"a","max_attempts":9}]}`)
	s.SetStepProgress(id, 0, store.StepStatusPending, 0, "")
	_, err := (&Worker{Store: s, Reg: reg}).Resume(context.Background(), id)
	if !errors.Is(err, ErrWorkflowChanged) {
		t.Fatalf("want ErrWorkflowChanged got %v", err)
	}
}

func TestResumeRemainingDeadline(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	reg.Register(Workflow{Name: "wf", Steps: []Step{{Name: "a", Fn: func(ctx context.Context) error { return nil }}}})
	id, _ := s.CreateRun("wf", []string{"a"}, "", "")
	s.SetRunStatus(id, store.RunStatusRunning)
	old := time.Now().UTC().Add(-time.Hour).Format("2006-01-02 15:04:05")
	if err := s.SetRunStartedAt(id, old); err != nil {
		t.Fatal(err)
	}
	_, err := (&Worker{Store: s, Reg: reg, RunTimeout: time.Second}).Resume(context.Background(), id)
	if err == nil {
		t.Fatal("expected deadline failure")
	}
	r, _ := s.GetRun(id)
	if r.Status != store.RunStatusTimedOut {
		t.Fatalf("status=%s", r.Status)
	}
}

func TestSagaCompensationReverseOrder(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	var compensated []string
	var mu sync.Mutex
	record := func(name string) StepFunc {
		return func(ctx context.Context) error {
			mu.Lock()
			compensated = append(compensated, name)
			mu.Unlock()
			return nil
		}
	}
	reg.Register(Workflow{Name: "wf", Steps: []Step{
		{Name: "a", Fn: func(context.Context) error { return nil }, Compensate: record("a")},
		{Name: "b", Fn: func(context.Context) error { return nil }, Compensate: record("b")},
		{Name: "c", Fn: func(context.Context) error { return nil }, Compensate: record("c")},
		{Name: "boom", Fn: func(context.Context) error { return errors.New("fail") }},
	}})
	id, err := (&Worker{Store: s, Reg: reg, Retry: &RetryPolicy{MaxAttempts: 1, Sleep: noopSleep}}).Execute(context.Background(), "wf")
	if err == nil {
		t.Fatal("expected failure")
	}
	want := []string{"c", "b", "a"}
	if len(compensated) != 3 || compensated[0] != "c" || compensated[1] != "b" || compensated[2] != "a" {
		t.Fatalf("compensation order=%v want %v", compensated, want)
	}
	r, _ := s.GetRun(id)
	if r.Status != store.RunStatusCompensated {
		t.Fatalf("run status=%s", r.Status)
	}
	for _, i := range []int{0, 1, 2} {
		if r.Steps[i].Status != store.StepStatusCompensated {
			t.Fatalf("step %d not compensated: %+v", i, r.Steps[i])
		}
	}
	if r.Steps[3].Status != store.StepStatusFailed {
		t.Fatalf("failed step=%s", r.Steps[3].Status)
	}
}

func TestSagaNoCompensationStaysFailed(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	reg.Register(Workflow{Name: "wf", Steps: []Step{
		{Name: "a", Fn: func(context.Context) error { return nil }},
		{Name: "boom", Fn: func(context.Context) error { return errors.New("x") }},
	}})
	id, _ := (&Worker{Store: s, Reg: reg, Retry: &RetryPolicy{MaxAttempts: 1, Sleep: noopSleep}}).Execute(context.Background(), "wf")
	r, _ := s.GetRun(id)
	if r.Status != store.RunStatusFailed {
		t.Fatalf("status=%s want failed (no compensation)", r.Status)
	}
}

func TestSagaCompensationFailure(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	reg.Register(Workflow{Name: "wf", Steps: []Step{
		{Name: "a", Fn: func(context.Context) error { return nil }, Compensate: func(context.Context) error { return errors.New("cant undo") }},
		{Name: "boom", Fn: func(context.Context) error { return errors.New("x") }},
	}})
	_, err := (&Worker{Store: s, Reg: reg, Retry: &RetryPolicy{MaxAttempts: 1, Sleep: noopSleep}}).Execute(context.Background(), "wf")
	if err == nil || !errors.Is(err, ErrCompensation) {
		t.Fatalf("want ErrCompensation got %v", err)
	}
}

func TestCancelledVsTimedOutVsFailed(t *testing.T) {
	mk := func(fn StepFunc) (string, string) {
		s := openStore(t)
		reg := NewRegistry()
		reg.Register(Workflow{Name: "wf", Steps: []Step{{Name: "a", Fn: fn}}})
		id, _ := (&Worker{Store: s, Reg: reg, Retry: &RetryPolicy{MaxAttempts: 1, Sleep: noopSleep}}).Execute(context.Background(), "wf")
		r, _ := s.GetRun(id)
		return string(r.Status), string(r.Steps[0].Status)
	}
	rs, ss := mk(func(ctx context.Context) error { return errors.New("x") })
	if rs != "failed" || ss != "failed" {
		t.Fatalf("failed: %s %s", rs, ss)
	}
	rs, ss = mk(func(ctx context.Context) error { return context.Canceled })
	if rs != "cancelled" || ss != "cancelled" {
		t.Fatalf("cancelled: %s %s", rs, ss)
	}
	rs, ss = mk(func(ctx context.Context) error { return context.DeadlineExceeded })
	if rs != "timed_out" || ss != "timed_out" {
		t.Fatalf("timed_out: %s %s", rs, ss)
	}
}

func TestNewWorkerOptions(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	reg.Register(Workflow{Name: "wf", Steps: []Step{{Name: "a", Fn: func(context.Context) error { return nil }}}})
	var events []Event
	w := NewWorker(s, reg, WithRunTimeout(time.Minute), WithRetry(&RetryPolicy{MaxAttempts: 1, Sleep: noopSleep}), WithOnEvent(func(e Event) { events = append(events, e) }), WithOwner("o"))
	if w.RunTimeout != time.Minute || w.Retry.MaxAttempts != 1 || w.Owner != "o" {
		t.Fatalf("options not applied: %+v", w)
	}
	if _, err := w.Execute(context.Background(), "wf"); err != nil {
		t.Fatal(err)
	}
	if len(events) == 0 {
		t.Fatal("OnEvent not wired")
	}
}

func TestStepInputRich(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	var got StepInput
	reg.Register(Workflow{Name: "wf", Steps: []Step{{Name: "a", FnWithOutput: func(ctx context.Context, in StepInput) (StepOutput, error) {
		got = in
		return nil, nil
	}}}})
	w := NewWorker(s, reg)
	if _, err := w.Execute(context.Background(), "wf"); err != nil {
		t.Fatal(err)
	}
	if got.Store != s {
		t.Fatal("StepInput.Store not set")
	}
	if got.Log == nil {
		t.Fatal("StepInput.Log not set")
	}
	if got.Emit == nil {
		t.Fatal("StepInput.Emit not set")
	}
	if got.Attempt != 1 {
		t.Fatalf("attempt=%d", got.Attempt)
	}
}

func TestOutputSchemaValidation(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	reg.Register(Workflow{Name: "wf", Steps: []Step{{
		Name: "a",
		FnWithOutput: func(ctx context.Context, in StepInput) (StepOutput, error) {
			return map[string]any{"n": "not-a-number"}, nil
		},
		OutputSchema: func(out StepOutput) error {
			m, ok := out.(map[string]any)
			if !ok {
				return errors.New("want object")
			}
			if _, ok := m["n"].(float64); !ok {
				return errors.New("n must be number")
			}
			return nil
		},
	}}})
	w := NewWorker(s, reg, WithRetry(&RetryPolicy{MaxAttempts: 3, Sleep: noopSleep}))
	id, err := w.Execute(context.Background(), "wf")
	if err == nil {
		t.Fatal("expected schema validation failure")
	}
	r, _ := s.GetRun(id)
	if r.Steps[0].Status != store.StepStatusFailed {
		t.Fatalf("status=%s", r.Steps[0].Status)
	}
	if r.Steps[0].Attempts != 1 {
		t.Fatalf("schema validation must be permanent (1 attempt), got %d", r.Steps[0].Attempts)
	}
}

func TestOutputSchemaValidPasses(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	reg.Register(Workflow{Name: "wf", Steps: []Step{{
		Name: "a", FnWithOutput: func(ctx context.Context, in StepInput) (StepOutput, error) { return map[string]any{"n": 1}, nil },
		OutputSchema: func(out StepOutput) error { return nil },
	}}})
	if _, err := NewWorker(s, reg).Execute(context.Background(), "wf"); err != nil {
		t.Fatal(err)
	}
}

var _ RunStore = (*store.Store)(nil)

func TestMetrics(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	reg.Register(Workflow{Name: "wf", Steps: []Step{{Name: "a", Fn: func(context.Context) error { return nil }}}})
	m := NewMetrics()
	w := NewWorker(s, reg, WithOnEvent(m.OnEvent))
	if _, err := w.Execute(context.Background(), "wf"); err != nil {
		t.Fatal(err)
	}
	snap := m.Snapshot()
	if snap["event.run.started"] != 1 || snap["event.run.completed"] != 1 || snap["event.step.succeeded"] != 1 {
		t.Fatalf("snapshot=%v", snap)
	}
	if snap["runs.total"] != 1 || snap["steps.total"] != 1 {
		t.Fatalf("totals=%v", snap)
	}
}
