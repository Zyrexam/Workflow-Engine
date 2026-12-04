package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/quick"
	"time"

	"github.com/Zyrexam/Workflow-Engine/internal/store"
)

const propMaxCount = 100

func checkProp(t *testing.T, name string, f any) {
	t.Helper()
	if err := quick.Check(f, &quick.Config{MaxCount: propMaxCount}); err != nil {
		t.Fatalf("property %s violated: %v", name, err)
	}
}

func TestPropParseRunID(t *testing.T) {
	checkProp(t, "ParseRunID.anyString", func(s string) bool {
		id, err := ParseRunID(s)
		if err != nil {
			return true
		}
		if id < 1 {
			return false
		}
		again, err2 := ParseRunID(strconv.FormatInt(id, 10))
		return err2 == nil && again == id
	})
	checkProp(t, "ParseRunID.positiveRoundtrip", func(n int64) bool {
		if n < 1 {
			n = -n
		}
		if n < 1 {
			n = 1
		}
		id, err := ParseRunID(strconv.FormatInt(n, 10))
		return err == nil && id == n
	})
	checkProp(t, "ParseRunID.nonPositiveRejected", func(n int64) bool {
		if n >= 0 {
			n = -n - 1
		}
		_, err := ParseRunID(strconv.FormatInt(n, 10))
		return errors.Is(err, ErrBadRunID)
	})
}

func TestPropIsRetryable(t *testing.T) {
	checkProp(t, "IsRetryable", func(msg string) bool {
		plain := errors.New(msg)
		return !IsRetryable(nil) &&
			IsRetryable(plain) &&
			IsRetryable(fmt.Errorf("wrap: %w", plain)) &&
			!IsRetryable(Permanent(plain)) &&
			!IsRetryable(fmt.Errorf("wrap: %w", Permanent(plain))) &&
			!IsRetryable(context.Canceled) &&
			!IsRetryable(fmt.Errorf("wrap: %w", context.Canceled))
	})
	checkProp(t, "Permanent.UnwrapAndClassify", func(msg string) bool {
		inner := errors.New(msg)
		err := Permanent(inner)
		var pe *PermanentError
		return errors.As(err, &pe) && errors.Is(err, inner) && !IsRetryable(err) && err.Error() == inner.Error()
	})
}

func TestPropDefaultBackoff(t *testing.T) {
	checkProp(t, "DefaultBackoff.bounds", func(attempt int) bool {
		d := DefaultBackoff(attempt)
		a := attempt
		if a < 1 {
			a = 1
		}
		if a > 6 {
			a = 6
		}
		base := time.Second << uint(a-1)
		if base <= 0 || base > maxBackoff {
			base = maxBackoff
		}
		return d >= 1 && d <= base && d <= maxBackoff
	})
}

func TestPropRunTimeoutTightest(t *testing.T) {
	checkProp(t, "withRunTimeout.min", func(worker int64, workflow int64) bool {
		w := time.Duration(worker % int64(time.Hour))
		f := time.Duration(workflow % int64(time.Hour))
		ctx, cancel := withRunTimeout(context.Background(), w, f)
		defer cancel()
		d := w
		if f > 0 && (d == 0 || f < d) {
			d = f
		}
		if d <= 0 {
			_, has := ctx.Deadline()
			return !has
		}
		dl, has := ctx.Deadline()
		if !has {
			return false
		}
		rem := time.Until(dl)
		return rem > 0 && rem <= d
	})
}

func TestPropOutputRoundTrip(t *testing.T) {
	checkProp(t, "marshalOutput.roundtrip", func(s string) bool {
		raw, err := marshalOutput(s)
		if err != nil {
			return false
		}
		back := parseOutput(raw)
		got, ok := back.(string)
		return ok && got == s
	})
	checkProp(t, "marshalOutput.nil", func() bool {
		raw, err := marshalOutput(nil)
		return err == nil && raw == "" && parseOutput(raw) == nil
	})
	checkProp(t, "marshalOutput.permanentOnUnserializable", func(s string) bool {
		_, err := marshalOutput(func() {})
		var pe *PermanentError
		_ = s
		return err != nil && errors.As(err, &pe) && !IsRetryable(err)
	})
	checkProp(t, "jsonSerializableRoundtrip", func(m map[string]int) bool {
		if m == nil {
			m = map[string]int{}
		}
		b, _ := json.Marshal(m)
		var v map[string]int
		if json.Unmarshal(b, &v) != nil {
			return false
		}
		return len(v) == len(m)
	})
}

func TestPropErrStepFailedWrapsBoth(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	_ = reg
	if _, err := s.CreateRun("wf", []string{"step"}); err != nil {
		t.Fatal(err)
	}
	w := &Worker{Store: s, Reg: reg, Retry: &RetryPolicy{MaxAttempts: 1, Sleep: noopSleep}}
	checkProp(t, "failStep.doubleWrap", func(msg string) bool {
		inner := errors.New(msg)
		err := w.failStep(context.Background(), w.log(), 1, "wf", 0, "step", 1, time.Nanosecond, "test", inner, nil, "")
		return errors.Is(err, ErrStepFailed) && errors.Is(err, inner) && err.Error() != ""
	})
}

func TestFailStepPersistsRunErrorBeforeLeaseIsReleased(t *testing.T) {
	s := openStore(t)
	id, err := s.CreateRun("wf", []string{"step"})
	if err != nil {
		t.Fatal(err)
	}
	token, ok, err := s.AcquireLease(id, "worker-test")
	if err != nil || !ok {
		t.Fatalf("acquire lease: ok=%v err=%v", ok, err)
	}
	w := &Worker{Store: s, Retry: &RetryPolicy{MaxAttempts: 1, Sleep: noopSleep}}
	err = w.failStep(context.Background(), w.log(), id, "wf", 0, "step", 1, time.Nanosecond, store.DLQExhausted, errors.New("boom"), nil, token)
	if !errors.Is(err, ErrStepFailed) {
		t.Fatalf("failStep error = %v", err)
	}
	run, err := s.GetRun(id)
	if err != nil {
		t.Fatal(err)
	}
	if run.LastError != `step 0 "step": boom` {
		t.Fatalf("last_error=%q", run.LastError)
	}
}

func TestHeartbeatCancelsWhenLeaseIsLost(t *testing.T) {
	s := openStore(t)
	id, err := s.CreateRun("wf", []string{"step"})
	if err != nil {
		t.Fatal(err)
	}
	token, ok, err := s.AcquireLease(id, "worker-test")
	if err != nil || !ok {
		t.Fatalf("acquire lease: ok=%v err=%v", ok, err)
	}
	if err := s.ReleaseLease(id, token); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := &Worker{Store: s, heartbeatInterval: 10 * time.Millisecond}
	stop := w.startLeaseHeartbeat(ctx, id, token, cancel)
	defer stop()
	select {
	case <-ctx.Done():
	case <-time.After(250 * time.Millisecond):
		t.Fatal("heartbeat did not cancel context after lease loss")
	}
}

func TestPropPanicRecovered(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	_ = reg.Register(Workflow{Name: "p", Steps: []Step{{Name: "s", Fn: func(ctx context.Context) error { panic("x") }}}})
	w := &Worker{Store: s, Reg: reg, Retry: &RetryPolicy{MaxAttempts: 1, Sleep: noopSleep}}
	checkProp(t, "panic.notEscaped", func(msg string) bool {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panic escaped invokeStep/Execute: %v", r)
				}
			}()
			_, _ = w.Execute(context.Background(), "p")
		}()
		return true
	})
}

func TestPropContextCanceledNotRetryableSleep(t *testing.T) {
	checkProp(t, "SleepWithContext.canceled", func(d int64) bool {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		delay := time.Duration(math.Abs(float64(d%1000))) + 1
		err := SleepWithContext(ctx, delay)
		return err != nil && errors.Is(err, context.Canceled)
	})
}

func TestPropRetryableWrapped(t *testing.T) {
	checkProp(t, "IsRetryable.throughWrapping", func(msg string) bool {
		inner := &PermanentError{Err: errors.New(msg)}
		return !IsRetryable(fmt.Errorf("a: %w", fmt.Errorf("b: %w", inner)))
	})
}

func TestPropErrWorkflowChangedDetection(t *testing.T) {
	s := openStore(t)
	checkProp(t, "Resume.nameMismatch", func(orig string, renamed string) bool {
		if orig == "" || renamed == "" || orig == renamed || strings.TrimSpace(orig) == "" {
			return true
		}
		id, err := s.CreateRun("wf", []string{orig, "tail"})
		if err != nil {
			return false
		}
		if err := s.SetStepProgress(id, 0, store.StepStatusCompleted, 1, ""); err != nil {
			return false
		}
		reg := NewRegistry()
		if err := reg.Register(Workflow{Name: "wf", Steps: []Step{
			{Name: orig, Fn: func(context.Context) error { return nil }},
			{Name: renamed, Fn: func(context.Context) error { return nil }},
		}}); err != nil {
			return false
		}
		_, rerr := (&Worker{Store: s, Reg: reg}).Resume(context.Background(), id)
		_ = s.DeleteRun(id)
		_ = reg
		return errors.Is(rerr, ErrWorkflowChanged)
	})
}

func TestPropAttemptsCumulativeAcrossResume(t *testing.T) {
	s := openStore(t)
	checkProp(t, "attempts.neverDecreaseResume", func(prior int) bool {
		if prior < 0 {
			prior = -prior
		}
		prior = prior % 100000
		id, err := s.CreateRun("wf", []string{"a"})
		if err != nil {
			return false
		}
		if err := s.SetStepProgress(id, 0, store.StepStatusFailed, prior, "x"); err != nil {
			return false
		}
		reg := NewRegistry()
		_ = reg.Register(Workflow{Name: "wf", Steps: []Step{{Name: "a", Fn: func(context.Context) error { return nil }}}})
		if _, err := (&Worker{Store: s, Reg: reg, Retry: &RetryPolicy{MaxAttempts: maxAttemptsCap, Sleep: noopSleep}}).Resume(context.Background(), id); err != nil {
			_ = s.DeleteRun(id)
			return false
		}
		r, _ := s.GetRun(id)
		ok := r.Steps[0].Attempts >= prior+1
		_ = s.DeleteRun(id)
		return ok
	})
}

func TestPropStepContextCanceledPromptly(t *testing.T) {
	s := openStore(t)
	reg := NewRegistry()
	var captured context.Context
	if err := reg.Register(Workflow{Name: "wf", Steps: []Step{{
		Name: "s", Timeout: time.Hour,
		Fn: func(ctx context.Context) error { captured = ctx; return nil },
	}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := (&Worker{Store: s, Reg: reg}).Execute(context.Background(), "wf"); err != nil {
		t.Fatal(err)
	}
	if captured == nil {
		t.Fatal("step never ran")
	}
	if !errors.Is(captured.Err(), context.Canceled) {
		t.Fatalf("per-step context not canceled promptly (defer-cancel accumulation?): %v", captured.Err())
	}
}

func TestPropWorkflowSnapshot(t *testing.T) {
	checkProp(t, "Workflow.Snapshot.roundtrip", func(name, version, stepName string, timeout int64, maxAttempts int) bool {
		if name == "" || stepName == "" {
			return true
		}
		wf := Workflow{Name: name, Version: version, Steps: []Step{{Name: stepName, Timeout: time.Duration(timeout % int64(time.Hour)), MaxAttempts: maxAttempts % 20}}}
		snap := wf.Snapshot()
		var v map[string]any
		if json.Unmarshal([]byte(snap), &v) != nil {
			return false
		}
		return v["name"] == name && len(snap) > 0 && wf.Snapshot() == snap
	})
}

func TestPropRunTimeoutRemaining(t *testing.T) {
	checkProp(t, "withRunTimeoutRemaining", func(worker int64, workflow int64, elapsedSec int) bool {
		w := time.Duration(worker%int64(time.Hour)) * time.Second
		f := time.Duration(workflow%int64(time.Hour)) * time.Second
		budget := w
		if f > 0 && (budget == 0 || f < budget) {
			budget = f
		}
		started := time.Now().UTC().Add(-time.Duration(elapsedSec%100000) * time.Second)
		ctx, cancel := withRunTimeoutRemaining(context.Background(), w, f, started.Format("2006-01-02 15:04:05"), time.Now())
		defer cancel()
		if budget <= 0 {
			_, has := ctx.Deadline()
			return !has
		}
		dl, has := ctx.Deadline()
		if !has {
			return false
		}
		rem := time.Until(dl)
		want := budget - time.Duration(elapsedSec%100000)*time.Second
		if want < 0 {
			want = 0
		}
		if elapsedSec < 0 {
			want = budget
		}
		// tolerate small timing slack
		return rem >= -time.Second && rem <= want+2*time.Second
	})
}

func TestPropSagaReverseOrder(t *testing.T) {
	checkProp(t, "saga.reverseCompensate", func(n int) bool {
		k := n % 6
		if k < 0 {
			k = -k
		}
		s := openStore(t)
		reg := NewRegistry()
		var order []string
		var mu sync.Mutex
		steps := make([]Step, 0, k+1)
		for i := 0; i < k; i++ {
			name := strconv.Itoa(i)
			steps = append(steps, Step{Name: name, Fn: func(context.Context) error { return nil }, Compensate: func(context.Context) error { mu.Lock(); order = append(order, name); mu.Unlock(); return nil }})
		}
		steps = append(steps, Step{Name: "fail", Fn: func(context.Context) error { return errors.New("x") }})
		if err := reg.Register(Workflow{Name: "wf", Steps: steps}); err != nil {
			return false
		}
		w := &Worker{Store: s, Reg: reg, Retry: &RetryPolicy{MaxAttempts: 1, Sleep: noopSleep}}
		if _, err := w.Execute(context.Background(), "wf"); err == nil {
			return false
		}
		if len(order) != k {
			return false
		}
		for i := 0; i < k; i++ {
			if order[i] != strconv.Itoa(k-1-i) {
				return false
			}
		}
		return true
	})
}

func TestPropMetrics(t *testing.T) {
	m := NewMetrics()
	checkProp(t, "Metrics.counts", func(kind EventKind, n int) bool {
		m2 := NewMetrics()
		k := n % 50
		if k < 0 {
			k = -k
		}
		for i := 0; i < k; i++ {
			m2.OnEvent(Event{Kind: kind})
		}
		snap := m2.Snapshot()
		return snap["event."+string(kind)] == int64(k) && snap["events.total"] == int64(k)
	})
	_ = m
}
