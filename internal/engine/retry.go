package engine

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

const (
	defaultMaxAttempts = 3
	maxAttemptsCap     = 10
	maxBackoff         = 30 * time.Second
)

// RetryableError is implemented by errors a step marks as safe to retry
// (transient network/5xx/lock). Unclassified errors default to retryable;
// steps that fail persistently must type their error as definitely
// non-retryable to fail fast (see Permanent). context.Canceled is never
// retryable.
type RetryableError interface {
	Retryable() bool
}

// PermanentError wraps an error as non-retryable.
type PermanentError struct{ Err error }

func (e *PermanentError) Error() string {
	if e.Err == nil {
		return "permanent error"
	}
	return e.Err.Error()
}
func (e *PermanentError) Unwrap() error   { return e.Err }
func (e *PermanentError) Retryable() bool { return false }

// Permanent marks err as non-retryable. nil -> nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &PermanentError{Err: err}
}

// IsRetryable reports whether err should be retried. Unclassified errors
// default to true; explicit Retryable() wins; context.Canceled is false;
// context.DeadlineExceeded defaults true (a per-step timeout may clear on
// retry; a parent deadline then fails on the canceled backoff).
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	var r RetryableError
	if errors.As(err, &r) {
		return r.Retryable()
	}
	return true
}

// RetryPolicy controls retry behavior. Zero-value fields fall back to
// defaults when used via Worker.
type RetryPolicy struct {
	MaxAttempts int                             // total attempts incl. first; capped at maxAttemptsCap
	Backoff     func(attempt int) time.Duration // wait before retry N (1-based failed attempt)
	Sleep       func(ctx context.Context, d time.Duration) error
	IsRetryable func(err error) bool
}

func DefaultRetryPolicy() *RetryPolicy {
	return &RetryPolicy{
		MaxAttempts: defaultMaxAttempts,
		Backoff:     DefaultBackoff,
		Sleep:       SleepWithContext,
		IsRetryable: IsRetryable,
	}
}

// DefaultBackoff returns full jitter drawn from [1, min(2^(attempt-1) * 1s, 30s)].
// attempt is 1-based (first failed attempt -> base 1s).
func DefaultBackoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if attempt > 6 {
		attempt = 6
	}
	base := time.Second << uint(attempt-1)
	if base <= 0 || base > maxBackoff {
		base = maxBackoff
	}
	return time.Duration(rand.Int64N(int64(base)) + 1)
}

// SleepWithContext returns ctx.Err() if the context is done before or during
// the wait, otherwise nil.
func SleepWithContext(ctx context.Context, d time.Duration) error {
	if d > 0 {
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

func (p *RetryPolicy) withDefaults() *RetryPolicy {
	filled := *p
	if filled.MaxAttempts <= 0 {
		filled.MaxAttempts = defaultMaxAttempts
	}
	if filled.MaxAttempts > maxAttemptsCap {
		filled.MaxAttempts = maxAttemptsCap
	}
	if filled.Backoff == nil {
		filled.Backoff = DefaultBackoff
	}
	if filled.Sleep == nil {
		filled.Sleep = SleepWithContext
	}
	if filled.IsRetryable == nil {
		filled.IsRetryable = IsRetryable
	}
	return &filled
}

// forStep returns a copy with per-step overrides applied (Step.MaxAttempts).
func (p *RetryPolicy) forStep(st Step) *RetryPolicy {
	out := *p
	if st.MaxAttempts > 0 {
		out.MaxAttempts = st.MaxAttempts
		if out.MaxAttempts > maxAttemptsCap {
			out.MaxAttempts = maxAttemptsCap
		}
	}
	return &out
}
