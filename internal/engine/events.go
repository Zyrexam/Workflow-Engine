package engine

import (
	"encoding/json"
	"time"
)

// EventKind identifies a lifecycle event.
type EventKind string

const (
	EventRunStarted    EventKind = "run.started"
	EventRunResumed    EventKind = "run.resumed"
	EventRunCompleted  EventKind = "run.completed"
	EventRunFailed     EventKind = "run.failed"
	EventStepStarted   EventKind = "step.started"
	EventStepRetry     EventKind = "step.retry"
	EventStepSucceeded EventKind = "step.succeeded"
	EventStepFailed    EventKind = "step.failed"
)

// Event is emitted to Worker.OnEvent. Err is set on failure events.
type Event struct {
	Kind        EventKind     `json:"kind"`
	Time        time.Time     `json:"time"`
	RunID       int64         `json:"run_id"`
	Workflow    string        `json:"workflow"`
	Step        string        `json:"step,omitempty"`
	StepIndex   int           `json:"step_index,omitempty"`
	Attempt     int           `json:"attempt,omitempty"`
	MaxAttempts int           `json:"max_attempts,omitempty"`
	Duration    time.Duration `json:"duration_ns,omitempty"`
	Backoff     time.Duration `json:"backoff_ns,omitempty"`
	Err         error         `json:"-"`
	ErrString   string        `json:"error,omitempty"`
}

// MarshalJSON fills ErrString from Err for serialization.
func (e Event) MarshalJSON() ([]byte, error) {
	type alias Event
	a := alias(e)
	if e.Err != nil {
		a.ErrString = e.Err.Error()
	}
	return json.Marshal(a)
}
