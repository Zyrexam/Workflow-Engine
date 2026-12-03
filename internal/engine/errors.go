package engine

import "errors"

var (
	// ErrWorkflowNotFound: no registered workflow with that name.
	ErrWorkflowNotFound = errors.New("workflow not found")
	// ErrRunNotResumable: run state does not permit execution/resume.
	ErrRunNotResumable = errors.New("run not resumable")
	// ErrRunCompleted is returned by Resume when the run is already completed.
	ErrRunCompleted = errors.New("run already completed")
	// ErrWorkflowChanged: registered workflow no longer matches persisted run.
	ErrWorkflowChanged = errors.New("workflow changed")
	// ErrStepFailed: a step failed terminally.
	ErrStepFailed = errors.New("step failed")
	// ErrBadRunID: malformed run id.
	ErrBadRunID = errors.New("invalid run id")
)
