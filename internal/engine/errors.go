package engine

import "errors"

var (
	ErrWorkflowNotFound = errors.New("workflow not found")
	ErrRunNotResumable  = errors.New("run not resumable")
	ErrRunCompleted     = errors.New("run already completed")
	ErrWorkflowChanged  = errors.New("workflow changed")
	ErrWorkflowVersion  = errors.New("workflow version mismatch")
	ErrStepFailed       = errors.New("step failed")
	ErrBadRunID         = errors.New("invalid run id")
)
