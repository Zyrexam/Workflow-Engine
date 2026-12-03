package engine

import "github.com/Zyrexam/Workflow-Engine/internal/store"

type RunStore interface {
	CreateRun(workflow string, stepNames []string, extras ...string) (int64, error)
	CompleteStep(runID int64, stepIndex int, attempts int, output string) error
	SetStepProgress(runID int64, stepIndex int, status store.StepStatus, attempts int, lastError string) error
	SetStepStatus(runID int64, stepIndex int, status store.StepStatus) error
	SetRunStatus(runID int64, status store.RunStatus) error
	SetRunError(runID int64, msg string) error
	GetRun(runID int64) (store.Run, error)
	ListRuns(status string, limit, offset int) ([]store.Run, error)
	AcquireLease(runID int64, owner string) (string, bool, error)
	ReleaseLease(runID int64, token string) error
	ClaimRunForResume(runID int64, args ...string) (bool, error)
	SetRunStartedAt(runID int64, ts string) error
	RecordDeadLetter(runID int64, workflow, step string, stepIndex, attempts int, reason, errStr string) error
	ListDeadLetters(limit int) ([]store.DeadLetter, error)
	RecordEvent(runID int64, kind, workflow, step string, stepIndex, attempt, maxAttempts int, durationNS, backoffNS int64, errString string) error
}
