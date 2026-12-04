# Workflow Engine

A durable, resumable job orchestration engine written in Go. You define multi-step workflows as ordered Go functions, persist run and step state in SQLite, execute with retries plus exponential backoff and jitter, per-step, per-workflow, and overall timeouts, pass data between steps, record a persisted event log, run saga compensation, and resume incomplete runs after a crash. All from a small CLI.

**Scope.** This is a single-process engine. There are no remote workers, queues, or leader election. Runs execute in one process against one SQLite file. Concurrency within a process and across processes sharing the file is safe. Steps must be idempotent. At-least-once execution, not exactly-once. Non-goals: exactly-once, UI, cron, multi-tenant.

**Stack.** Go, SQLite (pure-Go `modernc.org/sqlite`, no CGO), `log/slog`.

---

## Features

- **Ordered multi-step workflows.** `[]Step{Name, Fn}` or `FnWithOutput`. Strictly in order.
- **Data flow.** A step emits a JSON-serializable `StepOutput`. `Step.OutputSchema` validates; failure permanent. Later steps receive `StepInput.Previous` and `StepInput.Outputs`. Outputs are persisted and restored on resume. Non-serializable output is a permanent error.
- **Durable state.** Every transition persisted to SQLite. Run and step `started_at`, `finished_at`, `attempts`, `last_error`, `output`. Run `last_error`, `workflow_version`, `definition`.
- **Retries.** Exponential `1s * 2^(n-1)`, cap 30s, full jitter. Per-step `MaxAttempts`. Hard cap 10. Retryable vs permanent. `RetryableError`, `engine.Permanent`, `context.Canceled` non-retryable. Unclassified retryable. Context-aware waits. Cumulative attempts across resumes. Steps must be idempotent.
- **Timeouts.** Per-step `Timeout`, per-workflow `Timeout`, `Worker.RunTimeout`, CLI `-timeout`. Tightest wins. On resume, remaining budget from `started_at`. Per-step timer canceled promptly. Parent cancellation not marked complete.
- **Crash recovery.** `Resume`, `ResumeAllIncomplete`, `RecoverFailed`. Stale leases reclaimed. Killed-process lease reclaimable when owner pid is gone. Concurrent claimants serialized. Only `completed` skipped. Workflow shape, version, and names verified. `context.WithoutCancel` compensation.
- **Saga compensation.** `Step.Compensate`, reverse order, `compensated`, `ErrCompensation`.
- **Observability.** Structured `slog`. Persisted `events`. `dlq`. `Worker.OnEvent`. `engine.Metrics`. `status` shows `started`, `finished`, `error`, `attempts`, `output`. JSON output. 
- **Typed errors.** `ErrWorkflowNotFound`, `ErrRunNotResumable`, `ErrRunCompleted`, `ErrWorkflowChanged`, `ErrWorkflowVersion`, `ErrStepFailed`, `ErrCompensation`, `ErrBadRunID`, `store.ErrRunNotFound`, `PermanentError`. `errors.Is`, `errors.As`, `errors.Join`, double wrapping.
- **States.** `pending`, `running`, `completed`, `failed`, `cancelled`, `timed_out`, `waiting`, `skipped`, `compensated`.
- **CLI.** `run`, `resume`, `recover`, `recover-failed`, `events`, `status`, `list`, `dlq`, `delete`, `workflows`, `version`, `health`, `schema-version`. `-json`, `-quiet`, `-log-level`. `-status`, `-limit`, `-offset`. Exit `0` ok, `1` runtime, `2` bad invocation. `SIGINT`, `SIGTERM`.
- **JSON config.** `-config`. `timeout_seconds`, `max_attempts`. Handler binding. Validation. String or object steps.
- **Pure Go.** No C toolchain. Linux, darwin, windows builds.
- **Persistence.** WAL, `busy_timeout`, `foreign_keys`, `synchronous=NORMAL`, single connection. Forward schema migration. `schema_migrations`. `CreateRun`, `CompleteStep` transactional. `Ping`. `SetRunStartedAt`. `SetRunError`. `SetStepOutput`. `engine.RunStore`. SQLite default.

## Quick start

```bash
go build ./...

go run ./cmd/workflow run hello
go run ./cmd/workflow run pipeline
go run ./cmd/workflow -json status 1
go run ./cmd/workflow resume 1
go run ./cmd/workflow recover
go run ./cmd/workflow recover-failed
go run ./cmd/workflow events 1
go run ./cmd/workflow dlq
go run ./cmd/workflow list -status failed
go run ./cmd/workflow -db /tmp/state.db run hello
go run ./cmd/workflow -config examples/workflows.json run deploy
```

## CLI reference

```
workflow [flags] run <workflow-name> [-recover-on-startup]
workflow [flags] resume <run-id> [-force]
workflow [flags] recover [-limit N]
workflow [flags] recover-failed
workflow [flags] events <run-id>
workflow [flags] status <run-id>
workflow [flags] list [-status S] [-limit N] [-offset N]
workflow [flags] dlq
workflow [flags] delete <run-id>
workflow [flags] workflows
workflow [flags] version
workflow [flags] health
workflow [flags] schema-version

flags (must precede the subcommand):
  -db path       SQLite state database (default db/state.db)
  -config file   JSON workflow config file
  -timeout dur   overall run deadline; 0 = none
  -recover-on-startup  resume incomplete runs before starting
  -json          machine-readable JSON output
  -log-level L   debug, info, warn, error
  -quiet         suppress logs

statuses: pending, running, completed, failed, cancelled, timed_out, waiting, skipped, compensated
exit codes: 0 success, 1 runtime failure, 2 bad invocation
```

## Library usage

```go
reg := engine.NewRegistry()
_ = reg.Register(engine.Workflow{
    Name: "deploy",
    Version: "v1",
    Steps: []engine.Step{
        {Name: "fetch", Timeout: 10 * time.Second, Fn: fetch},
        {Name: "build", MaxAttempts: 5, FnWithOutput: build},
        {Name: "publish", Compensate: unpublish, FnWithOutput: func(ctx context.Context, in engine.StepInput) (engine.StepOutput, error) {
            artifact := in.Previous
            _ = artifact
            return nil, publish(ctx, in.Outputs)
        }},
    },
    Timeout: 5 * time.Minute,
})

st, _ := store.Open("db/state.db")
defer st.Close()

w := engine.NewWorker(st, reg,
    engine.WithRetry(engine.DefaultRetryPolicy()),
    engine.WithRunTimeout(5*time.Minute),
    engine.WithOnEvent(func(e engine.Event) {}),
)
runID, err := w.Execute(ctx, "deploy")
errs, err := w.ResumeAllIncomplete(ctx, 0)
errs2, err := w.RecoverFailed(ctx, 0)
```

`engine.Permanent(err)` marks a step error non-retryable. A type implementing `Retryable() bool` overrides classification. `Step.Compensate` runs in reverse on saga rollback.

## JSON workflow config

```json
{
  "workflows": [
    {"name": "deploy", "timeout_seconds": 30, "steps": [
      "fetch",
      {"name": "transform", "timeout_seconds": 5, "max_attempts": 2}
    ]}
  ]
}
```

Step names reference handlers provided by the embedding app. `engine.LoadWorkflows(path, handlers)`. A string step is shorthand for `{"name": ...}`.

## Retry and backoff

- Default 3 attempts. Per-step `MaxAttempts`. Hard cap 10.
- Exponential `1s * 2^(n-1)`, cap 30s, full jitter. `Backoff`, `Sleep` injectable. Waits respect `context`. Cancellation checked first.
- Retryable vs permanent. `context.Canceled` never retryable. Per-step timeout retryable unless parent deadline fired. 
- Attempt count and last error persisted. Cumulative across resumes.

## Crash recovery and leases

- `AcquireLease`, `RenewLease`, `ReleaseLease`. `lease_token`, `lease_owner`, `lease_expires_at`, `claim_version`. Renewed on progress.
- `ClaimRunForResume`. Atomic `BEGIN IMMEDIATE` plus `claim_version` CAS. Claimable if pending, running, or failed, and no lease, expired, or owner pid not alive. One concurrent claimant. `completed`, `compensated`, `cancelled`, `timed_out` not claimable.
- `Resume`. Next step from store. Skip `completed`. Reset rest to `pending`. Re-run. Restore outputs. Verify version, name, count, names, snapshot. Completed run returns `ErrRunCompleted`. Remaining deadline from `started_at`. 
- `ResumeAllIncomplete`. Scan incomplete. Per-run errors.
- `RecoverFailed`. Resume runs in `dlq`. 
- **Kill process mid-workflow. Restart `resume <id>`, or `recover`, or `recover-failed`. Completed steps not re-executed.**

## Testing

```bash
go test ./... -count=1
go test -race ./...
go vet ./...
go build ./...
gofmt -l .
```

Isolated SQLite. Injectable backoff. Property tests. Fuzz. Crash-recovery end to end. Lease concurrency. Killed-process reclaim. Output flow. Saga. Resume. Versioning. Config.
