# Workflow Engine

A durable, resumable job orchestration engine written in Go. Define multi-step workflows as ordered Go functions, persist run/step state in SQLite, execute with retries + exponential backoff + jitter, per-step/per-workflow/overall timeouts, **data flow between steps**, structured observability, and **resume incomplete runs after a crash** — all from a small CLI.

> Scope note: this is a **single-process** engine. "Distributed" is not a claim — there are no remote workers, queues, or leader election. Runs execute in one process against one SQLite file; concurrency *within* a process and *across processes sharing the file* is safe (SQLite serialization + atomic lease claiming + owner-liveness reclaim).
>
> Stack: Go, SQLite (pure-Go `modernc.org/sqlite`, no CGO), `log/slog`.

---

## Features

- **Ordered multi-step workflows** — declare `[]Step{Name, Fn}` or `FnWithOutput`; steps run strictly in order.
- **Data flow** — a step can emit a JSON-serializable `StepOutput`; later steps receive it via `StepInput.Previous` / `StepInput.Outputs`; outputs are persisted and **restored on resume**.
- **Durable state** — every run and step transition persisted to SQLite (`pending → running → completed/failed`); run + step `started_at`/`finished_at`, `attempts`, `last_error`, `output`, run `last_error`.
- **Retries** — exponential backoff `1s × 2^(n-1)` capped at 30s with full jitter; per-step `MaxAttempts`; retryable vs. permanent classification (`RetryableError`, `engine.Permanent`, `context.Canceled` non-retryable; unclassified retryable); context-aware waits. **Steps must be idempotent.**
- **Timeouts** — per-step `Timeout`, per-workflow `Timeout`, `Worker.RunTimeout`, CLI `-timeout`; tightest wins. Per-step timer canceled promptly after each attempt.
- **Crash recovery** — `Resume` / `ResumeAllIncomplete` recover stale leases; a killed process's lease is reclaimable (no 30s wait) because the recorded owner PID is no longer alive; concurrent claimants serialized with atomic claiming; only `completed` steps skipped; **workflow shape + step names verified**.
- **Observability** — structured `log/slog` events with run/step/attempt/duration; `Worker.OnEvent` hook (`EventStepRetry`, `EventStepFailed`, …); `status` shows `started/finished/error/attempts/output`; JSON output.
- **Typed errors** — `ErrWorkflowNotFound`, `ErrRunNotResumable`, `ErrRunCompleted`, `ErrWorkflowChanged`, `ErrStepFailed`, `ErrBadRunID`, `store.ErrRunNotFound`, `PermanentError`; `errors.Is`/`errors.As`, double-wrapping.
- **CLI** — `run`, `resume`, `recover`, `status`, `list`, `delete`, `workflows`, `version`; `-json`, `-quiet`, `-log-level`; `-status/-limit/-offset`; distinct exit codes (0 ok / 1 runtime / 2 bad invocation); graceful `SIGINT`/`SIGTERM` (cancel + mark failed + persisted, resumable).
- **JSON config** — `-config file`; per-step `timeout_seconds`, `max_attempts`; handler binding; validation (unknown handler/field, duplicate, empty); string or object steps.
- **Pure Go** — no C toolchain; cross-platform builds (linux/darwin/windows).
- **Persistence** — WAL, `busy_timeout`, `foreign_keys`, `synchronous=NORMAL`, single connection; forward schema migration on `Open`; `CreateRun` transactional.

## Quick start

```bash
go build ./...

go run ./cmd/workflow run hello                 # built-in workflow
go run ./cmd/workflow run pipeline              # multi-step
go run ./cmd/workflow -json status 1            # inspect a run (machine-readable)
go run ./cmd/workflow resume 1                  # resume after crash/failure
go run ./cmd/workflow recover                   # resume ALL incomplete runs (startup recovery)
go run ./cmd/workflow list -status failed
go run ./cmd/workflow -db /tmp/state.db run hello
go run ./cmd/workflow -config examples/workflows.json run deploy
```

## CLI reference

```
workflow [flags] run <workflow-name>
workflow [flags] resume <run-id>
workflow [flags] recover [-limit N]
workflow [flags] status <run-id>
workflow [flags] list [-status S] [-limit N] [-offset N]
workflow [flags] delete <run-id>
workflow [flags] workflows
workflow [flags] version

flags (must precede the subcommand):
  -db path       SQLite state database (default db/state.db)
  -config file   JSON workflow config file
  -timeout dur   overall run deadline (e.g. 30s); 0 = none
  -json          machine-readable JSON output
  -log-level L   debug|info|warn|error (default info)
  -quiet         suppress logs

statuses: pending, running, completed, failed
exit codes: 0 success, 1 runtime failure, 2 bad invocation
```

## Library usage

```go
reg := engine.NewRegistry()
_ = reg.Register(engine.Workflow{
    Name: "deploy",
    Steps: []engine.Step{
        {Name: "fetch", Timeout: 10 * time.Second, Fn: fetch},        // func(context.Context) error
        {Name: "build", MaxAttempts: 5, FnWithOutput: build},          // func(ctx, StepInput) (StepOutput, error)
        {Name: "publish", FnWithOutput: func(ctx context.Context, in engine.StepInput) (engine.StepOutput, error) {
            artifact := in.Previous                                     // output of "build"
            _ = artifact
            return nil, publish(ctx, in.Outputs)
        }},
    },
    Timeout: 5 * time.Minute,
})

st, _ := store.Open("db/state.db")
defer st.Close()

w := &engine.Worker{
    Store:      st,
    Reg:        reg,
    Retry:      engine.DefaultRetryPolicy(), // 3 attempts; cap 10; per-step override
    RunTimeout: 5 * time.Minute,
    OnEvent:    func(e engine.Event) { /* metrics / tracing */ },
}
runID, err := w.Execute(ctx, "deploy")       // persisted run id returned even on error
// after a crash / on restart:
errs, err := w.ResumeAllIncomplete(ctx, 0)   // or w.Resume(ctx, runID)
```

`engine.Permanent(err)` marks a step error non-retryable. A type implementing `Retryable() bool` overrides classification.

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
Step names reference handlers provided by the embedding app (`engine.LoadWorkflows(path, handlers)`). A string step is shorthand for `{"name": ...}`.

## Data model

```sql
CREATE TABLE runs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  workflow TEXT NOT NULL,
  status TEXT NOT NULL,                    -- pending/running/completed/failed
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  started_at DATETIME, finished_at DATETIME,
  last_error TEXT,
  lease_token TEXT, lease_owner TEXT, lease_expires_at DATETIME,
  claim_version INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE steps (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id INTEGER NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  idx INTEGER NOT NULL,                    -- 0-based order
  name TEXT NOT NULL,
  status TEXT NOT NULL,                    -- pending/running/completed/failed
  attempts INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  output TEXT,                             -- raw JSON emitted by the step
  started_at DATETIME, finished_at DATETIME
);
-- unique (run_id, idx); index on runs(status)
```

Timestamps are UTC `YYYY-MM-DD HH:MM:SS`. `CreateRun` inserts run + steps in one transaction. Schema migrated forward on `Open`. `DeleteRun` removes a run + steps.

## Retry & backoff

- Default 3 attempts; per-step `MaxAttempts`; hard cap 10; `RetryPolicy` on `Worker`.
- Exponential `1s × 2^(n-1)`, cap 30s, full jitter; `Backoff`/`Sleep` injectable; waits respect `context`.
- Retryable vs permanent; `context.Canceled` never retryable; per-step timeout (`context.DeadlineExceeded`) retryable unless the parent run deadline fired.
- Attempt count + last error persisted per step; **cumulative across resumes**.

## Crash recovery / leases

- `AcquireLease` / `RenewLease` / `ReleaseLease`; `lease_token`, `lease_owner`, `lease_expires_at`, `claim_version` persisted; lease renewed on each progress write.
- `ClaimRunForResume`: atomic `BEGIN IMMEDIATE` + `claim_version` CAS; claimable if `pending/running/failed` AND (no lease OR expired OR owner process not alive); concurrent claimants → exactly one wins; `completed` not claimable.
- `Resume`: resolve next step purely from store; skip `completed`; reset rest to `pending`; re-run `pending/running/failed`; restore outputs; verify workflow name + step count + names (`ErrWorkflowChanged`); completed run → `ErrRunCompleted`.
- `ResumeAllIncomplete`: scan `pending/running/failed`, resume each, collect per-run errors.
- **Kill process mid-workflow; restart `resume <id>` (or `recover`); completed steps not re-executed.**

## Testing

```bash
go test ./...
go test -race ./...
go vet ./...
go build ./...
```
Isolated SQLite (`t.TempDir()`); injectable backoff/sleep; includes crash-recovery end-to-end (kill + resume), lease-concurrency, killed-process reclaim, output-flow, resume, config.

See **SPEC.md** for scope, **go-guide.md** for a Go tutorial mapped to this code.
