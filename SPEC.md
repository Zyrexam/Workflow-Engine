# Workflow Engine — Spec

## Goal
Durable, resumable job orchestration: define multi-step workflows, persist state, execute with retries and timeouts, resume after crash.

## MVP
- Workflow defined as ordered steps (Go functions) or JSON config (`-config`), with per-step and per-workflow timeouts.
- SQLite state store: workflow run + step status, attempts, last error, lease/heartbeat, created/updated timestamps.
- Worker executes steps; retry with exponential backoff + jitter; atomic run claim; overall run deadline.
- Resume incomplete runs on restart (skip completed, re-run pending/running/failed).
- CLI: `run`, `status`, `list`, `resume` (with `-timeout`, `-config`, `-status`, `-limit`, `-offset`).

## Non-goals (v1)
- Distributed workers, exactly-once, UI, cron triggers, multi-tenant.

## Stack
Go, SQLite (modernc, pure Go), slog.

## Milestones
1. Single-step run persisted to SQLite. (done)
2. Multi-step sequential execution. (done)
3. Retry + backoff. (done)
4. Crash recovery on startup. (done)

## Success criteria
Kill process mid-workflow; restart resumes from last completed step.
## Status (implemented)

All MVP items + success criteria are met; `go test ./...` and `go test -race ./...` green, including an end-to-end kill-mid-workflow + resume test.

Additional implemented:
- Step outputs (`StepFnWithOutput`, `StepInput`, `StepOutput`), persisted + restored on resume.
- Per-step `MaxAttempts`; permanent error classification (`Permanent`, `RetryableError`); `context.Canceled` non-retryable; cap 10.
- Typed sentinel errors; `errors.Is/As`.
- Run/step `started_at`/`finished_at`, run `last_error`, `output`.
- Lease: `lease_token`/`lease_owner`/`lease_expires_at`, heartbeat; `AcquireLease`/`RenewLease`/`ReleaseLease`.
- `ClaimRunForResume`: atomic, killed-process + expired + live-owner-aware reclaim; `claim_version`.
- `ResumeAllIncomplete` (`recover` CLI); `DeleteRun`.
- `Worker.OnEvent`; structured slog.
- CLI: `recover`, `delete`, `workflows`, `version`, `-json`, `-quiet`, `-log-level`, graceful shutdown.
- JSON config: `max_attempts`, validation, `DisallowUnknownFields`.
- Persistence: WAL, `busy_timeout`, `foreign_keys`, `synchronous=NORMAL`, forward migration, indexes; `Ping`.
- Crash-recovery correctness fixes: stale-lease reclaim on resume; no `defer cancel()` accumulation; `RunTimeout` applied once; workflow-shape + step-name verification; no `%w(nil)`.
