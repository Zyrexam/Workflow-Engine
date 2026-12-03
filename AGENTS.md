# AGENTS

A durable, resumable workflow engine in Go. **Code is the source of truth.**

## Layout
- `cmd/workflow` — CLI (thin); `internal/engine` — orchestration; `internal/store` — SQLite persistence.
- `singlefile/main.go` — self-contained single-file mirror (local-only).
- `go.mod`, `SPEC.md`, `README.md`, `go-guide.md`.

## Build / verify
```bash
go build ./... && go vet ./...
go test ./... -count=1
go test -race ./...
gofmt -l .
```
Go `modernc.org/sqlite` (pure Go, no CGO). Match `gofmt`, `go vet`. Every bug fixed needs a regression test; don't break existing tests.

## Conventions
- Idiomatic Go: small funcs, clear names, `error` last, `%w` wrapping, `errors.Is/As`, typed sentinels (`ErrX`), `context` first arg, `defer`, no `panic`, `slog`.
- Single-process engine; no distributed workers. **Steps must be idempotent** (at-least-once, not exactly-once).
- Keep `CreateRun`/`CompleteStep` transactional; preserve atomic `ClaimRunForResume`, lease liveness, `SetRunStatus`, `SetStepProgress`, `Resume` semantics.
- Scope non-goals: no exactly-once, UI, cron, multi-tenant.

## no-comments
- Keep comments **minimal**. Only comment a non-obvious **why** (constraint, gotcha, tradeoff, crash-safety, "why not X").
- **Do not** state what a file, package, type, or function does, or restate code, names, signatures, or control flow. Names + structure + tests carry meaning.
- Prefer clearer names, smaller functions, types, tests over comments. No banner/section noise, no commented-out code, no "what" comments.
- Keep `//go:`, `//nolint`, `//export`, license, and safety annotations.
- `gofmt`, `go vet`, `go test`, `go test -race` clean.

## every-bug-needs-a-property-test
- Turn **every bug fixed into a property test**, not just a one-off regression: assert an invariant over many generated inputs. Stdlib `testing/quick.Check`, `testing.F` fuzz; keep `*_test.go`. Name `TestProp*`.
- Cover both directions: invariant holds for all valid inputs; rejected for invalid; no panic; boundary + unicode + huge ints safe.
- Regression for a specific incident stays, but add the general property too.

## verify-by-lint-and-test
- **"Done" = `gofmt`, `go vet`, lint, `go test`, `go test -race` green + a property test proving it.** 
- **Never claim "fixed/done" in a doc, comment, commit message, or `AGENTS.md`/`AUDIT.md`.** Nothing in prose overrides a red test. If it isn't checked by lint/test, it isn't verified. Lint clean + tests prove correctness, not assertions in comments.
- `go vet ./...`, `gofmt -l .`, `go test ./... -count=1`, `go test -race ./...`; `golangci-lint run` if available.
