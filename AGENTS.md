# AGENTS

A durable, resumable workflow engine in Go. **Code is the source of truth.**

## Layout
- `cmd/workflow` — CLI (thin). `internal/engine` — orchestration. `internal/store` — SQLite persistence.
- `singlefile/main.go` — self-contained single-file mirror (local-only, subset). `internal/` import-protected.
- `go.mod`, `SPEC.md`, `README.md`, `go-guide.md`, `examples/`.

## Invocation (@poteto-mode, always applied)
- `poteto-mode`: **always invoke + apply.** Follow playbooks (bug→bug-fix, PR→babysit/shipping/opening-a-pr, feature→feature, read-only→investigation). Apply principles + reply style; not all subagent types/models are available in every harness. Per-role subagent models from pstack; don't pick ad-hoc.

## Project discovery
- Read `go.mod`, `Makefile`, `.github/workflows`, existing layout/naming/error patterns; use exact format/lint/typecheck/test commands. Never copy workarounds; fix root causes, not symptoms; no broad `catch`, unchecked casts, or arbitrary sleeps.

## Source of truth, no-comments
- Code, strict types, tests = single source of truth. Stale docs and comments never are. **"Done" = lint + test green**, not anything written in a doc/comment/`AGENTS.md`. Turn repeated mistakes into lint rules, types, or tests.
- **Minimal comments.** Only a non-obvious *why* (constraint, gotcha, tradeoff, crash-safety, "why not X"). No "what"/restatement of code/names/signatures/control-flow, no banner/section noise, no commented-out code. Keep `//go:`, `//nolint`, `//export`, license, safety annotations. Prefer clearer names + smaller funcs + types + tests.

## Conventions
- Idiomatic Go: small funcs, clear names, `error` last, `%w`, `errors.Is/As`, typed sentinels, `context` first arg, `defer`, no `panic`, `slog`. `gofmt` + `go vet`. `modernc.org/sqlite`, pure Go, no CGO.
- **Single process; no distributed workers.** **Steps must be idempotent** (at-least-once, not exactly-once). Non-goals: exactly-once, UI, cron, multi-tenant.
- Keep `CreateRun`/`CompleteStep` transactional; preserve atomic `ClaimRunForResume`, lease liveness, `SetRunStatus`, `SetStepProgress`, `Resume`, event-log, DLQ semantics. Don't break existing tests.

## Every bug needs a property test
- Turn **every bug fixed** into a **property test**, not just a one-off regression: invariant over generated inputs; both directions (holds-for-valid / rejected-invalid); no panic; boundary + unicode + huge-int safe. Stdlib `testing/quick.Check`, `testing.F`; `*_test.go`; `TestProp*`. Keep the regression too.
- Bug fixes need a regression test that **fails without the fix, passes with it**. Before any number, verify it.

## Verify by lint and test
- **Run formatter + linter + type-check + build + full tests + `-race`.** `gofmt -l .`, `go vet ./...`, `go test ./... -count=1`, `go test -race ./...`, `golangci-lint run` (if available). Nothing in prose overrides a red test.
```bash
go build ./... && go vet ./... && gofmt -l . && go test ./... -count=1 && go test -race ./...
```

## Git hygiene
- Atomic commits, one logical change. Single-line message, **8–12 words**, what + why.
