package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Zyrexam/Workflow-Engine/internal/engine"
	"github.com/Zyrexam/Workflow-Engine/internal/store"
)

const Version = "0.2.0"

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(argv []string) int {
	fs := flag.NewFlagSet("workflow", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	dbPath := fs.String("db", "db/state.db", "path to the SQLite state database")
	configPath := fs.String("config", "", "path to a JSON workflow config file")
	timeout := fs.Duration("timeout", 0, "overall run deadline (e.g. 30s); 0 = none")
	recoverOnStartup := fs.Bool("recover-on-startup", false, "resume incomplete runs before starting")
	jsonOut := fs.Bool("json", false, "machine-readable JSON output")
	logLevel := fs.String("log-level", "info", "log level: debug|info|warn|error")
	quiet := fs.Bool("quiet", false, "suppress logs (stderr)")

	if err := fs.Parse(argv); err != nil {
		return 2
	}
	setupLogging(*logLevel, *quiet)

	args := fs.Args()
	if len(args) < 1 {
		usage()
		return 2
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	go func() {
		select {
		case <-sigCh:
			cancel()
		case <-ctx.Done():
		}
	}()

	cmd, rest := args[0], args[1:]
	out := output{json: *jsonOut}
	var err error

	switch cmd {
	case "run":
		err = requireArg(rest, 1, func(arg string) error {
			return runCmd(ctx, out, *dbPath, *configPath, *timeout, arg, *recoverOnStartup)
		})
	case "resume":
		err = resumeFlagCmd(ctx, out, *dbPath, *configPath, *timeout, rest)
	case "recover", "resume-all":
		err = recoverCmd(ctx, out, *dbPath, *configPath, *timeout, rest)
	case "recover-failed":
		err = recoverFailedCmd(ctx, out, *dbPath, *configPath, *timeout, rest)
	case "dlq":
		err = dlqCmd(out, *dbPath, rest)
	case "status":
		err = requireArg(rest, 1, func(arg string) error {
			return statusCmd(out, *dbPath, arg)
		})
	case "events":
		err = requireArg(rest, 1, func(arg string) error { return eventsCmd(out, *dbPath, arg) })
	case "list":
		err = listCmd(out, *dbPath, rest)
	case "delete", "rm":
		err = requireArg(rest, 1, func(arg string) error {
			return deleteCmd(out, *dbPath, arg)
		})
	case "workflows":
		err = workflowsCmd(out, *configPath)
	case "health":
		err = healthCmd(*dbPath)
	case "schema-version":
		err = schemaVersionCmd(out, *dbPath)
	case "version":
		out.line("workflow version " + Version)
		return 0
	default:
		usage()
		return 2
	}

	if err != nil {
		return exitErr(err, out)
	}
	return 0
}

func exitErr(err error, out output) int {
	if errors.Is(err, errUsage) || errors.Is(err, engine.ErrBadRunID) {
		usage()
		return 2
	}
	if out.json {
		b, _ := json.Marshal(map[string]any{"error": err.Error()})
		fmt.Fprintln(os.Stderr, string(b))
	} else {
		slog.Error(err.Error())
	}
	return 1
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage:
  workflow [flags] run <workflow-name> [-recover-on-startup]
  workflow [flags] resume <run-id> [-force]
  workflow [flags] recover [-limit N]
  workflow [flags] recover-failed
  workflow [flags] dlq
  workflow [flags] status <run-id>
  workflow [flags] events <run-id>
  workflow [flags] list [-status S] [-limit N] [-offset N]
  workflow [flags] delete <run-id>
  workflow [flags] workflows
  workflow [flags] version
  workflow [flags] health
  workflow [flags] schema-version

flags (must precede the subcommand):
  -db path       SQLite state database (default db/state.db)
  -config file   JSON workflow config file
  -timeout dur   overall run deadline (e.g. 30s); 0 = none
  -json          machine-readable JSON output
  -log-level L   debug|info|warn|error (default info)
  -quiet         suppress logs

statuses: pending, running, completed, failed, compensated, cancelled, timed_out, waiting, skipped
exit codes: 0 success, 1 runtime failure, 2 bad invocation`)
}

func setupLogging(level string, quiet bool) {
	lvl := slog.LevelInfo
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	}
	var out io.Writer = os.Stderr
	if quiet {
		out = io.Discard
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{Level: lvl})))
}

var errUsage = errors.New("usage error")

func requireArg(args []string, n int, fn func(arg string) error) error {
	if len(args) != n {
		return errUsage
	}
	return fn(args[0])
}

type output struct{ json bool }

func (o output) line(s string) { fmt.Println(s) }

func (o output) emit(v any, text string) {
	if o.json {
		b, err := json.Marshal(v)
		if err != nil {
			slog.Error("json output", "error", err)
			return
		}
		fmt.Println(string(b))
		return
	}
	fmt.Print(text)
}

func openStore(dbPath string) (*store.Store, error) { return store.Open(dbPath) }

func buildRegistry(configPath string) (*engine.Registry, error) {
	reg := engine.NewRegistry()
	if err := registerWorkflows(reg); err != nil {
		return nil, err
	}
	if configPath != "" {
		wfs, err := engine.LoadWorkflows(configPath, defaultHandlers())
		if err != nil {
			return nil, err
		}
		for _, wf := range wfs {
			if err := reg.Register(wf); err != nil {
				return nil, err
			}
		}
	}
	return reg, nil
}

func runCmd(ctx context.Context, out output, dbPath, configPath string, timeout time.Duration, workflowName string, recoverOnStartup bool) error {
	reg, err := buildRegistry(configPath)
	if err != nil {
		return err
	}
	st, err := openStore(dbPath)
	if err != nil {
		return err
	}
	defer st.Close()

	w := &engine.Worker{Store: st, Reg: reg, RunTimeout: timeout}
	if recoverOnStartup {
		if errs, rerr := w.ResumeAllIncomplete(ctx, 0); rerr != nil {
			return rerr
		} else if len(errs) > 0 {
			slog.Warn("recover-on-startup: some runs failed to resume", "count", len(errs))
		}
	}
	runID, execErr := w.Execute(ctx, workflowName)
	if runID != 0 {
		if r, gerr := st.GetRun(runID); gerr == nil {
			out.emit(r, formatRun(r))
		}
	}
	return execErr
}

func resumeCmd(ctx context.Context, out output, dbPath, configPath string, timeout time.Duration, runIDArg string) error {
	runID, err := engine.ParseRunID(runIDArg)
	if err != nil {
		return err
	}
	reg, err := buildRegistry(configPath)
	if err != nil {
		return err
	}
	st, err := openStore(dbPath)
	if err != nil {
		return err
	}
	defer st.Close()

	w := &engine.Worker{Store: st, Reg: reg, RunTimeout: timeout}
	_, resumeErr := w.Resume(ctx, runID)
	if resumeErr != nil && !errors.Is(resumeErr, engine.ErrRunCompleted) {
		if r, gerr := st.GetRun(runID); gerr == nil {
			out.emit(r, formatRun(r))
		}
		return resumeErr
	}
	if errors.Is(resumeErr, engine.ErrRunCompleted) {
		if !out.json {
			fmt.Printf("Run %d already completed; nothing to resume\n", runID)
		}
	}
	r, err := st.GetRun(runID)
	if err != nil {
		return err
	}
	out.emit(r, formatRun(r))
	return nil
}

func recoverCmd(ctx context.Context, out output, dbPath, configPath string, timeout time.Duration, rest []string) error {
	lfs := flag.NewFlagSet("recover", flag.ContinueOnError)
	lfs.SetOutput(os.Stderr)
	lLimit := lfs.Int("limit", 0, "max runs to resume (0 = all)")
	if err := lfs.Parse(rest); err != nil {
		return errUsage
	}
	reg, err := buildRegistry(configPath)
	if err != nil {
		return err
	}
	st, err := openStore(dbPath)
	if err != nil {
		return err
	}
	defer st.Close()
	w := &engine.Worker{Store: st, Reg: reg, RunTimeout: timeout}
	errs, err := w.ResumeAllIncomplete(ctx, *lLimit)
	if err != nil {
		return err
	}
	if out.json {
		b, _ := json.Marshal(map[string]any{"errors": errs})
		fmt.Println(string(b))
	} else {
		fmt.Printf("recovered; %d error(s)\n", len(errs))
		for id, e := range errs {
			fmt.Printf("  run %d: %v\n", id, e)
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%d run(s) failed to resume", len(errs))
	}
	return nil
}

func statusCmd(out output, dbPath, runIDArg string) error {
	runID, err := engine.ParseRunID(runIDArg)
	if err != nil {
		return err
	}
	st, err := openStore(dbPath)
	if err != nil {
		return err
	}
	defer st.Close()
	r, err := st.GetRun(runID)
	if err != nil {
		return err
	}
	out.emit(r, formatRun(r))
	return nil
}

func listCmd(out output, dbPath string, rest []string) error {
	lfs := flag.NewFlagSet("list", flag.ContinueOnError)
	lfs.SetOutput(os.Stderr)
	lStatus := lfs.String("status", "", "filter by run status")
	lLimit := lfs.Int("limit", 50, "max runs")
	lOffset := lfs.Int("offset", 0, "offset")
	if err := lfs.Parse(rest); err != nil {
		return errUsage
	}
	if lfs.NArg() != 0 {
		return errUsage
	}
	if *lStatus != "" && !validStatus(*lStatus) {
		return fmt.Errorf("unknown status %q (want pending/running/completed/failed)", *lStatus)
	}
	st, err := openStore(dbPath)
	if err != nil {
		return err
	}
	defer st.Close()
	runs, err := st.ListRuns(*lStatus, *lLimit, *lOffset)
	if err != nil {
		return err
	}
	if out.json {
		b, _ := json.Marshal(runs)
		fmt.Println(string(b))
		return nil
	}
	if len(runs) == 0 {
		fmt.Println("no runs")
		return nil
	}
	for _, r := range runs {
		fmt.Printf("Run %d (%s): %s  [%s]\n", r.ID, r.Workflow, r.Status, r.CreatedAt)
	}
	return nil
}

func deleteCmd(out output, dbPath, runIDArg string) error {
	runID, err := engine.ParseRunID(runIDArg)
	if err != nil {
		return err
	}
	st, err := openStore(dbPath)
	if err != nil {
		return err
	}
	defer st.Close()
	if err := st.DeleteRun(runID); err != nil {
		return err
	}
	out.emit(map[string]any{"deleted": runID}, fmt.Sprintf("deleted run %d\n", runID))
	return nil
}

func workflowsCmd(out output, configPath string) error {
	reg, err := buildRegistry(configPath)
	if err != nil {
		return err
	}
	names := reg.List()
	if out.json {
		b, _ := json.Marshal(names)
		fmt.Println(string(b))
		return nil
	}
	for _, n := range names {
		fmt.Println(n)
	}
	return nil
}

func validStatus(s string) bool {
	switch s {
	case "pending", "running", "completed", "failed", "compensated", "cancelled", "timed_out", "waiting", "skipped":
		return true
	}
	return false
}

func formatRun(r store.Run) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Run %d (%s): %s\n", r.ID, r.Workflow, r.Status)
	if r.StartedAt != "" {
		fmt.Fprintf(&b, "  started:  %s\n", r.StartedAt)
	}
	if r.FinishedAt != "" {
		fmt.Fprintf(&b, "  finished: %s\n", r.FinishedAt)
	}
	if r.LastError != "" {
		fmt.Fprintf(&b, "  error:    %s\n", r.LastError)
	}
	for _, st := range r.Steps {
		line := fmt.Sprintf("  [%2d] %-20s %s", st.Index, st.Name, st.Status)
		if st.Attempts > 0 {
			line += fmt.Sprintf(" (attempts=%d)", st.Attempts)
		}
		b.WriteString(line + "\n")
		if st.LastError != "" {
			fmt.Fprintf(&b, "       last error: %s\n", st.LastError)
		}
		if st.Output != "" {
			fmt.Fprintf(&b, "       output: %s\n", st.Output)
		}
	}
	return b.String()
}

func eventsCmd(out output, dbPath, runIDArg string) error {
	runID, err := engine.ParseRunID(runIDArg)
	if err != nil {
		return err
	}
	st, err := openStore(dbPath)
	if err != nil {
		return err
	}
	defer st.Close()
	evs, err := st.ListEvents(runID)
	if err != nil {
		return err
	}
	if out.json {
		b, _ := json.Marshal(evs)
		fmt.Println(string(b))
		return nil
	}
	for _, e := range evs {
		line := fmt.Sprintf("%-18s run=%d", e.Kind, e.RunID)
		if e.Step != "" {
			line += " step=" + e.Step
		}
		if e.Attempt > 0 {
			line += fmt.Sprintf(" attempt=%d", e.Attempt)
		}
		if e.Error != "" {
			line += " error=" + e.Error
		}
		fmt.Println(line)
	}
	return nil
}

func recoverFailedCmd(ctx context.Context, out output, dbPath, configPath string, timeout time.Duration, rest []string) error {
	reg, err := buildRegistry(configPath)
	if err != nil {
		return err
	}
	st, err := openStore(dbPath)
	if err != nil {
		return err
	}
	defer st.Close()
	w := &engine.Worker{Store: st, Reg: reg, RunTimeout: timeout}
	errs, err := w.RecoverFailed(ctx, 0)
	if err != nil {
		return err
	}
	if out.json {
		b, _ := json.Marshal(map[string]any{"errors": errs})
		fmt.Println(string(b))
	} else {
		fmt.Printf("recover-failed; %d error(s)\n", len(errs))
		for id, e := range errs {
			fmt.Printf("  run %d: %v\n", id, e)
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%d run(s) failed to recover", len(errs))
	}
	return nil
}

func dlqCmd(out output, dbPath string, rest []string) error {
	st, err := openStore(dbPath)
	if err != nil {
		return err
	}
	defer st.Close()
	letters, err := st.ListDeadLetters(100)
	if err != nil {
		return err
	}
	if out.json {
		b, _ := json.Marshal(letters)
		fmt.Println(string(b))
		return nil
	}
	if len(letters) == 0 {
		fmt.Println("no dead letters")
		return nil
	}
	for _, d := range letters {
		fmt.Printf("dlq=%d run=%d %s step=%s(%d) attempts=%d reason=%s error=%s\n",
			d.ID, d.RunID, d.Workflow, d.Step, d.StepIndex, d.Attempts, d.Reason, d.Error)
	}
	return nil
}

func healthCmd(dbPath string) error {
	st, err := openStore(dbPath)
	if err != nil {
		return err
	}
	defer st.Close()
	if err := st.Ping(context.Background()); err != nil {
		return err
	}
	fmt.Println("ok")
	return nil
}

func schemaVersionCmd(out output, dbPath string) error {
	st, err := openStore(dbPath)
	if err != nil {
		return err
	}
	defer st.Close()
	versions, err := st.SchemaVersion()
	if err != nil {
		return err
	}
	if out.json {
		b, _ := json.Marshal(versions)
		fmt.Println(string(b))
		return nil
	}
	for _, v := range versions {
		fmt.Println(v)
	}
	return nil
}

func resumeFlagCmd(ctx context.Context, out output, dbPath, configPath string, timeout time.Duration, rest []string) error {
	rfs := flag.NewFlagSet("resume", flag.ContinueOnError)
	rfs.SetOutput(os.Stderr)
	force := rfs.Bool("force", false, "skip workflow version and definition checks")
	if err := rfs.Parse(rest); err != nil {
		return errUsage
	}
	if rfs.NArg() != 1 {
		return errUsage
	}
	runID, err := engine.ParseRunID(rfs.Arg(0))
	if err != nil {
		return err
	}
	reg, err := buildRegistry(configPath)
	if err != nil {
		return err
	}
	st, err := openStore(dbPath)
	if err != nil {
		return err
	}
	defer st.Close()
	w := &engine.Worker{Store: st, Reg: reg, RunTimeout: timeout, Force: *force}
	_, resumeErr := w.Resume(ctx, runID)
	if resumeErr != nil && !errors.Is(resumeErr, engine.ErrRunCompleted) {
		if r, ge := st.GetRun(runID); ge == nil {
			out.emit(r, formatRun(r))
		}
		return resumeErr
	}
	r, err := st.GetRun(runID)
	if err != nil {
		return err
	}
	out.emit(r, formatRun(r))
	return nil
}
