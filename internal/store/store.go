package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

var ErrRunNotFound = errors.New("run not found")
var ErrStaleLease = errors.New("stale lease")

type RunStatus string

const (
	RunStatusPending     RunStatus = "pending"
	RunStatusRunning     RunStatus = "running"
	RunStatusCompleted   RunStatus = "completed"
	RunStatusFailed      RunStatus = "failed"
	RunStatusCompensated RunStatus = "compensated"
	RunStatusCancelled   RunStatus = "cancelled"
	RunStatusTimedOut    RunStatus = "timed_out"
	RunStatusWaiting     RunStatus = "waiting"
)

type StepStatus string

const (
	StepStatusPending     StepStatus = "pending"
	StepStatusRunning     StepStatus = "running"
	StepStatusCompleted   StepStatus = "completed"
	StepStatusFailed      StepStatus = "failed"
	StepStatusCompensated StepStatus = "compensated"
	StepStatusCancelled   StepStatus = "cancelled"
	StepStatusTimedOut    StepStatus = "timed_out"
	StepStatusSkipped     StepStatus = "skipped"
	StepStatusWaiting     StepStatus = "waiting"
)

type Run struct {
	ID              int64     `json:"id"`
	Workflow        string    `json:"workflow"`
	Status          RunStatus `json:"status"`
	CreatedAt       string    `json:"created_at"`
	UpdatedAt       string    `json:"updated_at"`
	StartedAt       string    `json:"started_at,omitempty"`
	FinishedAt      string    `json:"finished_at,omitempty"`
	LastError       string    `json:"last_error,omitempty"`
	WorkflowVersion string    `json:"workflow_version,omitempty"`
	Definition      string    `json:"definition,omitempty"`
	Steps           []StepRun `json:"steps"`
}

type StepRun struct {
	ID         int64      `json:"id"`
	RunID      int64      `json:"run_id"`
	Index      int        `json:"index"`
	Name       string     `json:"name"`
	Status     StepStatus `json:"status"`
	Attempts   int        `json:"attempts"`
	LastError  string     `json:"last_error,omitempty"`
	Output     string     `json:"output,omitempty"` // raw JSON written by the step, if any
	StartedAt  string     `json:"started_at,omitempty"`
	FinishedAt string     `json:"finished_at,omitempty"`
}

type Store struct {
	db *sql.DB
}

func Open(path string) (*Store, error) {
	if dir := filepath.Dir(path); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create db dir: %w", err)
		}
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open store: %w", err)
	}
	db.SetMaxOpenConns(1)
	for _, pragma := range []string{
		`PRAGMA journal_mode=WAL;`,
		`PRAGMA busy_timeout=5000;`,
		`PRAGMA foreign_keys=ON;`,
		`PRAGMA synchronous=NORMAL;`,
	} {
		if _, err := db.Exec(pragma); err != nil {
			db.Close()
			return nil, fmt.Errorf("apply %s: %w", pragma, err)
		}
	}
	if err := initSchema(db); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

func initSchema(db *sql.DB) error {
	if _, err := db.Exec(`
CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY, applied_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS runs (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	workflow TEXT NOT NULL,
	status TEXT NOT NULL,
	workflow_version TEXT, definition TEXT,
	created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
	updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
	started_at DATETIME,
	finished_at DATETIME,
	last_error TEXT,
	lease_token TEXT,
	lease_expires_at DATETIME,
	lease_owner TEXT,
	claim_version INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS steps (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	run_id INTEGER NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
	idx INTEGER NOT NULL,
	name TEXT NOT NULL,
	status TEXT NOT NULL,
	attempts INTEGER NOT NULL DEFAULT 0,
	last_error TEXT,
	output TEXT,
	started_at DATETIME,
	finished_at DATETIME
);
CREATE TABLE IF NOT EXISTS events (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	run_id INTEGER NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
	kind TEXT NOT NULL, workflow TEXT, step TEXT, step_index INTEGER,
	attempt INTEGER, max_attempts INTEGER, duration_ns INTEGER, backoff_ns INTEGER, error TEXT,
	created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_events_run ON events(run_id, id);
CREATE TABLE IF NOT EXISTS dlq (
	id INTEGER PRIMARY KEY AUTOINCREMENT, run_id INTEGER NOT NULL, workflow TEXT, step TEXT,
	step_index INTEGER, attempts INTEGER, reason TEXT, error TEXT, created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_dlq_run ON dlq(run_id);
`); err != nil {
		return fmt.Errorf("init schema: %w", err)
	}

	stepMigrations := []migration{
		{column: "attempts", addDDL: `ALTER TABLE steps ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0`},
		{column: "last_error", addDDL: `ALTER TABLE steps ADD COLUMN last_error TEXT`},
		{column: "output", addDDL: `ALTER TABLE steps ADD COLUMN output TEXT`},
		{column: "started_at", addDDL: `ALTER TABLE steps ADD COLUMN started_at DATETIME`},
		{column: "finished_at", addDDL: `ALTER TABLE steps ADD COLUMN finished_at DATETIME`},
	}
	if err := migrate(db, "steps", stepMigrations); err != nil {
		return err
	}
	runMigrations := []migration{
		{column: "lease_token", addDDL: `ALTER TABLE runs ADD COLUMN lease_token TEXT`},
		{column: "lease_expires_at", addDDL: `ALTER TABLE runs ADD COLUMN lease_expires_at DATETIME`},
		{column: "lease_owner", addDDL: `ALTER TABLE runs ADD COLUMN lease_owner TEXT`},
		{column: "claim_version", addDDL: `ALTER TABLE runs ADD COLUMN claim_version INTEGER NOT NULL DEFAULT 0`},
		{column: "started_at", addDDL: `ALTER TABLE runs ADD COLUMN started_at DATETIME`},
		{column: "finished_at", addDDL: `ALTER TABLE runs ADD COLUMN finished_at DATETIME`},
		{column: "last_error", addDDL: `ALTER TABLE runs ADD COLUMN last_error TEXT`},
		{column: "workflow_version", addDDL: `ALTER TABLE runs ADD COLUMN workflow_version TEXT`},
		{column: "definition", addDDL: `ALTER TABLE runs ADD COLUMN definition TEXT`},
	}
	if err := migrate(db, "runs", runMigrations); err != nil {
		return err
	}
	if _, err := db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_steps_run_order ON steps(run_id, idx)`); err != nil {
		return fmt.Errorf("init unique index: %w", err)
	}
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_runs_status ON runs(status)`); err != nil {
		return fmt.Errorf("init status index: %w", err)
	}
	return nil
}

type migration struct {
	column string
	addDDL string
}

func migrate(db *sql.DB, table string, migrations []migration) error {
	cols, err := tableColumns(db, table)
	if err != nil {
		return err
	}
	for _, m := range migrations {
		version := table + "." + m.column
		if applied(db, version) {
			continue
		}
		if !cols[m.column] {
			if _, err := db.Exec(m.addDDL); err != nil {
				return fmt.Errorf("migrate %s: add %s: %w", table, m.column, err)
			}
		}
		if err := markApplied(db, version); err != nil {
			return err
		}
	}
	return nil
}

func tableColumns(db *sql.DB, table string) (map[string]bool, error) {
	rows, err := db.Query(`PRAGMA table_info(` + table + `)`)
	if err != nil {
		return nil, fmt.Errorf("table_info %s: %w", table, err)
	}
	defer rows.Close()
	cols := make(map[string]bool)
	for rows.Next() {
		var cid int
		var name, typ string
		var notNull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notNull, &dflt, &pk); err != nil {
			return nil, fmt.Errorf("scan table_info: %w", err)
		}
		cols[name] = true
	}
	return cols, rows.Err()
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

func (s *Store) CreateRun(workflow string, stepNames []string, extras ...string) (int64, error) {
	version, definition := "", ""
	if len(extras) > 0 {
		version = extras[0]
	}
	if len(extras) > 1 {
		definition = extras[1]
	}
	tx, err := s.db.Begin()
	if err != nil {
		return 0, fmt.Errorf("create run: %w", err)
	}
	defer tx.Rollback()

	res, err := tx.Exec(`INSERT INTO runs (workflow, status, workflow_version, definition) VALUES (?, ?, ?, ?)`, workflow, RunStatusPending, version, definition)
	if err != nil {
		return 0, fmt.Errorf("insert run: %w", err)
	}
	runID, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("run id: %w", err)
	}
	for i, name := range stepNames {
		if _, err := tx.Exec(`INSERT INTO steps (run_id, idx, name, status) VALUES (?, ?, ?, ?)`,
			runID, i, name, StepStatusPending); err != nil {
			return 0, fmt.Errorf("insert step %q: %w", name, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("create run: commit: %w", err)
	}
	return runID, nil
}

func (s *Store) DeleteRun(runID int64) error {
	res, err := s.db.Exec(`DELETE FROM runs WHERE id = ?`, runID)
	if err != nil {
		return fmt.Errorf("delete run: %w", err)
	}
	return requireRow("run", runID, res)
}

func (s *Store) AcquireLease(runID int64, owner string) (token string, ok bool, err error) {
	token = newToken()
	res, err := s.db.Exec(`UPDATE runs SET lease_token = ?, lease_owner = ?, lease_expires_at = datetime('now','+30 seconds'), updated_at = CURRENT_TIMESTAMP
		WHERE id = ? AND (lease_expires_at IS NULL OR lease_expires_at < CURRENT_TIMESTAMP OR lease_token IS NULL)`,
		token, owner, runID)
	if err != nil {
		return "", false, fmt.Errorf("acquire lease: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return "", false, err
	}
	return token, n > 0, nil
}

func (s *Store) RenewLease(runID int64, token string, ttlSeconds int) (bool, error) {
	if ttlSeconds <= 0 {
		ttlSeconds = 30
	}
	res, err := s.db.Exec(`UPDATE runs SET lease_expires_at = datetime('now','+' || ? || ' seconds'), updated_at = CURRENT_TIMESTAMP
		WHERE id = ? AND lease_token = ?`, ttlSeconds, runID, token)
	if err != nil {
		return false, fmt.Errorf("renew lease: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (s *Store) ReleaseLease(runID int64, token string) error {
	_, err := s.db.Exec(`UPDATE runs SET lease_token = NULL, lease_owner = NULL, lease_expires_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
		WHERE id = ? AND lease_token = ?`, runID, token)
	if err != nil {
		return fmt.Errorf("release lease: %w", err)
	}
	return nil
}

func (s *Store) ClaimRunForResume(runID int64, args ...string) (bool, error) {
	owner := fmt.Sprintf("worker-%d", os.Getpid())
	if len(args) > 0 && args[0] != "" {
		owner = args[0]
	}
	token := newToken()
	if len(args) > 1 && args[1] != "" {
		token = args[1]
	}
	ctx := context.Background()

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return false, fmt.Errorf("claim run: %w", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return false, fmt.Errorf("claim run: begin: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			conn.ExecContext(ctx, `ROLLBACK`)
		}
	}()

	var (
		version        int64
		status         string
		leaseToken     sql.NullString
		leaseOwner     sql.NullString
		leaseExpiresAt sql.NullString
	)
	err = conn.QueryRowContext(ctx, `SELECT claim_version, status, COALESCE(lease_token,''), COALESCE(lease_owner,''), COALESCE(lease_expires_at,'') FROM runs WHERE id = ?`, runID).
		Scan(&version, &status, &leaseToken, &leaseOwner, &leaseExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("claim run: %w: %d", ErrRunNotFound, runID)
	}
	if err != nil {
		return false, fmt.Errorf("claim run: read: %w", err)
	}
	switch RunStatus(status) {
	case RunStatusPending, RunStatusRunning, RunStatusFailed, RunStatusCancelled, RunStatusTimedOut:
	default:
		return false, nil // not resumable (e.g. completed)
	}
	if !leaseAvailable(leaseToken.String, leaseOwner.String, leaseExpiresAt.String, token) {
		return false, nil // actively held by a different live owner
	}

	res, err := conn.ExecContext(ctx, `UPDATE runs
		SET status = ?, lease_token = ?, lease_owner = ?, lease_expires_at = datetime('now','+30 seconds'), updated_at = CURRENT_TIMESTAMP, claim_version = claim_version + 1,
		started_at = COALESCE(started_at, CURRENT_TIMESTAMP), finished_at = NULL, last_error = NULL
		WHERE id = ? AND claim_version = ?`,
		RunStatusRunning, token, owner, runID, version)
	if err != nil {
		return false, fmt.Errorf("claim run: update: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if n != 1 {
		return false, nil
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		return false, fmt.Errorf("claim run: commit: %w", err)
	}
	committed = true
	return true, nil
}

func leaseAvailable(token, holderOwner, expiresAt, claimantToken string) bool {
	if token == "" {
		return true
	}
	if token == claimantToken {
		return true
	}
	if expiresAt != "" && !timestampAfter(expiresAt, time.Now()) {
		return true
	}
	if !ownerAlive(holderOwner) {
		return true
	}
	return false
}

func timestampAfter(s string, ref time.Time) bool {
	for _, layout := range []string{"2006-01-02 15:04:05", time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.After(ref.UTC())
		}
	}
	return false // unknown format -> treat as expired
}

func ownerAlive(owner string) bool {
	pidStr := strings.TrimSpace(strings.TrimPrefix(owner, "worker-"))
	if pidStr == "" {
		return false
	}
	pid, err := strconv.Atoi(pidStr)
	if err != nil || pid <= 0 {
		return false
	}
	return processAlive(pid)
}

func (s *Store) SetRunStatus(runID int64, status RunStatus, tokens ...string) error {
	terminal := status == RunStatusCompleted || status == RunStatusFailed || status == RunStatusCompensated || status == RunStatusCancelled || status == RunStatusTimedOut
	query := `
UPDATE runs SET
	status = ?,
	updated_at = CURRENT_TIMESTAMP,
	started_at = CASE WHEN ? = ? THEN COALESCE(started_at, CURRENT_TIMESTAMP) ELSE started_at END,
	finished_at = CASE WHEN ? THEN CURRENT_TIMESTAMP ELSE NULL END,
	lease_token = CASE WHEN ? THEN NULL ELSE lease_token END,
	lease_owner = CASE WHEN ? THEN NULL ELSE lease_owner END,
	lease_expires_at = CASE WHEN ? THEN CURRENT_TIMESTAMP ELSE lease_expires_at END,
	last_error = CASE WHEN ? THEN last_error ELSE NULL END
WHERE id = ?`
	args := []any{
		status,
		string(status), string(RunStatusRunning),
		terminal,
		terminal,
		terminal,
		terminal,
		status == RunStatusFailed,
		runID,
	}
	if len(tokens) > 0 && tokens[0] != "" {
		query += " AND lease_token = ?"
		args = append(args, tokens[0])
	}
	res, err := s.db.Exec(query, args...)
	if err != nil {
		return fmt.Errorf("set run status: %w", err)
	}
	return requireRow("run", runID, res)
}

func (s *Store) SetRunError(runID int64, msg string, tokens ...string) error {
	query := `UPDATE runs SET last_error = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?`
	args := []any{msg, runID}
	if len(tokens) > 0 && tokens[0] != "" {
		query += " AND lease_token = ?"
		args = append(args, tokens[0])
	}
	res, err := s.db.Exec(query, args...)
	if err != nil {
		return fmt.Errorf("set run error: %w", err)
	}
	return requireRow("run", runID, res)
}

func (s *Store) SetStepStatus(runID int64, stepIndex int, status StepStatus, tokens ...string) error {
	query := `UPDATE steps SET status = ? WHERE run_id = ? AND idx = ?`
	args := []any{status, runID, stepIndex}
	if len(tokens) > 0 && tokens[0] != "" {
		query += ` AND EXISTS (SELECT 1 FROM runs WHERE runs.id = steps.run_id AND runs.lease_token = ?)`
		args = append(args, tokens[0])
	}
	res, err := s.db.Exec(query, args...)
	if err != nil {
		return fmt.Errorf("set step status: %w", err)
	}
	return requireRow("step", stepIndex, res)
}

func (s *Store) SetStepProgress(runID int64, stepIndex int, status StepStatus, attempts int, lastError string, tokens ...string) error {
	query := `
UPDATE steps SET
	status = ?,
	attempts = MAX(attempts, ?),
	last_error = ?,
	started_at = CASE WHEN ? = ? THEN COALESCE(started_at, CURRENT_TIMESTAMP) ELSE started_at END,
	finished_at = CASE WHEN ? IN (?, ?, ?, ?, ?, ?) THEN CURRENT_TIMESTAMP WHEN ? IN (?, ?, ?) THEN NULL ELSE finished_at END
WHERE run_id = ? AND idx = ?`
	args := []any{
		status, attempts, lastError,
		string(status), string(StepStatusRunning),
		string(status), string(StepStatusCompleted), string(StepStatusFailed), string(StepStatusCancelled), string(StepStatusTimedOut), string(StepStatusCompensated), string(StepStatusSkipped),
		string(status), string(StepStatusPending), string(StepStatusRunning), string(StepStatusWaiting),
		runID, stepIndex,
	}
	if len(tokens) > 0 && tokens[0] != "" {
		query += ` AND EXISTS (SELECT 1 FROM runs WHERE runs.id = steps.run_id AND runs.lease_token = ?)`
		args = append(args, tokens[0])
	}
	res, err := s.db.Exec(query, args...)
	if err != nil {
		return fmt.Errorf("set step progress: %w", err)
	}
	if err := requireRow("step", stepIndex, res); err != nil {
		return err
	}
	if len(tokens) > 0 && tokens[0] != "" {
		_, err := s.db.Exec(`UPDATE runs SET lease_expires_at = datetime('now','+30 seconds'), updated_at = CURRENT_TIMESTAMP WHERE id = ? AND lease_token = ?`, runID, tokens[0])
		if err != nil {
			return fmt.Errorf("renew step lease: %w", err)
		}
	}
	return nil
}

func (s *Store) SetStepOutput(runID int64, stepIndex int, output string, tokens ...string) error {
	var v any
	if output != "" {
		v = output
	}
	query := `UPDATE steps SET output = ? WHERE run_id = ? AND idx = ?`
	args := []any{v, runID, stepIndex}
	if len(tokens) > 0 && tokens[0] != "" {
		query += ` AND EXISTS (SELECT 1 FROM runs WHERE runs.id = steps.run_id AND runs.lease_token = ?)`
		args = append(args, tokens[0])
	}
	res, err := s.db.Exec(query, args...)
	if err != nil {
		return fmt.Errorf("set step output: %w", err)
	}
	return requireRow("step", stepIndex, res)
}

func (s *Store) CompleteStep(runID int64, stepIndex int, attempts int, output string, tokens ...string) error {
	var v any
	if output != "" {
		v = output
	}
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("complete step: %w", err)
	}
	defer tx.Rollback()
	query := `UPDATE steps SET status=?, attempts=MAX(attempts,?), last_error='', output=?, started_at=COALESCE(started_at,CURRENT_TIMESTAMP), finished_at=CURRENT_TIMESTAMP WHERE run_id=? AND idx=?`
	args := []any{StepStatusCompleted, attempts, v, runID, stepIndex}
	if len(tokens) > 0 && tokens[0] != "" {
		query += ` AND EXISTS (SELECT 1 FROM runs WHERE runs.id = steps.run_id AND runs.lease_token = ?)`
		args = append(args, tokens[0])
	}
	res, err := tx.Exec(query, args...)
	if err != nil {
		return fmt.Errorf("complete step: %w", err)
	}
	if err := requireRow("step", stepIndex, res); err != nil {
		return err
	}
	if len(tokens) > 0 && tokens[0] != "" {
		renewed, err := tx.Exec(`UPDATE runs SET lease_expires_at=datetime('now','+30 seconds'), updated_at=CURRENT_TIMESTAMP WHERE id=? AND lease_token=?`, runID, tokens[0])
		if err != nil {
			return fmt.Errorf("renew complete-step lease: %w", err)
		}
		n, err := renewed.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return fmt.Errorf("%w: run %d", ErrStaleLease, runID)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("complete step: commit: %w", err)
	}
	return nil
}

func (s *Store) ListRuns(status string, limit, offset int) ([]Run, error) {
	if limit <= 0 {
		limit = 50
	}
	q := `SELECT id, workflow, status, COALESCE(created_at,''), COALESCE(updated_at,''), COALESCE(started_at,''), COALESCE(finished_at,''), COALESCE(last_error,'') FROM runs`
	args := []any{}
	if status != "" {
		q += ` WHERE status = ?`
		args = append(args, status)
	}
	q += ` ORDER BY id DESC LIMIT ? OFFSET ?`
	args = append(args, limit, offset)
	rows, err := s.db.Query(q, args...)
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	defer rows.Close()
	var out []Run
	for rows.Next() {
		var r Run
		if err := rows.Scan(&r.ID, &r.Workflow, &r.Status, &r.CreatedAt, &r.UpdatedAt, &r.StartedAt, &r.FinishedAt, &r.LastError); err != nil {
			return nil, fmt.Errorf("scan run: %w", err)
		}
		r.Steps = []StepRun{}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) GetRun(runID int64) (Run, error) {
	run := Run{ID: runID, Steps: []StepRun{}}
	err := s.db.QueryRow(`SELECT workflow, status, COALESCE(created_at,''), COALESCE(updated_at,''), COALESCE(started_at,''), COALESCE(finished_at,''), COALESCE(last_error,''), COALESCE(workflow_version,''), COALESCE(definition,'') FROM runs WHERE id = ?`, runID).
		Scan(&run.Workflow, &run.Status, &run.CreatedAt, &run.UpdatedAt, &run.StartedAt, &run.FinishedAt, &run.LastError, &run.WorkflowVersion, &run.Definition)
	if errors.Is(err, sql.ErrNoRows) {
		return run, fmt.Errorf("%w: %d", ErrRunNotFound, runID)
	}
	if err != nil {
		return run, fmt.Errorf("query run: %w", err)
	}
	rows, err := s.db.Query(`SELECT id, idx, name, status, attempts, COALESCE(last_error,''), COALESCE(output,''), COALESCE(started_at,''), COALESCE(finished_at,'') FROM steps WHERE run_id = ? ORDER BY idx`, runID)
	if err != nil {
		return run, fmt.Errorf("query steps: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		st := StepRun{RunID: runID}
		if err := rows.Scan(&st.ID, &st.Index, &st.Name, &st.Status, &st.Attempts, &st.LastError, &st.Output, &st.StartedAt, &st.FinishedAt); err != nil {
			return run, fmt.Errorf("scan step: %w", err)
		}
		run.Steps = append(run.Steps, st)
	}
	return run, rows.Err()
}

func requireRow(kind string, id any, res sql.Result) error {
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%s %v not found", kind, id)
	}
	return nil
}

func newToken() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("tok-%d", os.Getpid())
	}
	return hex.EncodeToString(b[:])
}

func (s *Store) SetRunStartedAt(runID int64, ts string) error {
	_, err := s.db.Exec(`UPDATE runs SET started_at=? WHERE id=?`, ts, runID)
	return err
}

func applied(db *sql.DB, version string) bool {
	var x int
	return db.QueryRow(`SELECT 1 FROM schema_migrations WHERE version=?`, version).Scan(&x) == nil
}

func markApplied(db *sql.DB, version string) error {
	_, err := db.Exec(`INSERT OR IGNORE INTO schema_migrations (version) VALUES (?)`, version)
	return err
}

func (s *Store) SchemaVersion() ([]string, error) {
	rows, err := s.db.Query(`SELECT version FROM schema_migrations ORDER BY version`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
