// Package store persists workflow runs and per-step progress in SQLite.
//
// The schema is versioned-free: tables are created on Open and missing
// columns are added in place (forward migration). All timestamps are stored
// as UTC strings in SQLite's CURRENT_TIMESTAMP format ("YYYY-MM-DD HH:MM:SS").
//
// Concurrency: a single connection is used (SQLite serializes writes) and
// PRAGMA busy_timeout is set, so concurrent goroutines and processes sharing
// one database file are safe. Cross-process claiming is atomic.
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
	"syscall"
	"time"

	_ "modernc.org/sqlite"
)

// ErrRunNotFound is returned when a run id has no row.
var ErrRunNotFound = errors.New("run not found")

// RunStatus is the lifecycle state of a run.
type RunStatus string

const (
	RunStatusPending   RunStatus = "pending"
	RunStatusRunning   RunStatus = "running"
	RunStatusCompleted RunStatus = "completed"
	RunStatusFailed    RunStatus = "failed"
)

// StepStatus is the lifecycle state of a single step within a run.
type StepStatus string

const (
	StepStatusPending   StepStatus = "pending"
	StepStatusRunning   StepStatus = "running"
	StepStatusCompleted StepStatus = "completed"
	StepStatusFailed    StepStatus = "failed"
)

// Run is a persisted workflow run plus its per-step state.
type Run struct {
	ID         int64     `json:"id"`
	Workflow   string    `json:"workflow"`
	Status     RunStatus `json:"status"`
	CreatedAt  string    `json:"created_at"`
	UpdatedAt  string    `json:"updated_at"`
	StartedAt  string    `json:"started_at,omitempty"`
	FinishedAt string    `json:"finished_at,omitempty"`
	LastError  string    `json:"last_error,omitempty"`
	Steps      []StepRun `json:"steps"`
}

// StepRun is the persisted state of one step.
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

// Store is a handle to a SQLite database file.
type Store struct {
	db *sql.DB
}

// Open opens (creating if needed) the SQLite store at path, applies pragmas,
// and migrates the schema. Parent directories are created.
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
	// One connection: serializes in-process writes; SQLite serializes
	// cross-process writes. busy_timeout avoids spurious "database is locked".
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
CREATE TABLE IF NOT EXISTS runs (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	workflow TEXT NOT NULL,
	status TEXT NOT NULL,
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
`); err != nil {
		return fmt.Errorf("init schema: %w", err)
	}

	// Forward migrations for databases created by older versions.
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
		if cols[m.column] {
			continue
		}
		if _, err := db.Exec(m.addDDL); err != nil {
			return fmt.Errorf("migrate %s: add %s: %w", table, m.column, err)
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

// Close closes the underlying database.
func (s *Store) Close() error { return s.db.Close() }

// Ping verifies the database is reachable.
func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

// CreateRun inserts a run (pending) plus one pending step row per name in a
// single transaction (all-or-nothing).
func (s *Store) CreateRun(workflow string, stepNames []string) (int64, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return 0, fmt.Errorf("create run: %w", err)
	}
	defer tx.Rollback()

	res, err := tx.Exec(`INSERT INTO runs (workflow, status) VALUES (?, ?)`, workflow, RunStatusPending)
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

// DeleteRun removes a run and its steps (ON DELETE CASCADE).
func (s *Store) DeleteRun(runID int64) error {
	res, err := s.db.Exec(`DELETE FROM runs WHERE id = ?`, runID)
	if err != nil {
		return fmt.Errorf("delete run: %w", err)
	}
	return requireRow("run", runID, res)
}

// AcquireLease takes a lease on a run for owner. Returns false if another
// owner holds an unexpired lease. The token identifies this claim; release it
// with ReleaseLease. (Explicit resume uses ClaimRunForResume, which recovers
// stale leases.)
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

// RenewLease extends an existing lease. Returns false if the token no longer
// matches (lease was reclaimed).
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

// ReleaseLease clears a lease held under token.
func (s *Store) ReleaseLease(runID int64, token string) error {
	_, err := s.db.Exec(`UPDATE runs SET lease_token = NULL, lease_owner = NULL, lease_expires_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
		WHERE id = ? AND lease_token = ?`, runID, token)
	if err != nil {
		return fmt.Errorf("release lease: %w", err)
	}
	return nil
}

// ClaimRunForResume atomically claims a resumable run for crash recovery.
//
// Semantics (single-process durable engine; "distributed workers" is a
// non-goal): a run in pending/running/failed state is claimable. A run
// interrupted by a killed process leaves a stale lease; it is reclaimable
// because the lease has expired OR the recorded owner process is no longer
// alive. A run whose lease is currently held by a DIFFERENT LIVE owner is
// NOT claimable. Concurrent claimants are serialized under BEGIN IMMEDIATE
// and a claim_version compare-and-swap, so exactly one concurrent claimant
// wins.
//
// owner identifies the claimant (liveness identity); default
// "worker-<pid>". The claim token (random) identifies this claim for
// ReleaseLease. Returns (claimed, error); call ReleaseLease when finished.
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
	case RunStatusPending, RunStatusRunning, RunStatusFailed:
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

// leaseAvailable reports whether a claimant holding `claimantToken` may take
// a lease given current lease state. Claimable if no token, it is already
// this claim's token, the lease is expired, or the holding owner process is
// no longer alive.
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

// timestampAfter parses SQLite CURRENT_TIMESTAMP ("2006-01-02 15:04:05", UTC)
// and reports whether t is after ref.
func timestampAfter(s string, ref time.Time) bool {
	for _, layout := range []string{"2006-01-02 15:04:05", time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.After(ref.UTC())
		}
	}
	return false // unknown format -> treat as expired
}

// ownerAlive reports whether a lease-owner identity's process is still alive.
// Owners are "worker-<pid>"; unparseable owners are treated as not alive.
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

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	p, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	if err := p.Signal(syscall.Signal(0)); err == nil {
		return true
	} else if errors.Is(err, os.ErrProcessDone) {
		return false
	} else if err == syscall.EPERM {
		return true
	}
	return false
}

// SetRunStatus updates run status. Transitions into running stamp started_at
// (once); transitions into completed/failed stamp finished_at, clear the
// lease, and are terminal. Re-entering running/pending clears finished_at.
func (s *Store) SetRunStatus(runID int64, status RunStatus) error {
	terminal := status == RunStatusCompleted || status == RunStatusFailed
	res, err := s.db.Exec(`
UPDATE runs SET
	status = ?,
	updated_at = CURRENT_TIMESTAMP,
	started_at = CASE WHEN ? = ? THEN COALESCE(started_at, CURRENT_TIMESTAMP) ELSE started_at END,
	finished_at = CASE WHEN ? THEN CURRENT_TIMESTAMP ELSE NULL END,
	lease_token = CASE WHEN ? THEN NULL ELSE lease_token END,
	lease_owner = CASE WHEN ? THEN NULL ELSE lease_owner END,
	lease_expires_at = CASE WHEN ? THEN CURRENT_TIMESTAMP ELSE lease_expires_at END,
	last_error = CASE WHEN ? THEN last_error ELSE NULL END
WHERE id = ?`,
		status,
		string(status), string(RunStatusRunning),
		terminal,
		terminal,
		terminal,
		terminal,
		status == RunStatusFailed,
		runID)
	if err != nil {
		return fmt.Errorf("set run status: %w", err)
	}
	return requireRow("run", runID, res)
}

// SetRunError records the run-level last_error message.
func (s *Store) SetRunError(runID int64, msg string) error {
	res, err := s.db.Exec(`UPDATE runs SET last_error = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?`, msg, runID)
	if err != nil {
		return fmt.Errorf("set run error: %w", err)
	}
	return requireRow("run", runID, res)
}

// SetStepStatus updates only a step's status (progress fields preserved).
func (s *Store) SetStepStatus(runID int64, stepIndex int, status StepStatus) error {
	res, err := s.db.Exec(`UPDATE steps SET status = ? WHERE run_id = ? AND idx = ?`, status, runID, stepIndex)
	if err != nil {
		return fmt.Errorf("set step status: %w", err)
	}
	return requireRow("step", stepIndex, res)
}

// SetStepProgress persists a step transition: status, cumulative attempts
// (never decreases), and last error. Stamps started_at on first running and
// finished_at on completed/failed. Also renews the run lease (heartbeat) if
// one is held. Persisted attempts are not reset by a pending reset on resume.
func (s *Store) SetStepProgress(runID int64, stepIndex int, status StepStatus, attempts int, lastError string) error {
	res, err := s.db.Exec(`
UPDATE steps SET
	status = ?,
	attempts = MAX(attempts, ?),
	last_error = ?,
	started_at = CASE WHEN ? = ? THEN COALESCE(started_at, CURRENT_TIMESTAMP) ELSE started_at END,
	finished_at = CASE WHEN ? IN (?, ?) THEN CURRENT_TIMESTAMP WHEN ? IN (?, ?) THEN NULL ELSE finished_at END
WHERE run_id = ? AND idx = ?`,
		status, attempts, lastError,
		string(status), string(StepStatusRunning),
		string(status), string(StepStatusCompleted), string(StepStatusFailed),
		string(status), string(StepStatusPending), string(StepStatusRunning),
		runID, stepIndex)
	if err != nil {
		return fmt.Errorf("set step progress: %w", err)
	}
	if err := requireRow("step", stepIndex, res); err != nil {
		return err
	}
	_, _ = s.db.Exec(`UPDATE runs SET lease_expires_at = datetime('now','+30 seconds'), updated_at = CURRENT_TIMESTAMP WHERE id = ? AND lease_token IS NOT NULL`, runID)
	return nil
}

// SetStepOutput stores a step's output (raw JSON string; "" clears it).
func (s *Store) SetStepOutput(runID int64, stepIndex int, output string) error {
	var v any
	if output != "" {
		v = output
	}
	res, err := s.db.Exec(`UPDATE steps SET output = ? WHERE run_id = ? AND idx = ?`, v, runID, stepIndex)
	if err != nil {
		return fmt.Errorf("set step output: %w", err)
	}
	return requireRow("step", stepIndex, res)
}

// ListRuns returns runs (without steps) newest first. status filter is
// optional; limit<=0 defaults to 50; offset pages.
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

// GetRun returns a run and its steps ordered by index. ErrRunNotFound if the
// id is unknown.
func (s *Store) GetRun(runID int64) (Run, error) {
	run := Run{ID: runID, Steps: []StepRun{}}
	err := s.db.QueryRow(`SELECT workflow, status, COALESCE(created_at,''), COALESCE(updated_at,''), COALESCE(started_at,''), COALESCE(finished_at,''), COALESCE(last_error,'') FROM runs WHERE id = ?`, runID).
		Scan(&run.Workflow, &run.Status, &run.CreatedAt, &run.UpdatedAt, &run.StartedAt, &run.FinishedAt, &run.LastError)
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
