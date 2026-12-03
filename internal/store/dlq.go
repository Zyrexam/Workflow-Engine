package store

import "fmt"

const (
	DLQExhausted    = "exhausted"
	DLQNonRetryable = "non_retryable"
	DLQCanceled     = "canceled"
	DLQBackoff      = "backoff_canceled"
	DLQOutput       = "output"
)

type DeadLetter struct {
	ID        int64  `json:"id"`
	RunID     int64  `json:"run_id"`
	Workflow  string `json:"workflow"`
	Step      string `json:"step"`
	StepIndex int    `json:"step_index"`
	Attempts  int    `json:"attempts"`
	Reason    string `json:"reason"`
	Error     string `json:"error"`
	CreatedAt string `json:"created_at"`
}

func (s *Store) RecordDeadLetter(runID int64, workflow, step string, stepIndex, attempts int, reason, errStr string) error {
	_, err := s.db.Exec(`INSERT INTO dlq (run_id, workflow, step, step_index, attempts, reason, error) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		runID, workflow, step, stepIndex, attempts, reason, errStr)
	if err != nil {
		return fmt.Errorf("record dead letter: %w", err)
	}
	return nil
}

func (s *Store) ListDeadLetters(limit int) ([]DeadLetter, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.db.Query(`SELECT id, run_id, workflow, step, step_index, attempts, reason, COALESCE(error,''), COALESCE(created_at,'') FROM dlq ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("list dead letters: %w", err)
	}
	defer rows.Close()
	var out []DeadLetter
	for rows.Next() {
		var d DeadLetter
		if err := rows.Scan(&d.ID, &d.RunID, &d.Workflow, &d.Step, &d.StepIndex, &d.Attempts, &d.Reason, &d.Error, &d.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

func (s *Store) ListDeadLettersForRun(runID int64) ([]DeadLetter, error) {
	rows, err := s.db.Query(`SELECT id, run_id, workflow, step, step_index, attempts, reason, COALESCE(error,''), COALESCE(created_at,'') FROM dlq WHERE run_id=? ORDER BY id`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DeadLetter
	for rows.Next() {
		var d DeadLetter
		if err := rows.Scan(&d.ID, &d.RunID, &d.Workflow, &d.Step, &d.StepIndex, &d.Attempts, &d.Reason, &d.Error, &d.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

func (s *Store) GetDeadLetter(id int64) (DeadLetter, error) {
	var d DeadLetter
	err := s.db.QueryRow(`SELECT id, run_id, workflow, step, step_index, attempts, reason, COALESCE(error,''), COALESCE(created_at,'') FROM dlq WHERE id=?`, id).
		Scan(&d.ID, &d.RunID, &d.Workflow, &d.Step, &d.StepIndex, &d.Attempts, &d.Reason, &d.Error, &d.CreatedAt)
	return d, err
}

func (s *Store) DeleteDeadLetter(id int64) error {
	_, err := s.db.Exec(`DELETE FROM dlq WHERE id=?`, id)
	return err
}
