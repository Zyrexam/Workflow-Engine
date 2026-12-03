package store

import "fmt"

type EventRecord struct {
	ID          int64  `json:"id"`
	RunID       int64  `json:"run_id"`
	Kind        string `json:"kind"`
	Workflow    string `json:"workflow,omitempty"`
	Step        string `json:"step,omitempty"`
	StepIndex   int    `json:"step_index,omitempty"`
	Attempt     int    `json:"attempt,omitempty"`
	MaxAttempts int    `json:"max_attempts,omitempty"`
	DurationNS  int64  `json:"duration_ns,omitempty"`
	BackoffNS   int64  `json:"backoff_ns,omitempty"`
	Error       string `json:"error,omitempty"`
	CreatedAt   string `json:"created_at"`
}

func (s *Store) RecordEvent(runID int64, kind, workflow, step string, stepIndex, attempt, maxAttempts int, durationNS, backoffNS int64, errString string) error {
	var v any
	if errString != "" {
		v = errString
	}
	_, err := s.db.Exec(`INSERT INTO events (run_id, kind, workflow, step, step_index, attempt, max_attempts, duration_ns, backoff_ns, error) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		runID, kind, workflow, step, stepIndex, attempt, maxAttempts, durationNS, backoffNS, v)
	if err != nil {
		return fmt.Errorf("record event: %w", err)
	}
	return nil
}

func (s *Store) ListEvents(runID int64) ([]EventRecord, error) {
	rows, err := s.db.Query(`SELECT id, run_id, kind, COALESCE(workflow,''), COALESCE(step,''), step_index, attempt, max_attempts, duration_ns, backoff_ns, COALESCE(error,''), COALESCE(created_at,'') FROM events WHERE run_id = ? ORDER BY id`, runID)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	defer rows.Close()
	var out []EventRecord
	for rows.Next() {
		var e EventRecord
		if err := rows.Scan(&e.ID, &e.RunID, &e.Kind, &e.Workflow, &e.Step, &e.StepIndex, &e.Attempt, &e.MaxAttempts, &e.DurationNS, &e.BackoffNS, &e.Error, &e.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
