package engine

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"
)

// stepConfig accepts either a bare string ("step-name") or an object:
// {"name": "...", "timeout_seconds": N, "max_attempts": N}. The step NAME is
// the handler key; handler functions are provided by the embedding app.
type stepConfig struct {
	Name        string
	Timeout     int
	MaxAttempts int
}

func (s *stepConfig) UnmarshalJSON(data []byte) error {
	var str string
	if err := json.Unmarshal(data, &str); err == nil {
		s.Name = str
		return nil
	}
	type alias struct {
		Name        string `json:"name"`
		Timeout     int    `json:"timeout_seconds"`
		MaxAttempts int    `json:"max_attempts"`
	}
	var a alias
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&a); err != nil {
		return err
	}
	s.Name = a.Name
	s.Timeout = a.Timeout
	s.MaxAttempts = a.MaxAttempts
	return nil
}

type workflowConfig struct {
	Workflows []struct {
		Name    string       `json:"name"`
		Steps   []stepConfig `json:"steps"`
		Timeout int          `json:"timeout_seconds"`
	} `json:"workflows"`
}

// LoadWorkflows reads a JSON workflow config. Each step name must have a
// matching handler in handlers. Returns validated Workflows ready to Register.
func LoadWorkflows(path string, handlers map[string]StepFunc) ([]Workflow, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read workflow config %q: %w", path, err)
	}

	var cfg workflowConfig
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("parse workflow config %q: %w", path, err)
	}
	if err := ensureJSONEOF(dec); err != nil {
		return nil, fmt.Errorf("parse workflow config %q: %w", path, err)
	}

	out := make([]Workflow, 0, len(cfg.Workflows))
	seenWorkflows := make(map[string]bool, len(cfg.Workflows))
	for _, w := range cfg.Workflows {
		if w.Name == "" {
			return nil, fmt.Errorf("workflow with empty name in %q", path)
		}
		if seenWorkflows[w.Name] {
			return nil, fmt.Errorf("duplicate workflow %q in %q", w.Name, path)
		}
		seenWorkflows[w.Name] = true
		if len(w.Steps) == 0 {
			return nil, fmt.Errorf("workflow %q has no steps", w.Name)
		}

		steps := make([]Step, 0, len(w.Steps))
		seenSteps := make(map[string]bool, len(w.Steps))
		for _, sc := range w.Steps {
			if sc.Name == "" {
				return nil, fmt.Errorf("workflow %q has a step with no name", w.Name)
			}
			if sc.Timeout < 0 || sc.MaxAttempts < 0 {
				return nil, fmt.Errorf("workflow %q step %q has negative timeout/max_attempts", w.Name, sc.Name)
			}
			if seenSteps[sc.Name] {
				return nil, fmt.Errorf("workflow %q has duplicate step %q", w.Name, sc.Name)
			}
			seenSteps[sc.Name] = true
			fn, ok := handlers[sc.Name]
			if !ok {
				return nil, fmt.Errorf("workflow %q references unknown step handler %q", w.Name, sc.Name)
			}
			st := Step{Name: sc.Name, Fn: fn, MaxAttempts: sc.MaxAttempts}
			if sc.Timeout > 0 {
				st.Timeout = time.Duration(sc.Timeout) * time.Second
			}
			steps = append(steps, st)
		}

		wf := Workflow{Name: w.Name, Steps: steps}
		if w.Timeout < 0 {
			return nil, fmt.Errorf("workflow %q has negative timeout_seconds", w.Name)
		}
		if w.Timeout > 0 {
			wf.Timeout = time.Duration(w.Timeout) * time.Second
		}
		out = append(out, wf)
	}
	return out, nil
}

func ensureJSONEOF(dec *json.Decoder) error {
	if dec.More() {
		return fmt.Errorf("unexpected trailing data")
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return fmt.Errorf("unexpected trailing data")
		}
		return err
	}
	return nil
}
