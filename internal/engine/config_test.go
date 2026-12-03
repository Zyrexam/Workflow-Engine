package engine

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func okHandler(ctx context.Context) error { return nil }

func TestLoadWorkflows(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wf.json")
	os.WriteFile(path, []byte(`{
	  "workflows": [
	    {"name": "w", "timeout_seconds": 60, "steps": [
	      "fetch",
	      {"name": "transform", "timeout_seconds": 5, "max_attempts": 2}
	    ]}
	  ]
	}`), 0o644)

	handlers := map[string]StepFunc{"fetch": okHandler, "transform": okHandler}
	wfs, err := LoadWorkflows(path, handlers)
	if err != nil {
		t.Fatal(err)
	}
	if len(wfs) != 1 || wfs[0].Name != "w" || wfs[0].Timeout != 60*time.Second {
		t.Fatalf("workflow: %+v", wfs[0])
	}
	if len(wfs[0].Steps) != 2 {
		t.Fatalf("steps: %+v", wfs[0].Steps)
	}
	if wfs[0].Steps[0].Name != "fetch" || wfs[0].Steps[0].Fn == nil {
		t.Fatalf("step0: %+v", wfs[0].Steps[0])
	}
	if wfs[0].Steps[1].Timeout != 5*time.Second || wfs[0].Steps[1].MaxAttempts != 2 {
		t.Fatalf("step1: %+v", wfs[0].Steps[1])
	}
}

func TestLoadWorkflowsRejectsUnknownHandler(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wf.json")
	os.WriteFile(path, []byte(`{"workflows":[{"name":"w","steps":["nope"]}]}`), 0o644)
	if _, err := LoadWorkflows(path, map[string]StepFunc{}); err == nil {
		t.Fatal("expected unknown handler error")
	}
}

func TestLoadWorkflowsRejectsDuplicateStep(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wf.json")
	os.WriteFile(path, []byte(`{"workflows":[{"name":"w","steps":["a","a"]}]}`), 0o644)
	if _, err := LoadWorkflows(path, map[string]StepFunc{"a": okHandler}); err == nil {
		t.Fatal("expected duplicate step error")
	}
}

func TestLoadWorkflowsRejectsUnknownField(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wf.json")
	os.WriteFile(path, []byte(`{"workflows":[{"name":"w","steps":["a"],"bogus":1}]}`), 0o644)
	if _, err := LoadWorkflows(path, map[string]StepFunc{"a": okHandler}); err == nil {
		t.Fatal("expected unknown field error")
	}
}

func TestLoadWorkflowsRegisterable(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wf.json")
	os.WriteFile(path, []byte(`{"workflows":[{"name":"w","steps":["a"]}]}`), 0o644)
	wfs, err := LoadWorkflows(path, map[string]StepFunc{"a": okHandler})
	if err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry()
	for _, wf := range wfs {
		if err := reg.Register(wf); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := reg.Get("w"); !ok {
		t.Fatal("not registered")
	}
}
