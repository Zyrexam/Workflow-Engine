package store

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
)

func setLease(t *testing.T, s *Store, id int64, token, owner, expiresExpr, status string) {
	t.Helper()
	if _, err := s.db.Exec(`UPDATE runs SET lease_token=?, lease_owner=?, lease_expires_at=`+expiresExpr+`, status=? WHERE id=?`,
		token, owner, status, id); err != nil {
		t.Fatal(err)
	}
}

func TestClaimRunForResumeAtomicConcurrent(t *testing.T) {
	s := openTestStore(t)
	id, _ := s.CreateRun("wf", []string{"a"})
	var wins atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := s.ClaimRunForResume(id)
			if err != nil {
				t.Errorf("claim: %v", err)
				return
			}
			if ok {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("wins=%d want exactly 1", wins.Load())
	}
}

func TestClaimRunForResumeRecoversKilledProcess(t *testing.T) {
	s := openTestStore(t)
	id, _ := s.CreateRun("wf", []string{"a"})
	setLease(t, s, id, "stale-token", "worker-999999999", `datetime('now','+1 hour')`, string(RunStatusRunning))
	ok, err := s.ClaimRunForResume(id)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("killed-process stale lease not reclaimable")
	}
}

func TestClaimRunForResumeRecoversExpiredLease(t *testing.T) {
	s := openTestStore(t)
	id, _ := s.CreateRun("wf", []string{"a"})
	setLease(t, s, id, "stale-token", "worker-999999999", `datetime('now','-1 hour')`, string(RunStatusRunning))
	ok, err := s.ClaimRunForResume(id)
	if err != nil || !ok {
		t.Fatalf("expired lease not reclaimable: ok=%v err=%v", ok, err)
	}
}

func TestClaimRunForResumeBlocksLiveOwner(t *testing.T) {
	s := openTestStore(t)
	id, _ := s.CreateRun("wf", []string{"a"})
	liveOwner := "worker-" + strconv.Itoa(os.Getpid()) // our own live pid
	setLease(t, s, id, "active-token", liveOwner, `datetime('now','+1 hour')`, string(RunStatusRunning))
	ok, err := s.ClaimRunForResume(id, "worker-999999998", "some-other-token")
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("claimed a run held by a different live owner")
	}
}

func TestClaimRunForResumeCompletedNotClaimable(t *testing.T) {
	s := openTestStore(t)
	id, _ := s.CreateRun("wf", []string{"a"})
	if err := s.SetRunStatus(id, RunStatusCompleted); err != nil {
		t.Fatal(err)
	}
	ok, err := s.ClaimRunForResume(id)
	if err != nil || ok {
		t.Fatalf("completed run claimable: ok=%v err=%v", ok, err)
	}
}

func TestSetStepOutputAndLifecycle(t *testing.T) {
	s := openTestStore(t)
	id, _ := s.CreateRun("wf", []string{"a"})
	if err := s.SetStepProgress(id, 0, StepStatusRunning, 1, ""); err != nil {
		t.Fatal(err)
	}
	if err := s.SetStepOutput(id, 0, `{"x":1}`); err != nil {
		t.Fatal(err)
	}
	if err := s.SetStepProgress(id, 0, StepStatusCompleted, 1, ""); err != nil {
		t.Fatal(err)
	}
	if err := s.SetRunStatus(id, RunStatusRunning); err != nil {
		t.Fatal(err)
	}
	if err := s.SetRunStatus(id, RunStatusCompleted); err != nil {
		t.Fatal(err)
	}
	r, err := s.GetRun(id)
	if err != nil {
		t.Fatal(err)
	}
	if r.Steps[0].Output != `{"x":1}` {
		t.Fatalf("output not persisted: %+v", r.Steps[0])
	}
	if r.StartedAt == "" || r.FinishedAt == "" {
		t.Fatalf("run timestamps missing: %+v", r)
	}
	if r.Steps[0].StartedAt == "" || r.Steps[0].FinishedAt == "" {
		t.Fatalf("step timestamps missing: %+v", r.Steps[0])
	}
}

func TestDeleteRun(t *testing.T) {
	s := openTestStore(t)
	id, _ := s.CreateRun("wf", []string{"a"})
	if err := s.DeleteRun(id); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetRun(id); err == nil {
		t.Fatal("run not deleted")
	}
}

func TestCompleteStepAtomic(t *testing.T) {
	s := openTestStore(t)
	id, _ := s.CreateRun("wf", []string{"a"})
	if err := s.SetStepProgress(id, 0, StepStatusRunning, 1, "x"); err != nil {
		t.Fatal(err)
	}
	if err := s.CompleteStep(id, 0, 2, `{"k":1}`); err != nil {
		t.Fatal(err)
	}
	r, _ := s.GetRun(id)
	if r.Steps[0].Status != StepStatusCompleted {
		t.Fatalf("not completed: %+v", r.Steps[0])
	}
	if r.Steps[0].Attempts != 2 {
		t.Fatalf("attempts=%d want 2", r.Steps[0].Attempts)
	}
	if r.Steps[0].Output != `{"k":1}` {
		t.Fatalf("output=%q", r.Steps[0].Output)
	}
	if r.Steps[0].LastError != "" {
		t.Fatalf("last_error=%q", r.Steps[0].LastError)
	}
	if r.Steps[0].FinishedAt == "" {
		t.Fatal("finished_at not stamped")
	}
}

func TestClaimRunForResumeCrossStoreConcurrent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shared.db")
	s1, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	id, err := s1.CreateRun("wf", []string{"a"})
	if err != nil {
		t.Fatal(err)
	}

	var wins atomic.Int64
	var wg sync.WaitGroup
	owner := fmt.Sprintf("worker-%d", os.Getpid())
	claim := func(s *Store, i int) {
		defer wg.Done()
		ok, err := s.ClaimRunForResume(id, owner)
		if err != nil {
			t.Errorf("claim: %v", err)
			return
		}
		if ok {
			wins.Add(1)
		}
	}
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go claim(s1, i*2)
		go claim(s2, i*2+1)
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("cross-store wins=%d want 1", wins.Load())
	}
}

func TestResumeStyleOwnerAndToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.db")
	s1, _ := Open(path)
	defer s1.Close()
	s2, _ := Open(path)
	defer s2.Close()
	id, _ := s1.CreateRun("wf", []string{"a"})
	pid := os.Getpid()
	ownerA := fmt.Sprintf("worker-%d", pid)
	tokA := fmt.Sprintf("resume-%d-%s-a", id, ownerA)
	tokB := fmt.Sprintf("resume-%d-%s-b", id, ownerA)
	var wins atomic.Int64
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if ok, _ := s1.ClaimRunForResume(id, ownerA, tokA); ok {
			wins.Add(1)
		}
	}()
	go func() {
		defer wg.Done()
		if ok, _ := s2.ClaimRunForResume(id, ownerA, tokB); ok {
			wins.Add(1)
		}
	}()
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("wins=%d want 1", wins.Load())
	}
	// winner can release with its token; loser token is not stored
	_ = s1.ReleaseLease(id, tokA)
	_ = s1.ReleaseLease(id, tokB)
}

func TestStaleLeaseCannotWriteStepOrRun(t *testing.T) {
	s := openTestStore(t)
	id, err := s.CreateRun("wf", []string{"a"})
	if err != nil {
		t.Fatal(err)
	}
	token, ok, err := s.AcquireLease(id, "worker-live")
	if err != nil || !ok {
		t.Fatalf("acquire lease: ok=%v err=%v", ok, err)
	}

	if err := s.SetStepProgress(id, 0, StepStatusRunning, 1, "", "different-token"); err == nil {
		t.Fatal("stale step progress was accepted")
	}
	if err := s.CompleteStep(id, 0, 1, `{"x":1}`, "different-token"); err == nil {
		t.Fatal("stale step completion was accepted")
	}
	if err := s.SetRunStatus(id, RunStatusCompleted, "different-token"); err == nil {
		t.Fatal("stale run completion was accepted")
	}

	if err := s.SetStepProgress(id, 0, StepStatusRunning, 1, "", token); err != nil {
		t.Fatal(err)
	}
	if err := s.CompleteStep(id, 0, 1, `{"x":1}`, token); err != nil {
		t.Fatal(err)
	}
}
