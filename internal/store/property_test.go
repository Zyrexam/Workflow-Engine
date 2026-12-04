package store

import (
	"strconv"
	"testing"
	"testing/quick"
	"time"
)

func checkProp(t *testing.T, name string, f any) {
	t.Helper()
	if err := quick.Check(f, &quick.Config{MaxCount: 100}); err != nil {
		t.Fatalf("property %s violated: %v", name, err)
	}
}

func TestPropAttemptsMonotonic(t *testing.T) {
	s := openTestStore(t)
	checkProp(t, "attempts.MAX.neverDecrease", func(seq []int) bool {
		id, err := s.CreateRun("wf", []string{"a"})
		if err != nil {
			return false
		}
		max := 0
		for _, n := range seq {
			v := n
			if len(seq) > 0 && len(seq)%2 == 0 {
				v = n % 1000
			}
			if err := s.SetStepProgress(id, 0, StepStatusRunning, v, ""); err != nil {
				_ = s.DeleteRun(id)
				return false
			}
			if v > max {
				max = v
			}
		}
		r, err := s.GetRun(id)
		if err != nil {
			_ = s.DeleteRun(id)
			return false
		}
		ok := r.Steps[0].Attempts == max
		_ = s.DeleteRun(id)
		return ok
	})
}

func TestPropCompleteStep(t *testing.T) {
	s := openTestStore(t)
	checkProp(t, "CompleteStep.atomic", func(attempts int, output string, priorAttempts int) bool {
		id, err := s.CreateRun("wf", []string{"a"})
		if err != nil {
			return false
		}
		defer s.DeleteRun(id)
		a := attempts % 100000
		if a < 0 {
			a = -a
		}
		p := priorAttempts % 100000
		if p < 0 {
			p = -p
		}
		_ = s.SetStepProgress(id, 0, StepStatusRunning, p, "stale")
		if err := s.CompleteStep(id, 0, a, output); err != nil {
			return false
		}
		r, _ := s.GetRun(id)
		st := r.Steps[0]
		wantAttempts := a
		if p > a {
			wantAttempts = p
		}
		wantOutput := output
		return st.Status == StepStatusCompleted &&
			st.Attempts == wantAttempts &&
			st.LastError == "" &&
			st.Output == wantOutput &&
			st.FinishedAt != ""
	})
}

func TestPropClaimRecoversKilled(t *testing.T) {
	s := openTestStore(t)
	checkProp(t, "ClaimRunForResume.killed", func(deadPid int, status int, token string) bool {
		id, err := s.CreateRun("wf", []string{"a"})
		if err != nil {
			return false
		}
		defer s.DeleteRun(id)
		st := []string{string(RunStatusPending), string(RunStatusRunning), string(RunStatusFailed)}[((status%3)+3)%3]
		// no real process can own this pid
		pid := 900000 + (deadPid % 100000)
		if pid < 0 {
			pid = -pid
		}
		if _, err := s.db.Exec(`UPDATE runs SET status=?, lease_token=?, lease_owner=?, lease_expires_at=datetime('now','+1 hour') WHERE id=?`,
			st, "stale-"+token, "worker-"+strconv.Itoa(pid+1), id); err != nil {
			return false
		}
		claimed, err := s.ClaimRunForResume(id)
		return err == nil && claimed
	})
}

func TestPropCompletedNotClaimable(t *testing.T) {
	s := openTestStore(t)
	checkProp(t, "ClaimRunForResume.completedNotClaimable", func(token string) bool {
		id, err := s.CreateRun("wf", []string{"a"})
		if err != nil {
			return false
		}
		defer s.DeleteRun(id)
		_ = s.SetRunStatus(id, RunStatusCompleted)
		claimed, err := s.ClaimRunForResume(id)
		return err == nil && !claimed
	})
}

func TestPropLeaseTokenFencing(t *testing.T) {
	s := openTestStore(t)
	checkProp(t, "leaseToken.fencesWrites", func(actualToken, staleToken string) bool {
		id, err := s.CreateRun("wf", []string{"a"})
		if err != nil {
			return false
		}
		defer s.DeleteRun(id)
		if actualToken == "" {
			actualToken = "actual"
		}
		if staleToken == "" {
			staleToken = "stale"
		}
		if _, err := s.db.Exec(`UPDATE runs SET lease_token=? WHERE id=?`, actualToken, id); err != nil {
			return false
		}
		if actualToken == staleToken {
			return s.SetStepProgress(id, 0, StepStatusRunning, 1, "", actualToken) == nil
		}
		if err := s.SetStepProgress(id, 0, StepStatusRunning, 1, "", staleToken); err == nil {
			return false
		}
		if err := s.CompleteStep(id, 0, 1, `{"ok":true}`, staleToken); err == nil {
			return false
		}
		return s.SetStepProgress(id, 0, StepStatusRunning, 1, "", actualToken) == nil &&
			s.CompleteStep(id, 0, 1, `{"ok":true}`, actualToken) == nil
	})
}

func TestPropLeaseAvailable(t *testing.T) {
	checkProp(t, "leaseAvailable", func(token, holder, claimant string, expired bool, dead bool) bool {
		expiresAt := time.Now().UTC().Add(time.Hour).Format("2006-01-02 15:04:05")
		if expired {
			expiresAt = time.Now().UTC().Add(-time.Hour).Format("2006-01-02 15:04:05")
		}
		holderOwner := holder
		if dead {
			holderOwner = "worker-999999999"
		}
		// no token => always available
		if !leaseAvailable("", holderOwner, expiresAt, claimant) {
			return false
		}
		// same claimant token => available
		if token != "" && !leaseAvailable(token, holderOwner, expiresAt, token) {
			return false
		}
		// expired => available
		if token != "" && expired && !leaseAvailable(token, holderOwner, expiresAt, claimant+"x") {
			return false
		}
		// dead holder => available
		if token != "" && dead && !leaseAvailable(token, holderOwner, expiresAt, claimant+"x") {
			return false
		}
		return true
	})
}

func TestPropTimestampAfter(t *testing.T) {
	checkProp(t, "timestampAfter", func(sec int) bool {
		now := time.Now().UTC()
		off := time.Duration(sec%3600) * time.Second
		s := now.Add(off).Format("2006-01-02 15:04:05")
		got := timestampAfter(s, now)
		want := now.Add(off).After(now)
		// equal-second truncation can shift by <1s; allow boundary
		if off == 0 {
			return !got
		}
		return got == want
	})
}

func TestPropRunStatusClearsError(t *testing.T) {
	s := openTestStore(t)
	checkProp(t, "SetRunStatus.lastError", func(msg string) bool {
		id, err := s.CreateRun("wf", []string{"a"})
		if err != nil {
			return false
		}
		defer s.DeleteRun(id)
		_ = s.SetRunError(id, msg)
		_ = s.SetRunStatus(id, RunStatusRunning)
		r1, _ := s.GetRun(id)
		_ = s.SetRunError(id, msg)
		_ = s.SetRunStatus(id, RunStatusCompleted)
		r2, _ := s.GetRun(id)
		return r1.LastError == "" && r2.LastError == ""
	})
}

func TestPropSetStepProgressLastError(t *testing.T) {
	s := openTestStore(t)
	checkProp(t, "SetStepProgress.lastError", func(msg string, ok bool) bool {
		id, err := s.CreateRun("wf", []string{"a"})
		if err != nil {
			return false
		}
		defer s.DeleteRun(id)
		if err := s.SetStepProgress(id, 0, StepStatusRunning, 1, msg); err != nil {
			return false
		}
		r1, _ := s.GetRun(id)
		if r1.Steps[0].LastError != msg {
			return false
		}
		if err := s.SetStepProgress(id, 0, StepStatusCompleted, 1, ""); err != nil {
			return false
		}
		r2, _ := s.GetRun(id)
		return r2.Steps[0].LastError == ""
	})
}

func TestPropSetStepOutput(t *testing.T) {
	s := openTestStore(t)
	checkProp(t, "SetStepOutput", func(raw string) bool {
		id, err := s.CreateRun("wf", []string{"a"})
		if err != nil {
			return false
		}
		defer s.DeleteRun(id)
		if err := s.SetStepOutput(id, 0, raw); err != nil {
			return false
		}
		r, _ := s.GetRun(id)
		return r.Steps[0].Output == raw
	})
}

func TestPropEventLog(t *testing.T) {
	s := openTestStore(t)
	checkProp(t, "RecordEvent.ListEvents", func(kind, workflow, step, errStr string, stepIndex, attempt, maxAttempts int, dur, back int64) bool {
		id, err := s.CreateRun("wf", []string{"a"})
		if err != nil {
			return false
		}
		defer s.DeleteRun(id)
		if err := s.RecordEvent(id, kind, workflow, step, stepIndex, attempt, maxAttempts, dur, back, errStr); err != nil {
			return false
		}
		evs, err := s.ListEvents(id)
		if err != nil || len(evs) != 1 {
			return false
		}
		e := evs[0]
		return e.RunID == id && e.Kind == kind && e.Workflow == workflow && e.Step == step &&
			e.StepIndex == stepIndex && e.Attempt == attempt && e.MaxAttempts == maxAttempts &&
			e.DurationNS == dur && e.BackoffNS == back && e.Error == errStr && e.CreatedAt != ""
	})
}

func TestPropEventOrdering(t *testing.T) {
	s := openTestStore(t)
	id, _ := s.CreateRun("wf", []string{"a"})
	defer s.DeleteRun(id)
	checkProp(t, "events.ordered", func(n int) bool {
		k := ((n % 20) + 20) % 20
		for i := 0; i < k; i++ {
			if err := s.RecordEvent(id, "k", "wf", "", 0, 0, 0, 0, 0, ""); err != nil {
				return false
			}
		}
		evs, err := s.ListEvents(id)
		if err != nil {
			return false
		}
		for i := 1; i < len(evs); i++ {
			if evs[i].ID <= evs[i-1].ID {
				return false
			}
		}
		return true
	})
}

func TestPropDeadLetter(t *testing.T) {
	s := openTestStore(t)
	checkProp(t, "dlq.recordListGetDelete", func(workflow, step, reason, errStr string, stepIndex, attempts int) bool {
		id, err := s.CreateRun("wf", []string{"a"})
		if err != nil {
			return false
		}
		defer s.DeleteRun(id)
		before, _ := s.ListDeadLetters(1000)
		if err := s.RecordDeadLetter(id, workflow, step, stepIndex, attempts, reason, errStr); err != nil {
			return false
		}
		all, _ := s.ListDeadLetters(1000)
		if len(all) != len(before)+1 {
			return false
		}
		d := all[0]
		if d.RunID != id || d.Workflow != workflow || d.Step != step || d.StepIndex != stepIndex || d.Attempts != attempts || d.Reason != reason || d.Error != errStr {
			return false
		}
		got, err := s.GetDeadLetter(d.ID)
		if err != nil || got.ID != d.ID {
			return false
		}
		perRun, _ := s.ListDeadLettersForRun(id)
		if len(perRun) != 1 {
			return false
		}
		_ = s.DeleteDeadLetter(d.ID)
		after, _ := s.ListDeadLetters(1000)
		return len(after) == len(before)
	})
}

func TestPropSchemaMigrations(t *testing.T) {
	s := openTestStore(t)
	v1, _ := s.SchemaVersion()
	if len(v1) == 0 {
		t.Fatal("no schema_migrations recorded")
	}
	for _, v := range v1 {
		if v == "" {
			t.Fatal("empty version")
		}
	}
	seen := map[string]bool{}
	for _, v := range v1 {
		if seen[v] {
			t.Fatalf("dup version %s", v)
		}
		seen[v] = true
	}
}
