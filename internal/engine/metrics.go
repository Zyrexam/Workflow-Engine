package engine

import "sync"

type Metrics struct {
	mu        sync.Mutex
	counts    map[string]int64
	duration  map[string]int64
	retries   int64
	stepTotal int64
	runTotal  int64
}

func NewMetrics() *Metrics {
	return &Metrics{counts: map[string]int64{}, duration: map[string]int64{}}
}

func (m *Metrics) OnEvent(e Event) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.counts == nil {
		m.counts = map[string]int64{}
		m.duration = map[string]int64{}
	}
	m.counts[string(e.Kind)]++
	switch e.Kind {
	case EventRunStarted:
		m.runTotal++
	case EventStepStarted:
		m.stepTotal++
	case EventStepRetry:
		m.retries++
	case EventStepSucceeded, EventStepFailed:
		m.duration["step_ns"] += e.Duration.Nanoseconds()
		m.duration["step_count"]++
	}
}

func (m *Metrics) Snapshot() map[string]int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]int64{
		"events.total":        0,
		"runs.total":          m.runTotal,
		"steps.total":         m.stepTotal,
		"step.retries":        m.retries,
		"step.duration_ns":    m.duration["step_ns"],
		"step.duration_count": m.duration["step_count"],
	}
	for k, v := range m.counts {
		out["event."+k] = v
		out["events.total"] += v
	}
	return out
}
