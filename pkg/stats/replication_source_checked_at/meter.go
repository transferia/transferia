package sourcecheck

import (
	"sync"
	"time"

	"github.com/transferia/transferia/library/go/core/metrics"
)

// Meter aggregates the active assignments of one worker attempt. Separate
// readers can own identically named partitions in different sources.
type Meter struct {
	mu          sync.Mutex
	counts      map[int64]int
	oldest      int64
	checked     metrics.GaugeVec
	unconfirmed metrics.GaugeVec

	assignmentRegistry       metrics.GaugeWithInitialValueRegistry
	assignments              metrics.Gauge
	sessions                 map[*AssignmentSession]int
	workerManagesAssignments bool
}

func NewMeter(registry metrics.Registry) *Meter {
	assignmentRegistry, _ := registry.(metrics.GaugeWithInitialValueRegistry)
	// Prometheus requires both series of a metric to have the same label names.
	return newMeter(
		registry.WithTags(map[string]string{"unconfirmed": "0"}).GaugeVec(checkedAtName, nil),
		registry.WithTags(map[string]string{"unconfirmed": "1"}).GaugeVec(checkedAtName, nil),
		assignmentRegistry,
	)
}

func newMeter(checked metrics.GaugeVec, unconfirmed metrics.GaugeVec, assignmentRegistry metrics.GaugeWithInitialValueRegistry) *Meter {
	return &Meter{
		mu:                       sync.Mutex{},
		counts:                   make(map[int64]int),
		oldest:                   0,
		checked:                  checked,
		unconfirmed:              unconfirmed,
		assignmentRegistry:       assignmentRegistry,
		assignments:              nil,
		sessions:                 nil,
		workerManagesAssignments: false,
	}
}

func (m *Meter) NewChecks() *Checks {
	if m == nil {
		return nil
	}
	return newChecks(nil, m)
}

// A zero timestamp is an assignment awaiting its first response.
func responseSecond(at time.Time) int64 {
	if at.IsZero() {
		return 0
	}
	return at.Unix()
}

const unassigned = -1

func (m *Meter) update(previous, next int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.counts == nil {
		return
	}
	if previous == next {
		m.checked.With(nil).Set(float64(m.oldest))
		return
	}
	if previous != unassigned {
		m.counts[previous]--
		if m.counts[previous] == 0 {
			delete(m.counts, previous)
		}
	}
	if next != unassigned {
		m.counts[next]++
	}
	if len(m.counts) == 0 {
		m.reset()
		m.oldest = 0
		return
	}
	if next > 0 && (m.oldest == 0 || next < m.oldest) {
		m.oldest = next
	} else if m.counts[m.oldest] == 0 {
		m.oldest = 0
		for second := range m.counts {
			if second > 0 && (m.oldest == 0 || second < m.oldest) {
				m.oldest = second
			}
		}
	}
	m.checked.With(nil).Set(float64(m.oldest))
	// A new assignment must not hide an already stale confirmed partition.
	if m.unconfirmed == nil {
		return
	}
	if m.counts[0] > 0 && m.oldest > 0 {
		m.unconfirmed.With(nil).Set(0)
	} else {
		m.unconfirmed.Reset()
	}
}

func (m *Meter) reset() {
	m.checked.Reset()
	if m.unconfirmed != nil {
		m.unconfirmed.Reset()
	}
}

func (m *Meter) Close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.counts = nil
	m.reset()
	if m.sessions != nil || m.workerManagesAssignments {
		m.sessions = nil
		m.publishAssignments()
	}
}
