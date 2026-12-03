package replication_pending

import (
	"sync"
	"time"

	"github.com/transferia/transferia/library/go/core/metrics"
)

// PendingMeter collects the oldest outstanding position across the readers of one worker attempt.
type PendingMeter struct {
	mu       sync.Mutex
	closed   bool
	registry metrics.Registry
	gauge    metrics.Gauge
	readers  map[*PendingReader]struct{}
}

func NewPendingMeter(registry metrics.Registry) *PendingMeter {
	return &PendingMeter{
		mu:       sync.Mutex{},
		closed:   false,
		registry: registry,
		gauge:    nil,
		readers:  make(map[*PendingReader]struct{}),
	}
}

func (m *PendingMeter) NewReader() *PendingReader {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	if m.gauge == nil {
		m.gauge = m.registry.Gauge("replication.oldest_pending_age_sec")
	}
	if len(m.readers) == 0 {
		m.gauge.Set(0)
	}
	r := &PendingReader{meter: m, streams: make(map[any][]pendingRange)}
	m.readers[r] = struct{}{}
	return r
}

// Start publishes the age for the registered readers. The callback joins the
// publisher before another attempt can start using the same registry.
func (m *PendingMeter) Start() func() {
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				m.publish()
			case <-stop:
				return
			}
		}
	}()
	return func() {
		close(stop)
		<-done
		m.mu.Lock()
		defer m.mu.Unlock()
		m.closed = true
		if m.gauge != nil {
			m.gauge.Set(-1)
		}
	}
}

func (m *PendingMeter) publish() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.gauge == nil {
		return
	}
	if len(m.readers) == 0 {
		m.gauge.Set(-1)
		return
	}
	var oldest time.Time
	for r := range m.readers {
		for _, spans := range r.streams {
			if oldest.IsZero() || spans[0].since.Before(oldest) {
				oldest = spans[0].since
			}
		}
	}
	age := float64(0)
	if !oldest.IsZero() {
		age = time.Since(oldest).Seconds()
	}
	m.gauge.Set(age)
}

// PendingReader owns independent, ordered checkpoint streams for one source session.
// For records with independent acknowledgements, use their own key and position zero.
type PendingReader struct {
	meter   *PendingMeter
	streams map[any][]pendingRange
}

type pendingRange struct {
	end   pendingOffset
	since time.Time
}

// StartWaitingForPositionConfirmation adds a read position to the pending
// age calculation until the source confirms a checkpoint covering it.
func (r *PendingReader) StartWaitingForPositionConfirmation(position PendingPosition) {
	if r == nil {
		return
	}
	r.meter.mu.Lock()
	defer r.meter.mu.Unlock()
	if r.streams == nil {
		return
	}
	spans := r.streams[position.stream]
	now := time.Now()
	if n := len(spans); n > 0 {
		last := &spans[n-1]
		// A source may redeliver the same offset during a retry.
		if position.offset.compare(last.end) <= 0 {
			return
		}
		// Bound storage to one range per second per outstanding stream.
		if now.Sub(last.since) < time.Second {
			last.end = position.offset
			return
		}
	}
	r.streams[position.stream] = append(spans, pendingRange{end: position.offset, since: now})
}

func (r *PendingReader) Confirm(position PendingPosition) {
	if r == nil {
		return
	}
	r.meter.mu.Lock()
	defer r.meter.mu.Unlock()
	if r.streams == nil {
		return
	}
	spans := r.streams[position.stream]
	for len(spans) > 0 && spans[0].end.compare(position.offset) <= 0 {
		spans = spans[1:]
	}
	if len(spans) == 0 {
		delete(r.streams, position.stream)
	} else {
		r.streams[position.stream] = spans
	}
}

func (r *PendingReader) Close() {
	if r == nil {
		return
	}
	r.meter.mu.Lock()
	defer r.meter.mu.Unlock()
	if r.streams == nil {
		return
	}
	delete(r.meter.readers, r)
	r.streams = nil
	if !r.meter.closed && len(r.meter.readers) == 0 {
		r.meter.gauge.Set(-1)
	}
}
