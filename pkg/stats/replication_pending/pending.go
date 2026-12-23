package replication_pending

import (
	"sync"
	"time"

	"github.com/transferia/transferia/library/go/core/metrics"
)

// PendingMeter collects the oldest outstanding position across the readers of one worker attempt.
type PendingMeter struct {
	mu            sync.Mutex
	closed        bool
	registry      metrics.Registry
	gauge         metrics.Gauge
	deliveryGauge metrics.Gauge
	readers       map[*PendingReader]struct{}
}

func NewPendingMeter(registry metrics.Registry) *PendingMeter {
	return &PendingMeter{
		mu:            sync.Mutex{},
		closed:        false,
		registry:      registry,
		gauge:         nil,
		deliveryGauge: nil,
		readers:       make(map[*PendingReader]struct{}),
	}
}

func (m *PendingMeter) NewReader() *PendingReader {
	return m.newReader(false)
}

func (m *PendingMeter) NewReaderWithDeliveryTracking() *PendingReader {
	return m.newReader(true)
}

func (m *PendingMeter) newReader(trackDelivery bool) *PendingReader {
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
	r := &PendingReader{meter: m, streams: make(map[any][]pendingRange), deliveryStreams: nil}
	if trackDelivery {
		if m.deliveryGauge == nil {
			m.deliveryGauge = m.registry.Gauge("replication.oldest_undelivered_age_sec")
			m.deliveryGauge.Set(-1)
		}
		r.deliveryStreams = make(map[any][]pendingRange)
	}
	if m.deliveryGauge != nil {
		if !trackDelivery {
			m.deliveryGauge.Set(-1)
		} else if len(m.readers) == 0 {
			m.deliveryGauge.Set(0)
		}
	}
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
		if m.deliveryGauge != nil {
			m.deliveryGauge.Set(-1)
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
		if m.deliveryGauge != nil {
			m.deliveryGauge.Set(-1)
		}
		return
	}
	var oldest, oldestUndelivered time.Time
	allReadersTrackDelivery := true
	for r := range m.readers {
		oldest = oldestWaitingSince(r.streams, oldest)
		if r.deliveryStreams == nil {
			allReadersTrackDelivery = false
		} else {
			oldestUndelivered = oldestWaitingSince(r.deliveryStreams, oldestUndelivered)
		}
	}
	now := time.Now()
	m.gauge.Set(waitingAge(now, oldest))
	if m.deliveryGauge != nil {
		if allReadersTrackDelivery {
			m.deliveryGauge.Set(waitingAge(now, oldestUndelivered))
		} else {
			m.deliveryGauge.Set(-1)
		}
	}
}

func oldestWaitingSince(streams map[any][]pendingRange, oldest time.Time) time.Time {
	for _, spans := range streams {
		if oldest.IsZero() || spans[0].since.Before(oldest) {
			oldest = spans[0].since
		}
	}
	return oldest
}

func waitingAge(now time.Time, since time.Time) float64 {
	if since.IsZero() {
		return 0
	}
	return now.Sub(since).Seconds()
}

// PendingReader owns independent, ordered checkpoint streams for one source session.
// For records with independent acknowledgements, use their own key and position zero.
type PendingReader struct {
	meter           *PendingMeter
	streams         map[any][]pendingRange
	deliveryStreams map[any][]pendingRange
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
	now := time.Now()
	startWaiting(r.streams, position, now)
	if r.deliveryStreams != nil {
		startWaiting(r.deliveryStreams, position, now)
	}
}

func startWaiting(streams map[any][]pendingRange, position PendingPosition, now time.Time) {
	spans := streams[position.stream]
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
	streams[position.stream] = append(spans, pendingRange{end: position.offset, since: now})
}

// RecordDelivery confirms a successful sink delivery while retaining the
// position in the checkpoint meter.
func (r *PendingReader) RecordDelivery(position PendingPosition) {
	if r == nil {
		return
	}
	r.meter.mu.Lock()
	defer r.meter.mu.Unlock()
	confirm(r.deliveryStreams, position)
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
	confirm(r.streams, position)
	confirm(r.deliveryStreams, position)
}

func confirm(streams map[any][]pendingRange, position PendingPosition) {
	spans := streams[position.stream]
	for len(spans) > 0 && spans[0].end.compare(position.offset) <= 0 {
		spans = spans[1:]
	}
	if len(spans) == 0 {
		delete(streams, position.stream)
	} else {
		streams[position.stream] = spans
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
	r.deliveryStreams = nil
	if !r.meter.closed && len(r.meter.readers) == 0 {
		r.meter.gauge.Set(-1)
		if r.meter.deliveryGauge != nil {
			r.meter.deliveryGauge.Set(-1)
		}
	}
}
