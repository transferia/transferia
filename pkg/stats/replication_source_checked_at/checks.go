package sourcecheck

import (
	"context"
	"sync"
	"time"

	coremetrics "github.com/transferia/transferia/library/go/core/metrics"
)

const checkedAtName = "replication.source_checked_at"
const ProbeInterval = time.Minute
const probeTimeout = 10 * time.Second

type Partition struct {
	Database  string
	Topic     string
	Partition string
}

var unpartitionedSource Partition

// Check belongs to one assignment. Closing or updating an old assignment
// has no effect on the reader that took its place.
type Check struct {
	owner              *Checks
	key                Partition
	meter              *Meter
	assignedAt         time.Time
	lastResponseAt     time.Time
	nextProbe          time.Time
	stopPartitionWatch func()
}

// Checks owns the active metric rows for one reader.
type Checks struct {
	meter       *Meter
	registry    coremetrics.Registry
	mu          sync.Mutex
	readers     map[Partition]*Check
	nextScan    time.Time
	probeDone   chan struct{}
	cancelProbe context.CancelFunc

	// The newest reader loop supplies the context and session snapshot for this retry.
	probeNewAssignments func()
}

// New exports individual partitions for a standalone reader. Replication
// attempts share a Meter across all their readers instead.
func New(registry coremetrics.Registry) *Checks {
	return newChecks(registry, nil)
}

func newChecks(registry coremetrics.Registry, meter *Meter) *Checks {
	return &Checks{
		meter:       meter,
		registry:    registry,
		mu:          sync.Mutex{},
		readers:     make(map[Partition]*Check),
		nextScan:    time.Time{},
		probeDone:   nil,
		cancelProbe: nil,

		probeNewAssignments: nil,
	}
}

// WithTags creates an independent reader's checks without touching source counters.
func (s *Checks) WithTags(tags map[string]string) *Checks {
	if s == nil {
		return nil
	}
	if s.meter != nil {
		return s.meter.NewChecks()
	}
	return New(s.registry.WithTags(tags))
}

func (s *Checks) RegisterSource() *Check { return s.RegisterPartition(unpartitionedSource) }
func (s *Checks) Source() *Check         { return s.Partition(unpartitionedSource) }

func (s *Checks) RegisterPartition(key Partition) *Check {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if row := s.readers[key]; row != nil {
		return row
	}
	return s.register(key)
}

func (s *Checks) ReplacePartition(key Partition) *Check {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.remove(key)
	return s.register(key)
}

// register and remove are called with mu held.
func (s *Checks) register(key Partition) *Check {
	if s.readers == nil {
		return nil
	}
	meter := s.meter
	if meter == nil {
		registry := s.registry
		if key != unpartitionedSource {
			tags := map[string]string{"topic": key.Topic, "partition": key.Partition}
			if key.Database != "" {
				tags["database"] = key.Database
			}
			registry = registry.WithTags(tags)
		}
		// A standalone meter has only one assignment.
		meter = newMeter(registry.GaugeVec(checkedAtName, nil), nil, nil)
	}
	sourceCheckMetrics := &Check{
		owner:              s,
		key:                key,
		meter:              meter,
		assignedAt:         time.Now(),
		lastResponseAt:     time.Time{},
		nextProbe:          time.Time{},
		stopPartitionWatch: nil,
	}
	meter.update(unassigned, 0)
	s.readers[key] = sourceCheckMetrics
	s.nextScan = time.Time{}
	return sourceCheckMetrics
}

func (s *Checks) remove(key Partition) {
	if row := s.readers[key]; row != nil {
		if row.stopPartitionWatch != nil {
			row.stopPartitionWatch()
		}
		row.meter.update(responseSecond(row.lastResponseAt), unassigned)
		delete(s.readers, key)
	}
}

// RegisterPartitionDone ties the row to the lifetime of one partition session.
func (s *Checks) RegisterPartitionDone(done <-chan struct{}, key Partition) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-done:
		return
	default:
	}
	if s.readers == nil {
		return
	}
	s.remove(key)
	row := s.register(key)
	if done == nil {
		return
	}
	stop := make(chan struct{})
	row.stopPartitionWatch = func() { close(stop) }
	go func() {
		select {
		case <-done:
			row.Close()
		case <-stop:
		}
	}()
}

func (s *Checks) Partition(key Partition) *Check {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readers[key]
}

func (s *Checks) RecordPartitionResponse(key Partition) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if row := s.readers[key]; row != nil {
		row.recordResponse(time.Now())
	}
}

func (row *Check) RecordResponse() {
	if row == nil {
		return
	}
	now := time.Now()
	row.RecordProbeResponse(now, now)
}

// RecordProbeResponse records when the source replied, even if a reader uses the
// reply later. A probe started before the current assignment cannot confirm it.
func (row *Check) RecordProbeResponse(startedAt time.Time, respondedAt time.Time) {
	if row == nil {
		return
	}
	s := row.owner
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.readers[row.key] == row && !startedAt.Before(row.assignedAt) {
		row.recordResponse(respondedAt)
	}
}

func (row *Check) recordResponse(at time.Time) {
	if !at.After(row.lastResponseAt) {
		return
	}
	row.meter.update(responseSecond(row.lastResponseAt), at.Unix())
	row.lastResponseAt = at
	row.nextProbe = at.Add(ProbeInterval)
	if row.nextProbe.Before(row.owner.nextScan) {
		row.owner.nextScan = row.nextProbe
	}
}

func (row *Check) Close() {
	if row == nil {
		return
	}
	s := row.owner
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.readers[row.key] == row {
		s.remove(row.key)
	}
}

func (s *Checks) Release(key Partition) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.remove(key)
}

func (s *Checks) Close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	for key := range s.readers {
		s.remove(key)
	}
	s.meter.closeAssignmentSessions(s)
	s.readers = nil
	cancel, done := s.cancelProbe, s.probeDone
	s.mu.Unlock()
	if done != nil {
		cancel()
		<-done
	}
}

func (row *Check) reserveProbe(now time.Time) bool {
	if now.Before(row.nextProbe) {
		return false
	}
	row.nextProbe = now.Add(ProbeInterval)
	return true
}

func (row *Check) ReserveProbe(now time.Time) bool {
	if row == nil {
		return false
	}
	s := row.owner
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readers[row.key] == row && row.reserveProbe(now)
}

func (row *Check) ProbeIfIdle(ctx context.Context, probe func(context.Context) error) {
	if !row.ReserveProbe(time.Now()) {
		return
	}
	// The idle wait's deadline still takes precedence when the next poll is due.
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	if probe(ctx) == nil {
		row.RecordResponse()
	}
}

// WaitWithIdleProbe waits for the reader's next poll. During a long backoff,
// only a successful source probe refreshes the timestamp. Cancellation ends the wait.
func (row *Check) WaitWithIdleProbe(ctx context.Context, delay time.Duration, probe func(context.Context) error) bool {
	waitCtx, cancel := context.WithTimeout(ctx, delay)
	defer cancel()
	deadline, _ := waitCtx.Deadline()
	for row != nil {
		s := row.owner
		s.mu.Lock()
		active := s.readers[row.key] == row
		next := row.nextProbe
		s.mu.Unlock()
		if next.IsZero() {
			// Before the first response, allow the regular poll one interval to run.
			next = time.Now().Add(ProbeInterval)
		}
		if !active || !next.Before(deadline) {
			break
		}
		timer := time.NewTimer(time.Until(next))
		select {
		case <-waitCtx.Done():
			timer.Stop()
			return ctx.Err() == nil
		case <-timer.C:
			row.ProbeIfIdle(waitCtx, probe)
		}
	}
	<-waitCtx.Done()
	return ctx.Err() == nil
}

func (s *Checks) partitionsToProbe(now time.Time) map[Partition]*Check {
	if now.Before(s.nextScan) {
		return nil
	}
	s.nextScan = now.Add(ProbeInterval)
	var due map[Partition]*Check
	for key, row := range s.readers {
		if row.reserveProbe(now) {
			if due == nil {
				due = make(map[Partition]*Check)
			}
			due[key] = row
		}
		if row.nextProbe.Before(s.nextScan) {
			s.nextScan = row.nextProbe
		}
	}
	return due
}

// ProbeIdlePartitions starts at most one bounded request from a live reader loop.
func (s *Checks) ProbeIdlePartitions(ctx context.Context, probe func(context.Context, map[Partition]*Check)) time.Time {
	return s.ProbeIdlePartitionsAt(ctx, time.Now(), probe)
}

func (s *Checks) ProbeIdlePartitionsAt(ctx context.Context, now time.Time, probe func(context.Context, map[Partition]*Check)) time.Time {
	if s == nil {
		return now.Add(ProbeInterval)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.probeDone != nil {
		select {
		case <-s.probeDone:
		default:
			if s.nextScan.IsZero() {
				s.probeNewAssignments = func() { s.startProbe(ctx, time.Now(), probe) }
			}
			if !s.nextScan.After(now) {
				return now.Add(time.Second)
			}
			return s.nextScan
		}
	}
	return s.startProbe(ctx, now, probe)
}

// startProbe is called with mu held. A canceled reader must leave the rows due
// for the next live reader.
func (s *Checks) startProbe(ctx context.Context, now time.Time, probe func(context.Context, map[Partition]*Check)) time.Time {
	if s.readers == nil || ctx.Err() != nil {
		return now.Add(ProbeInterval)
	}
	due := s.partitionsToProbe(now)
	if len(due) == 0 {
		return s.nextScan
	}
	probeCtx, cancel := context.WithTimeout(ctx, probeTimeout)
	done := make(chan struct{})
	s.cancelProbe = cancel
	s.probeDone = done
	go func() {
		probe(probeCtx, due)
		cancel()
		s.mu.Lock()
		close(done)
		if retry := s.probeNewAssignments; retry != nil {
			s.probeNewAssignments = nil
			// Reserve the new assignments before another reader loop can start a scan.
			retry()
		}
		s.mu.Unlock()
	}()
	return s.nextScan
}
