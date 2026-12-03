package sourcecheck

import (
	"context"
	"sync"
	"time"
)

// ProbeTopics runs one probe per database and topic and waits for all started probes.
func ProbeTopics(ctx context.Context, partitions map[Partition]*Check, probe func(database, topic string)) {
	type topicKey struct{ database, topic string }
	seen := make(map[topicKey]struct{})
	var probes sync.WaitGroup
	for partition := range partitions {
		if ctx.Err() != nil {
			break
		}
		key := topicKey{database: partition.Database, topic: partition.Topic}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		probes.Go(func() { probe(key.database, key.topic) })
	}
	probes.Wait()
}

type TopicConsumer struct {
	Endpoint string
	Database string
	Topic    string
	Consumer string
}

// TopicConsumerSessions is the broker's response to a single probe.
// RespondedAt is zero on failure. An empty result means the reader was canceled
// and another reader can retry. Reusing a response preserves both timestamps.
type TopicConsumerSessions struct {
	StartedAt   time.Time
	RespondedAt time.Time
	byPartition map[int64]string
}

func (s TopicConsumerSessions) SessionID(partitionID int64) string {
	return s.byPartition[partitionID]
}

func (s TopicConsumerSessions) expiresAt() time.Time {
	return s.StartedAt.Add(ProbeInterval)
}

// RecordPartitionResponse checks whether the shared snapshot confirms this assignment.
// When it predates the assignment, the first usable snapshot is due at cache expiry.
func (s TopicConsumerSessions) RecordPartitionResponse(row *Check, partition int64, sessionID string) {
	if row == nil || s.StartedAt.IsZero() {
		return
	}
	checks := row.owner
	checks.mu.Lock()
	defer checks.mu.Unlock()
	if checks.readers[row.key] != row {
		return
	}
	if !s.StartedAt.Before(row.assignedAt) {
		if sessionID != "" && s.SessionID(partition) == sessionID {
			row.recordResponse(s.RespondedAt)
		}
		return
	}

	retryAt := s.expiresAt()
	if !row.lastResponseAt.IsZero() || !retryAt.Before(row.nextProbe) {
		return
	}
	row.nextProbe = retryAt
	if retryAt.Before(checks.nextScan) {
		checks.nextScan = retryAt
	}
}

// TopicConsumerProbes shares topic-wide responses among the partition readers of an attempt.
type TopicConsumerProbes struct {
	mu    sync.Mutex
	calls map[TopicConsumer]*topicConsumerProbe
}

type topicConsumerProbe struct {
	done     chan struct{}
	sessions TopicConsumerSessions
}

func (p *topicConsumerProbe) reusable() bool {
	select {
	case <-p.done:
		return time.Now().Before(p.sessions.expiresAt())
	default:
		return true
	}
}

// Sessions shares one probe per interval, including failures. If its reader stops,
// a waiting reader retries with its own context.
// describe transfers ownership of its result and returns nil on failure.
func (p *TopicConsumerProbes) Sessions(ctx context.Context, key TopicConsumer, describe func(context.Context) map[int64]string) TopicConsumerSessions {
	var empty TopicConsumerSessions
	if ctx.Err() != nil {
		return empty
	}
	p.mu.Lock()
	for {
		call := p.calls[key]
		if call == nil || !call.reusable() {
			break
		}
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return empty
		case <-call.done:
		}
		if ctx.Err() != nil {
			return empty
		}
		if !call.sessions.StartedAt.IsZero() {
			return call.sessions
		}
		p.mu.Lock()
	}
	call := &topicConsumerProbe{
		done:     make(chan struct{}),
		sessions: TopicConsumerSessions{StartedAt: time.Now(), RespondedAt: time.Time{}, byPartition: nil},
	}
	if p.calls == nil {
		p.calls = make(map[TopicConsumer]*topicConsumerProbe)
	}
	p.calls[key] = call
	p.mu.Unlock()

	sessions := describe(ctx)
	if err := ctx.Err(); err == context.Canceled {
		p.mu.Lock()
		delete(p.calls, key)
		p.mu.Unlock()
		call.sessions = empty
	} else if err == nil && sessions != nil {
		call.sessions.byPartition = sessions
		call.sessions.RespondedAt = time.Now()
	}
	close(call.done)
	return call.sessions
}
