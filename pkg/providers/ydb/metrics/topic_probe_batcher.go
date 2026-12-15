package metrics

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	sourcecheck "github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
	"github.com/ydb-platform/ydb-go-sdk/v3/credentials"
)

// Partition reader loops poll independently and may be up to a second apart.
const partitionProbeBatchWindow = time.Second

// ProbeConnection identifies partition readers that may use one broker RPC.
type ProbeConnection struct {
	Endpoint         string
	Database         string
	Topic            string
	Credentials      credentials.Credentials
	TLSEnabled       bool
	RootCAFiles      string // NUL-separated paths
	TLSCACertificate string
}

// PartitionProbeBatcher collects probes for one replication attempt.
// Its zero value is ready to use.
type PartitionProbeBatcher struct {
	mu      sync.Mutex
	pending map[ProbeConnection]*partitionProbeBatch
}

type partitionProbeGroup struct {
	batcher    *PartitionProbeBatcher
	connection ProbeConnection
}

type partitionProbeBatch struct {
	requests []partitionProbeRequest
	done     chan struct{}
}

type partitionProbeRequest struct {
	ctx        context.Context
	stream     *topicReadStream
	partitions map[topicPartition]*sourcecheck.Check
}

func (r partitionProbeRequest) active() bool {
	return r.ctx.Err() == nil && r.stream.ctx.Err() == nil
}

func (b *PartitionProbeBatcher) probe(ctx context.Context, connection ProbeConnection, stream *topicReadStream, partitions map[topicPartition]*sourcecheck.Check) {
	b.mu.Lock()
	batch := b.pending[connection]
	if batch == nil {
		batch = &partitionProbeBatch{requests: nil, done: make(chan struct{})}
		if b.pending == nil {
			b.pending = make(map[ProbeConnection]*partitionProbeBatch)
		}
		b.pending[connection] = batch
		time.AfterFunc(partitionProbeBatchWindow, func() { b.flush(connection) })
	}
	batch.requests = append(batch.requests, partitionProbeRequest{ctx: ctx, stream: stream, partitions: partitions})
	b.mu.Unlock()

	select {
	case <-batch.done:
	case <-ctx.Done():
	case <-stream.ctx.Done():
	}
}

func (b *PartitionProbeBatcher) flush(connection ProbeConnection) {
	b.mu.Lock()
	batch := b.pending[connection]
	delete(b.pending, connection)
	b.mu.Unlock()
	defer close(batch.done)

	requestsByPartition := make(map[topicPartition][]partitionProbeRequest)
	var lead partitionProbeRequest
	var deadline time.Time
	for _, request := range batch.requests {
		requestDeadline, hasDeadline := request.ctx.Deadline()
		if !hasDeadline || !time.Now().Before(requestDeadline) || !request.active() {
			continue
		}
		for partition := range request.partitions {
			requestsByPartition[partition] = append(requestsByPartition[partition], request)
		}
		if requestDeadline.After(deadline) {
			lead = request
			deadline = requestDeadline
		}
	}
	if lead.stream == nil {
		return
	}

	// Each reader keeps its own deadline. The batch context can outlive
	// individual probe contexts while another reader is still waiting.
	ctx, cancel := context.WithDeadline(context.WithoutCancel(lead.ctx), deadline)
	defer cancel()
	probeTopicPartitions(ctx, lead.stream.driver, slices.Collect(maps.Keys(requestsByPartition)), func(partition topicPartition, startedAt time.Time, respondedAt time.Time) {
		for _, request := range requestsByPartition[partition] {
			requestDeadline, _ := request.ctx.Deadline()
			if request.active() && respondedAt.Before(requestDeadline) {
				request.partitions[partition].RecordProbeResponse(startedAt, respondedAt)
			}
		}
	})
}
