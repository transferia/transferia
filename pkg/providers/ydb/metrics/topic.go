package metrics

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/transferia/transferia/library/go/core/xerrors"
	sourcecheck "github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"google.golang.org/grpc"
)

// TopicChecks tracks the reader's assigned partitions and probes their availability.
type TopicChecks struct {
	checks                            *sourcecheck.Checks
	partitionProbes                   *partitionProbeGroup
	mu                                sync.Mutex
	streams                           map[*topicReadStream]struct{}
	disconnectedAssignmentsForMetrics map[string]*sourcecheck.AssignmentSession
}

func NewTopicChecks(checks *sourcecheck.Checks) *TopicChecks {
	if checks == nil {
		return nil
	}
	return &TopicChecks{
		checks:                            checks,
		partitionProbes:                   nil,
		mu:                                sync.Mutex{},
		streams:                           make(map[*topicReadStream]struct{}),
		disconnectedAssignmentsForMetrics: make(map[string]*sourcecheck.AssignmentSession),
	}
}

// NewPartitionTopicChecks shares probes among readers of the same topic with
// the same connection settings and credential provider.
func NewPartitionTopicChecks(checks *sourcecheck.Checks, batcher *PartitionProbeBatcher, connection ProbeConnection) *TopicChecks {
	metrics := NewTopicChecks(checks)
	if metrics != nil && batcher != nil && reflect.ValueOf(connection).Comparable() {
		metrics.partitionProbes = &partitionProbeGroup{batcher: batcher, connection: connection}
	}
	return metrics
}

// DriverOptions instruments the topic read streams of one source connection.
func (m *TopicChecks) DriverOptions(databaseID string) []ydb.Option {
	return m.DriverOptionsForDatabase(func(*ydb.Driver) (string, bool) { return databaseID, true })
}

// DriverOptionsForDatabase resolves the database label when a native read stream
// opens. The resolver returns false when the driver has left the discovery state.
func (m *TopicChecks) DriverOptionsForDatabase(databaseID func(driver *ydb.Driver) (string, bool)) []ydb.Option {
	if m == nil {
		return nil
	}
	return []ydb.Option{func(ctx context.Context, driver *ydb.Driver) error {
		observe := m.streamInterceptor(driver, func() (string, bool) { return databaseID(driver) })
		return ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(observe)))(ctx, driver)
	}}
}

type partitionProbeContextKey struct{}

func (m *TopicChecks) streamInterceptor(driver *ydb.Driver, resolveDatabaseID func() (string, bool)) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		var databaseID string
		var active bool
		if method == Ydb_Topic_V1.TopicService_StreamRead_FullMethodName && ctx.Value(partitionProbeContextKey{}) == nil {
			databaseID, active = resolveDatabaseID()
		}
		if !active {
			return streamer(ctx, desc, cc, method, opts...)
		}

		streamCtx, cancel := context.WithCancel(ctx)
		stream, err := streamer(streamCtx, desc, cc, method, opts...)
		if err != nil {
			cancel()
			return nil, xerrors.Errorf("opening topic read stream: %w", err)
		}
		return m.observeStream(streamCtx, cancel, stream, driver, databaseID), nil
	}
}

// Probe schedules partition availability checks while the source's read loop is polling.
func (m *TopicChecks) Probe() {
	if m == nil {
		return
	}
	m.checks.ProbeIdlePartitions(context.Background(), m.probePartitions)
}

func (m *TopicChecks) probePartitions(ctx context.Context, due map[sourcecheck.Partition]*sourcecheck.Check) {
	dueRows := make(map[*sourcecheck.Check]struct{}, len(due))
	for _, row := range due {
		dueRows[row] = struct{}{}
	}

	var probes sync.WaitGroup
	m.mu.Lock()
	for stream := range m.streams {
		if ctx.Err() != nil {
			break
		}
		if stream.ctx.Err() != nil {
			continue
		}
		var partitions map[topicPartition]*sourcecheck.Check
		for _, assignment := range stream.partitions {
			if _, due := dueRows[assignment.check]; !due {
				continue
			}
			if partitions == nil {
				partitions = make(map[topicPartition]*sourcecheck.Check)
			}
			partitions[assignment.partition] = assignment.check
		}
		if len(partitions) > 0 {
			probes.Go(func() { stream.probe(ctx, partitions) })
		}
	}
	m.mu.Unlock()
	probes.Wait()
}

type topicPartition struct {
	topic string
	id    int64
}

type readPartition struct {
	partition          topicPartition
	check              *sourcecheck.Check
	stoppingForMetrics bool
}

type topicReadStream struct {
	grpc.ClientStream

	metrics    *TopicChecks
	driver     *ydb.Driver
	databaseID string
	ctx        context.Context
	cancel     context.CancelFunc
	partitions map[int64]readPartition // guarded by metrics.mu, keyed by the broker's partition session ID

	assignmentsForMetrics *sourcecheck.AssignmentSession
}

var _ grpc.ClientStream = (*topicReadStream)(nil)

func (m *TopicChecks) observeStream(ctx context.Context, cancel context.CancelFunc, stream grpc.ClientStream, driver *ydb.Driver, databaseID string) *topicReadStream {
	reader := &topicReadStream{
		ClientStream:          stream,
		metrics:               m,
		driver:                driver,
		databaseID:            databaseID,
		ctx:                   ctx,
		cancel:                cancel,
		partitions:            make(map[int64]readPartition),
		assignmentsForMetrics: m.checks.NewAssignmentSession(),
	}
	m.mu.Lock()
	m.streams[reader] = struct{}{}
	// The new session is already marked unknown. It replaces the marker
	// left by the disconnected session of this database.
	m.disconnectedAssignmentsForMetrics[databaseID].Close()
	delete(m.disconnectedAssignmentsForMetrics, databaseID)
	m.mu.Unlock()
	context.AfterFunc(ctx, reader.releasePartitions)
	return reader
}

func (s *topicReadStream) SendMsg(message any) error {
	if err := s.ClientStream.SendMsg(message); err != nil {
		return err
	}
	if request, ok := message.(*Ydb_Topic.StreamReadMessage_FromClient); ok {
		if start := request.GetStartPartitionSessionResponse(); start != nil {
			s.confirmPartition(start.GetPartitionSessionId())
		}
		if stop := request.GetStopPartitionSessionResponse(); stop != nil {
			s.confirmPartitionStop(stop.GetPartitionSessionId())
		}
	}
	return nil
}

func (s *topicReadStream) RecvMsg(message any) error {
	if err := s.ClientStream.RecvMsg(message); err != nil {
		s.cancel()
		return err
	}
	if response, ok := message.(*Ydb_Topic.StreamReadMessage_FromServer); ok && response.GetStatus() == Ydb.StatusIds_SUCCESS {
		s.observeAssignment(response)
	}
	return nil
}

func (s *topicReadStream) observeAssignment(response *Ydb_Topic.StreamReadMessage_FromServer) {
	s.metrics.mu.Lock()
	defer s.metrics.mu.Unlock()
	if s.ctx.Err() != nil {
		return
	}
	switch message := response.GetServerMessage().(type) {
	case *Ydb_Topic.StreamReadMessage_FromServer_InitResponse:
		s.assignmentsForMetrics.Set(len(s.partitions))
	case *Ydb_Topic.StreamReadMessage_FromServer_StartPartitionSessionRequest:
		partition := message.StartPartitionSessionRequest.GetPartitionSession()
		if partition != nil {
			s.partitions[partition.GetPartitionSessionId()] = readPartition{
				partition:          topicPartition{topic: partition.GetPath(), id: partition.GetPartitionId()},
				check:              nil,
				stoppingForMetrics: false,
			}
			s.assignmentsForMetrics.Set(len(s.partitions))
		}
	case *Ydb_Topic.StreamReadMessage_FromServer_StopPartitionSessionRequest:
		id := message.StopPartitionSessionRequest.GetPartitionSessionId()
		if assignment, ok := s.partitions[id]; ok {
			assignment.check.Close()
			if message.StopPartitionSessionRequest.GetGraceful() {
				// The SDK may still be delivering buffered messages until it
				// confirms a graceful stop. Stop probing, but count the assignment.
				assignment.check = nil
				assignment.stoppingForMetrics = true
				s.partitions[id] = assignment
			} else {
				delete(s.partitions, id)
			}
			s.assignmentsForMetrics.Set(len(s.partitions))
		}
	}
}

func (s *topicReadStream) confirmPartition(id int64) {
	s.metrics.mu.Lock()
	defer s.metrics.mu.Unlock()
	assignment, ok := s.partitions[id]
	if !ok || assignment.check != nil || assignment.stoppingForMetrics || s.ctx.Err() != nil {
		return
	}
	assignment.check = s.metrics.checks.ReplacePartition(sourcecheck.Partition{
		Database:  s.databaseID,
		Topic:     assignment.partition.topic,
		Partition: strconv.FormatInt(assignment.partition.id, 10),
	})
	s.partitions[id] = assignment
}

func (s *topicReadStream) confirmPartitionStop(id int64) {
	s.metrics.mu.Lock()
	defer s.metrics.mu.Unlock()
	if s.partitions[id].stoppingForMetrics {
		delete(s.partitions, id)
		s.assignmentsForMetrics.Set(len(s.partitions))
	}
}

func (s *topicReadStream) releasePartitions() {
	s.metrics.mu.Lock()
	defer s.metrics.mu.Unlock()
	if _, active := s.metrics.streams[s]; !active {
		return
	}
	for _, partition := range s.partitions {
		partition.check.Close()
	}
	clear(s.partitions)
	delete(s.metrics.streams, s)
	if s.assignmentsForMetrics == nil {
		return
	}
	for stream := range s.metrics.streams {
		if stream.databaseID == s.databaseID && stream.ctx.Err() == nil {
			s.assignmentsForMetrics.Close()
			return
		}
	}
	if s.metrics.disconnectedAssignmentsForMetrics[s.databaseID] != nil {
		s.assignmentsForMetrics.Close()
		return
	}
	// The known database may still be reconnecting while other databases
	// have zero partitions. Preserve unknown until its replacement stream.
	s.assignmentsForMetrics.Set(-1)
	s.metrics.disconnectedAssignmentsForMetrics[s.databaseID] = s.assignmentsForMetrics
}

func (s *topicReadStream) probe(ctx context.Context, partitions map[topicPartition]*sourcecheck.Check) {
	if ctx.Err() != nil || s.ctx.Err() != nil {
		return
	}
	if group := s.metrics.partitionProbes; group != nil {
		group.batcher.probe(ctx, group.connection, s, partitions)
		return
	}
	probeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()

	probeTopicPartitions(probeCtx, s.driver, slices.Collect(maps.Keys(partitions)), func(partition topicPartition, startedAt time.Time, respondedAt time.Time) {
		if s.ctx.Err() == nil && probeCtx.Err() == nil {
			partitions[partition].RecordProbeResponse(startedAt, respondedAt)
		}
	})
}

func probeTopicPartitions(ctx context.Context, driver *ydb.Driver, partitions []topicPartition, record func(topicPartition, time.Time, time.Time)) {
	if ctx.Err() != nil {
		return
	}
	// A deadline is a budget for the metric, not a connection failure. Send
	// Canceled to gRPC so the scheduler's deadline cannot penalize the node.
	rpcCtx, cancel := context.WithCancel(context.WithValue(context.WithoutCancel(ctx), partitionProbeContextKey{}, struct{}{}))
	defer cancel()
	stop := context.AfterFunc(ctx, cancel)
	defer stop()

	byTopic := make(map[string]*Ydb_Topic.StreamReadMessage_InitRequest_TopicReadSettings)
	remaining := make(map[topicPartition]struct{}, len(partitions))
	for _, partition := range partitions {
		if byTopic[partition.topic] == nil {
			byTopic[partition.topic] = &Ydb_Topic.StreamReadMessage_InitRequest_TopicReadSettings{Path: partition.topic}
		}
		byTopic[partition.topic].PartitionIds = append(byTopic[partition.topic].PartitionIds, partition.id)
		remaining[partition] = struct{}{}
	}
	selectors := make([]*Ydb_Topic.StreamReadMessage_InitRequest_TopicReadSettings, 0, len(byTopic))
	for _, selector := range byTopic {
		selectors = append(selectors, selector)
	}

	startedAt := time.Now()
	client := Ydb_Topic_V1.NewTopicServiceClient(ydb.GRPCConn(driver))
	stream, err := client.StreamRead(rpcCtx)
	if err != nil {
		return
	}
	// A consumerless stream checks ReadTopic without joining the replication
	// consumer. Wait for assignments without confirming them or requesting data.
	if err := stream.Send(&Ydb_Topic.StreamReadMessage_FromClient{
		ClientMessage: &Ydb_Topic.StreamReadMessage_FromClient_InitRequest{
			InitRequest: &Ydb_Topic.StreamReadMessage_InitRequest{TopicsReadSettings: selectors},
		},
	}); err != nil {
		return
	}
	deadline, hasDeadline := ctx.Deadline()
	for len(remaining) > 0 {
		response, err := stream.Recv()
		respondedAt := time.Now()
		if err != nil || response.GetStatus() != Ydb.StatusIds_SUCCESS || ctx.Err() != nil ||
			hasDeadline && !respondedAt.Before(deadline) {
			return
		}
		partition := response.GetStartPartitionSessionRequest().GetPartitionSession()
		if partition == nil {
			continue
		}
		key := topicPartition{topic: partition.GetPath(), id: partition.GetPartitionId()}
		if _, requested := remaining[key]; requested {
			record(key, startedAt, respondedAt)
			delete(remaining, key)
		}
	}
}
