package metrics

import (
	"context"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	sourcecheck "github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/credentials"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topiclistener"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicreader"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const (
	statusTestTopic     = "/Root/orders"
	statusTestPartition = 3
	statusTestSession   = 42
)

type statusTestServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer
	topic           string
	deniedTopic     string
	statusRequested chan struct{}
	probeDone       chan struct{}
	probeContext    chan context.Context
	partitions      []int64
	reply           chan struct{}
	replyToRead     bool
	describeCalls   atomic.Int64
	readCalls       atomic.Int64
	probeCalls      atomic.Int64
}

func (s *statusTestServer) DescribeConsumer(context.Context, *Ydb_Topic.DescribeConsumerRequest) (*Ydb_Topic.DescribeConsumerResponse, error) {
	s.describeCalls.Add(1)
	return nil, status.Error(codes.PermissionDenied, "DescribeConsumer denied")
}

func (s *statusTestServer) StreamRead(stream Ydb_Topic_V1.TopicService_StreamReadServer) error {
	request, err := stream.Recv()
	if err != nil {
		return err
	}
	init := request.GetInitRequest()
	if init == nil {
		return status.Error(codes.InvalidArgument, "expected read init")
	}
	if err := stream.Send(&Ydb_Topic.StreamReadMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_InitResponse{
			InitResponse: &Ydb_Topic.StreamReadMessage_InitResponse{SessionId: "read-session"},
		},
	}); err != nil {
		return err
	}
	switch init.GetConsumer() {
	case "":
		return s.probePartition(stream, init.GetTopicsReadSettings())
	case "consumer":
		return s.readPartition(stream)
	default:
		return status.Error(codes.PermissionDenied, "unexpected read consumer")
	}
}

func (s *statusTestServer) probePartition(stream Ydb_Topic_V1.TopicService_StreamReadServer, selectors []*Ydb_Topic.StreamReadMessage_InitRequest_TopicReadSettings) error {
	s.probeCalls.Add(1)
	if s.probeDone != nil {
		defer close(s.probeDone)
	}
	if s.probeContext != nil {
		s.probeContext <- stream.Context()
	}
	for _, selector := range selectors {
		if selector.GetPath() == s.deniedTopic {
			return status.Error(codes.PermissionDenied, "probe read denied")
		}
	}
	if len(selectors) != 1 || selectors[0].GetPath() != s.topic {
		return status.Error(codes.InvalidArgument, "unexpected probe topic")
	}
	expected := s.partitions
	if expected == nil {
		expected = []int64{statusTestPartition}
	}
	partitions := slices.Clone(selectors[0].GetPartitionIds())
	slices.Sort(partitions)
	if !slices.Equal(partitions, expected) {
		return status.Error(codes.InvalidArgument, "probe must select the assigned partition")
	}
	select {
	case s.statusRequested <- struct{}{}:
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	select {
	case <-s.reply:
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	for index, partition := range partitions {
		if err := stream.Send(startStatusTestPartition(s.topic, statusTestSession+1+int64(index), partition)); err != nil {
			return err
		}
	}
	if _, err := stream.Recv(); err != nil {
		return err
	}
	return status.Error(codes.InvalidArgument, "probe should stop before reading data")
}

func (s *statusTestServer) readPartition(stream Ydb_Topic_V1.TopicService_StreamReadServer) error {
	s.readCalls.Add(1)
	if err := stream.Send(startStatusTestPartition(s.topic, statusTestSession, statusTestPartition)); err != nil {
		return err
	}
	for {
		request, err := stream.Recv()
		if err != nil {
			return err
		}
		switch request.GetClientMessage().(type) {
		case *Ydb_Topic.StreamReadMessage_FromClient_StartPartitionSessionResponse:
		case *Ydb_Topic.StreamReadMessage_FromClient_ReadRequest:
			if s.replyToRead {
				err := stream.Send(&Ydb_Topic.StreamReadMessage_FromServer{
					Status: Ydb.StatusIds_SUCCESS,
					ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_ReadResponse{
						ReadResponse: &Ydb_Topic.StreamReadMessage_ReadResponse{BytesSize: 1},
					},
				})
				if err != nil {
					return err
				}
			}
		default:
			return status.Error(codes.InvalidArgument, "unexpected request on replication stream")
		}
	}
}

func openStatusTestDriver(t *testing.T, ctx context.Context, metrics *TopicChecks, broker *statusTestServer) *ydb.Driver {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	Ydb_Topic_V1.RegisterTopicServiceServer(server, broker)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	opts := []ydb.Option{
		ydb.WithBalancer(balancers.SingleConn()),
		ydb.WithDiscoveryInterval(-1),
		ydb.With(config.WithGrpcOptions(grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}))),
	}
	opts = append(opts, metrics.DriverOptionsForDatabase(func(driver *ydb.Driver) (string, bool) {
		return "crux", driver.Endpoint() == "test:2135" && driver.Name() == "/Root"
	})...)
	driver, err := ydb.Open(ctx, "grpc://test:2135/Root", opts...)
	require.NoError(t, err)
	return driver
}

func startStatusTestPartition(topic string, sessionID int64, partitionID int64) *Ydb_Topic.StreamReadMessage_FromServer {
	return &Ydb_Topic.StreamReadMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_StartPartitionSessionRequest{
			StartPartitionSessionRequest: &Ydb_Topic.StreamReadMessage_StartPartitionSessionRequest{
				PartitionSession: &Ydb_Topic.StreamReadMessage_PartitionSession{
					PartitionSessionId: sessionID,
					Path:               topic,
					PartitionId:        partitionID,
				},
				PartitionOffsets: &Ydb_Topic.OffsetsRange{},
			},
		},
	}
}

type assignmentTestStream struct {
	grpc.ClientStream
	err error
}

var _ grpc.ClientStream = (*assignmentTestStream)(nil)

func (s *assignmentTestStream) SendMsg(any) error { return s.err }

func TestTopicStreamReportsAssignmentCount(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	meter := sourcecheck.NewMeter(registry)
	defer meter.Close()
	metrics := NewTopicChecks(meter.NewChecks())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := &assignmentTestStream{}
	stream := metrics.observeStream(ctx, cancel, transport, nil, "crux")
	assigned := func() float64 {
		snapshot, err := registry.Gather()
		require.NoError(t, err)
		for _, metric := range snapshot.List() {
			if metric.Name() == "replication.source_partitions_assigned" {
				return metric.Value().(float64)
			}
		}
		t.Fatal("assignment metric is absent")
		return -2
	}
	require.EqualValues(t, -1, assigned())
	initResponse := &Ydb_Topic.StreamReadMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_InitResponse{
			InitResponse: &Ydb_Topic.StreamReadMessage_InitResponse{SessionId: "session"},
		},
	}
	stream.observeAssignment(initResponse)
	require.Zero(t, assigned())
	stream.observeAssignment(startStatusTestPartition(statusTestTopic, statusTestSession, statusTestPartition))
	require.EqualValues(t, 1, assigned(), "count the assignment even before accepting it")
	stream.confirmPartition(statusTestSession)
	require.EqualValues(t, 1, assigned())
	stream.observeAssignment(&Ydb_Topic.StreamReadMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_StopPartitionSessionRequest{
			StopPartitionSessionRequest: &Ydb_Topic.StreamReadMessage_StopPartitionSessionRequest{PartitionSessionId: statusTestSession, Graceful: true},
		},
	})
	require.EqualValues(t, 1, assigned(), "graceful stop may still have buffered messages")
	reply := &Ydb_Topic.StreamReadMessage_FromClient{
		ClientMessage: &Ydb_Topic.StreamReadMessage_FromClient_StopPartitionSessionResponse{
			StopPartitionSessionResponse: &Ydb_Topic.StreamReadMessage_StopPartitionSessionResponse{PartitionSessionId: statusTestSession},
		},
	}
	transport.err = status.Error(codes.Unavailable, "send failed")
	require.Error(t, stream.SendMsg(reply))
	require.EqualValues(t, 1, assigned())
	transport.err = nil
	require.NoError(t, stream.SendMsg(reply))
	require.Zero(t, assigned())
	stream.observeAssignment(startStatusTestPartition(statusTestTopic, statusTestSession+1, statusTestPartition))
	require.EqualValues(t, 1, assigned())
	stream.observeAssignment(&Ydb_Topic.StreamReadMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_StopPartitionSessionRequest{
			StopPartitionSessionRequest: &Ydb_Topic.StreamReadMessage_StopPartitionSessionRequest{PartitionSessionId: statusTestSession + 1},
		},
	})
	require.Zero(t, assigned())
	stream.observeAssignment(startStatusTestPartition(statusTestTopic, statusTestSession+2, statusTestPartition))
	otherCtx, otherCancel := context.WithCancel(context.Background())
	defer otherCancel()
	other := metrics.observeStream(otherCtx, otherCancel, transport, nil, "another-db")
	other.observeAssignment(initResponse)
	require.EqualValues(t, 1, assigned())
	cancel()
	require.Eventually(t, func() bool { return assigned() == -1 }, time.Second, time.Millisecond)
	reconnectCtx, reconnectCancel := context.WithCancel(context.Background())
	defer reconnectCancel()
	reconnected := metrics.observeStream(reconnectCtx, reconnectCancel, transport, nil, "crux")
	require.EqualValues(t, -1, assigned(), "replacement stream is not initialized yet")
	reconnected.observeAssignment(initResponse)
	require.Zero(t, assigned())
}

func TestTopicChecksUseIdleReadSession(t *testing.T) {
	type topicReader interface {
		WaitInit(context.Context) error
		Close(context.Context) error
	}
	tests := []struct {
		name  string
		start func(driver *ydb.Driver, selectors []topicoptions.ReadSelector) (topicReader, error)
	}{
		{
			name: "listener",
			start: func(driver *ydb.Driver, selectors []topicoptions.ReadSelector) (topicReader, error) {
				return driver.Topic().StartListener("consumer", topiclistener.BaseHandler{}, selectors)
			},
		},
		{
			name: "table changefeed reader",
			start: func(driver *ydb.Driver, selectors []topicoptions.ReadSelector) (topicReader, error) {
				return driver.Topic().StartReader("consumer", selectors)
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			registry := solomon.NewRegistry(nil)
			checks := sourcecheck.New(registry)
			defer checks.Close()
			metrics := NewTopicChecks(checks)

			broker := &statusTestServer{
				topic:           statusTestTopic,
				statusRequested: make(chan struct{}),
				reply:           make(chan struct{}),
			}
			driver := openStatusTestDriver(t, ctx, metrics, broker)
			defer func() { _ = driver.Close(ctx) }()

			reader, err := test.start(driver, []topicoptions.ReadSelector{{Path: statusTestTopic}})
			require.NoError(t, err)
			defer func() { _ = reader.Close(ctx) }()
			require.NoError(t, reader.WaitInit(ctx))
			if batchReader, ok := reader.(*topicreader.Reader); ok {
				// The batch reader confirms assignments while polling for messages.
				pollCtx, cancelPoll := context.WithTimeout(ctx, 200*time.Millisecond)
				_, err := batchReader.ReadMessagesBatch(pollCtx)
				cancelPoll()
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}

			partition := sourcecheck.Partition{Database: "crux", Topic: statusTestTopic, Partition: "3"}
			require.Eventually(t, func() bool {
				return checks.Partition(partition) != nil
			}, time.Second, time.Millisecond)

			metrics.Probe()
			select {
			case <-broker.statusRequested:
			case <-ctx.Done():
				t.Fatal("the broker received no partition probe")
			}
			sensors, err := registry.Gather()
			require.NoError(t, err)
			require.Len(t, sensors.List(), 1)
			require.EqualValues(t, 0, sensors.List()[0].Value())
			close(broker.reply)
			require.Eventually(t, func() bool {
				sensors, err := registry.Gather()
				return err == nil && len(sensors.List()) == 1 && sensors.List()[0].Value().(float64) > 0
			}, time.Second, time.Millisecond)
			require.Zero(t, broker.describeCalls.Load())
			require.EqualValues(t, 1, broker.readCalls.Load())
			require.EqualValues(t, 1, broker.probeCalls.Load())

			require.NoError(t, reader.Close(ctx))
			require.Eventually(t, func() bool {
				return checks.Partition(partition) == nil
			}, time.Second, time.Millisecond)
		})
	}
}

func TestTopicProbeTimeoutKeepsReadStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	registry := solomon.NewRegistry(nil)
	checks := sourcecheck.New(registry)
	defer checks.Close()
	metrics := NewTopicChecks(checks)
	broker := &statusTestServer{
		topic:           statusTestTopic,
		statusRequested: make(chan struct{}, 1),
		probeDone:       make(chan struct{}),
		probeContext:    make(chan context.Context, 1),
		reply:           make(chan struct{}),
		replyToRead:     true,
	}
	driver := openStatusTestDriver(t, ctx, metrics, broker)
	defer func() { _ = driver.Close(ctx) }()

	client := Ydb_Topic_V1.NewTopicServiceClient(ydb.GRPCConn(driver))
	stream, err := client.StreamRead(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&Ydb_Topic.StreamReadMessage_FromClient{
		ClientMessage: &Ydb_Topic.StreamReadMessage_FromClient_InitRequest{
			InitRequest: &Ydb_Topic.StreamReadMessage_InitRequest{Consumer: "consumer"},
		},
	}))
	init, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, init.GetInitResponse())
	start, err := stream.Recv()
	require.NoError(t, err)
	session := start.GetStartPartitionSessionRequest().GetPartitionSession()
	require.NotNil(t, session)
	require.NoError(t, stream.Send(&Ydb_Topic.StreamReadMessage_FromClient{
		ClientMessage: &Ydb_Topic.StreamReadMessage_FromClient_StartPartitionSessionResponse{
			StartPartitionSessionResponse: &Ydb_Topic.StreamReadMessage_StartPartitionSessionResponse{
				PartitionSessionId: session.GetPartitionSessionId(),
			},
		},
	}))

	key := sourcecheck.Partition{Database: "crux", Topic: statusTestTopic, Partition: "3"}
	row := checks.Partition(key)
	require.NotNil(t, row)

	probeCtx, cancelProbe := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancelProbe()
	metrics.probePartitions(probeCtx, map[sourcecheck.Partition]*sourcecheck.Check{key: row})
	<-probeCtx.Done()
	require.ErrorIs(t, probeCtx.Err(), context.DeadlineExceeded)
	require.Len(t, broker.statusRequested, 1)
	select {
	case <-broker.probeDone:
	case <-ctx.Done():
		t.Fatal("the timed-out probe is still open")
	}
	select {
	case rpcCtx := <-broker.probeContext:
		_, hasDeadline := rpcCtx.Deadline()
		require.False(t, hasDeadline, "probe should not send a gRPC deadline")
		require.ErrorIs(t, rpcCtx.Err(), context.Canceled)
	default:
		t.Fatal("broker did not observe the probe context")
	}
	require.Same(t, row, checks.Partition(key))
	sensors, err := registry.Gather()
	require.NoError(t, err)
	require.Len(t, sensors.List(), 1)
	require.EqualValues(t, 0, sensors.List()[0].Value())

	require.NoError(t, stream.Send(&Ydb_Topic.StreamReadMessage_FromClient{
		ClientMessage: &Ydb_Topic.StreamReadMessage_FromClient_ReadRequest{
			ReadRequest: &Ydb_Topic.StreamReadMessage_ReadRequest{BytesSize: 1},
		},
	}))
	response, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, response.GetReadResponse())
	require.EqualValues(t, 1, broker.readCalls.Load())
	require.EqualValues(t, 1, broker.probeCalls.Load())
}

func TestPartitionReadersBatchProbesByConnection(t *testing.T) {
	testCredentials := credentials.NewAccessTokenCredentials("test-token")
	tests := []struct {
		name              string
		secondTopic       string
		secondCredentials credentials.Credentials
		deniedTopic       string
		expectedCalls     int64
	}{
		{
			name:              "same topic and credentials",
			secondTopic:       statusTestTopic,
			secondCredentials: testCredentials,
			deniedTopic:       "",
			expectedCalls:     1,
		},
		{
			name:              "different credentials",
			secondTopic:       statusTestTopic,
			secondCredentials: credentials.NewAccessTokenCredentials("another-test-token"),
			deniedTopic:       "",
			expectedCalls:     2,
		},
		{
			name:              "different topics with one denied",
			secondTopic:       "/Root/invoices",
			secondCredentials: testCredentials,
			deniedTopic:       statusTestTopic,
			expectedCalls:     2,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var batcher PartitionProbeBatcher

			connection := ProbeConnection{
				Endpoint:         "test:2135",
				Database:         "/Root",
				Topic:            statusTestTopic,
				Credentials:      testCredentials,
				TLSEnabled:       false,
				RootCAFiles:      "",
				TLSCACertificate: "",
			}
			var brokers []*statusTestServer
			var registries []*solomon.Registry
			var tasks []func()
			for i, partitionID := range []int64{3, 4} {
				if i == 1 {
					connection.Topic = test.secondTopic
					connection.Credentials = test.secondCredentials
				}
				registry := solomon.NewRegistry(nil)
				registries = append(registries, registry)
				checks := sourcecheck.New(registry)
				defer checks.Close()
				metrics := NewPartitionTopicChecks(checks, &batcher, connection)
				expected := []int64{partitionID}
				if test.expectedCalls == 1 {
					expected = []int64{3, 4}
				}
				broker := &statusTestServer{
					topic:           connection.Topic,
					deniedTopic:     test.deniedTopic,
					statusRequested: make(chan struct{}, 1),
					reply:           make(chan struct{}),
					partitions:      expected,
				}
				close(broker.reply)
				brokers = append(brokers, broker)
				driver := openStatusTestDriver(t, ctx, metrics, broker)
				defer func() { _ = driver.Close(ctx) }()

				streamCtx, cancelStream := context.WithCancel(ctx)
				defer cancelStream()
				stream := metrics.observeStream(streamCtx, cancelStream, nil, driver, "crux")
				stream.observeAssignment(startStatusTestPartition(connection.Topic, statusTestSession, partitionID))
				stream.confirmPartition(statusTestSession)
				key := sourcecheck.Partition{Database: "crux", Topic: connection.Topic, Partition: strconv.FormatInt(partitionID, 10)}
				tasks = append(tasks, func() {
					metrics.probePartitions(ctx, map[sourcecheck.Partition]*sourcecheck.Check{key: checks.Partition(key)})
				})
			}
			var probes sync.WaitGroup
			for _, task := range tasks {
				probes.Go(task)
			}
			probes.Wait()
			for i, registry := range registries {
				sensors, err := registry.Gather()
				require.NoError(t, err)
				require.Len(t, sensors.List(), 1)
				timestamp := sensors.List()[0].Value().(float64)
				if brokers[i].topic == test.deniedTopic {
					require.Zero(t, timestamp)
				} else {
					require.Positive(t, timestamp)
				}
			}
			calls := brokers[0].probeCalls.Load() + brokers[1].probeCalls.Load()
			require.Equal(t, test.expectedCalls, calls)
		})
	}
}
