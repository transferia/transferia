package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/metrics/nop"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/pkg/abstract"
	cpclient "github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/config/env"
	"github.com/transferia/transferia/pkg/stats"
	"github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
	"github.com/transferia/transferia/pkg/util/queues/sequencer"
	mocksink "github.com/transferia/transferia/tests/helpers/mock_sink"
	sourcehelpers "github.com/transferia/transferia/tests/helpers/source"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestPartitionSource(t *testing.T) {
	kafkaCfgTemplate, err := SourceRecipe()
	require.NoError(t, err)

	t.Run("FullyReadOnePartition", func(t *testing.T) {
		topicName := "fully_read_topic"
		topicPartition := int32(2)

		kafkaCfg := *kafkaCfgTemplate
		kafkaCfg.Topic = topicName
		partitionDesc := PartitionDescription{
			Topic:     topicName,
			Partition: topicPartition,
		}

		testData := createTopicAndFillWithData(t, topicName, &kafkaCfg)

		src, err := NewPartitionSource("dtt", &kafkaCfg, partitionDesc, logger.Log, stats.NewSourceStats(solomon.NewRegistry(solomon.NewRegistryOpts())))
		require.NoError(t, err)

		result, err := sourcehelpers.WaitForItemsQueueToS3(src, 10, 500*time.Millisecond)
		require.NoError(t, err)

		topicPartitionData, ok := testData[topicPartition]
		require.True(t, ok)

		concatenatedResult := slices.Concat(result...)
		for idx, item := range concatenatedResult {
			require.Equal(t, topicName, item.QueueMessageMeta.TopicName)
			require.Equal(t, topicPartition, int32(item.QueueMessageMeta.PartitionNum))
			require.Equal(t, string(topicPartitionData[idx]), item.ColumnValues[4])
		}

		committedOffsets := fetchOffsets(t, "dtt", &kafkaCfg)
		require.NotNil(t, committedOffsets)
		require.Equal(t, int64(9), committedOffsets[topicName][partitionDesc.Partition].At)
	})

	t.Run("ReadOnePartitionFromSomeOffset", func(t *testing.T) {
		topicName := "read_topic_from_some_offset"
		topicPartition := int32(2)

		kafkaCfg := *kafkaCfgTemplate
		kafkaCfg.Topic = topicName
		partitionDesc := PartitionDescription{
			Topic:     topicName,
			Partition: topicPartition,
		}

		testData := createTopicAndFillWithData(t, topicName, &kafkaCfg)

		// create tmp source and commit a few messages before run
		src, err := NewPartitionSource("dtt", &kafkaCfg, partitionDesc, logger.Log, stats.NewSourceStats(solomon.NewRegistry(solomon.NewRegistryOpts())))
		require.NoError(t, err)

		require.NoError(t, src.reader.CommitMessages(context.Background(), []kgo.Record{
			{Topic: topicName, Partition: topicPartition, Offset: 0},
			{Topic: topicName, Partition: topicPartition, Offset: 1},
			{Topic: topicName, Partition: topicPartition, Offset: 2},
		}...))
		src.Stop()

		src, err = NewPartitionSource("dtt", &kafkaCfg, partitionDesc, logger.Log, stats.NewSourceStats(solomon.NewRegistry(solomon.NewRegistryOpts())))
		require.NoError(t, err)

		result, err := sourcehelpers.WaitForItemsQueueToS3(src, 7, 500*time.Millisecond)
		require.NoError(t, err)

		topicPartitionData, ok := testData[topicPartition]
		require.True(t, ok)

		topicPartitionData = topicPartitionData[3:]

		concatenatedResult := slices.Concat(result...)
		for idx, item := range concatenatedResult {
			require.Equal(t, topicName, item.QueueMessageMeta.TopicName)
			require.Equal(t, topicPartition, int32(item.QueueMessageMeta.PartitionNum))
			require.Equal(t, string(topicPartitionData[idx]), item.ColumnValues[4])
		}

		committedOffsets := fetchOffsets(t, "dtt", &kafkaCfg)
		require.NotNil(t, committedOffsets)
		require.Equal(t, int64(9), committedOffsets[topicName][partitionDesc.Partition].At)
	})
}

func createTopicAndFillWithData(t *testing.T, topicName string, sourceCfg *KafkaSource) map[int32][][]byte {
	cl := newClient(t, sourceCfg)
	defer cl.Close()

	admCl := kadm.NewClient(cl)

	ctx := context.Background()
	createResponse, err := admCl.CreateTopic(ctx, 3, 1, nil, topicName)
	require.NoError(t, err)
	require.NoError(t, createResponse.Err)

	testData := make(map[int32][][]byte)
	records := make([]*kgo.Record, 0)
	for partition := int32(0); partition < 3; partition++ {
		for i := 0; i < 10; i++ {
			val := []byte(fmt.Sprintf("test_message offset %d, partition %d", i, partition))
			records = append(records, &kgo.Record{
				Topic:     topicName,
				Partition: partition,
				Value:     val,
			})

			testData[partition] = append(testData[partition], val)
		}
	}

	produceRes := cl.ProduceSync(ctx, records...)
	require.NoError(t, produceRes.FirstErr())

	return testData
}

func fetchOffsets(t *testing.T, group string, sourceCfg *KafkaSource) map[string]map[int32]kadm.Offset {
	cl := newClient(t, sourceCfg)
	defer cl.Close()

	admCl := kadm.NewClient(cl)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	defer cancel()

	resTmp, err := admCl.ListGroups(ctx)
	require.NoError(t, err)
	groups := resTmp.Groups()
	require.NotNil(t, groups)

	res, err := admCl.FetchOffsets(ctx, group)
	require.NoError(t, err)
	require.NoError(t, res.Error())
	off := res.Offsets()

	return off
}

func newClient(t *testing.T, sourceCfg *KafkaSource) *kgo.Client {
	brokers, err := ResolveBrokers(sourceCfg.Connection)
	require.NoError(t, err)
	tlsConfig, err := sourceCfg.Connection.TLSConfig()
	require.NoError(t, err)

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DialTLSConfig(tlsConfig),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	require.NoError(t, err)

	return cl
}

var _ messageReader = (*pausedCommitReader)(nil)

type pausedCommitReader struct {
	mockKafkaReader
	committing chan struct{}
	resume     chan struct{}
}

func (r *pausedCommitReader) CommitMessages(_ context.Context, _ ...kgo.Record) error {
	close(r.committing)
	<-r.resume
	return nil
}

func TestPendingAgeIncludesKafkaOffsetCommit(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	attemptMetrics := stats.NewReplicationAttemptMetrics(registry)
	stop := attemptMetrics.Start()
	defer stop()
	metrics := attemptMetrics.BuildSourceStats(nop.Registry{}).BuildRegisteredSourceStats()
	defer metrics.Close()
	reader := &pausedCommitReader{mockKafkaReader: mockKafkaReader{}, committing: make(chan struct{}), resume: make(chan struct{})}
	source := &PartitionSource{
		Source: &Source{
			ctx:       context.Background(),
			reader:    reader,
			sequencer: sequencer.NewSequencer(),
			logger:    logger.Log,
			metrics:   metrics,
		},
		partitionDesc: PartitionDescription{Topic: "events", Partition: 7},
	}
	metrics.StartWaitingForPositionConfirmation(stats.OrderedPosition(abstract.Partition{Cluster: "", Topic: "events", Partition: 7}, uint64(42)))
	require.NoError(t, source.sequencer.StartProcessing(offsetsToQueueMessages("events", 7, []uint64{42})))
	done := make(chan error, 1)
	go func() { done <- source.queueToS3Ack(abstract.QueueResult{Offsets: []uint64{42}}) }()
	var resume sync.Once
	release := func() { resume.Do(func() { close(reader.resume) }) }
	defer release()
	select {
	case <-reader.committing:
	case <-time.After(5 * time.Second):
		t.Fatal("source did not reach offset commit")
	}
	age := func() float64 {
		snapshot, err := registry.Gather()
		require.NoError(t, err)
		return snapshot.List()[0].Value().(float64)
	}
	require.Eventually(t, func() bool { return age() > 0 }, 5*time.Second, 10*time.Millisecond)
	release()
	require.NoError(t, <-done)
	require.Eventually(t, func() bool { return age() == 0 }, 5*time.Second, 10*time.Millisecond)
}

func TestPartitionSourcesShareBrokerProbe(t *testing.T) {
	if !env.In(env.EnvironmentInternal) {
		t.Skip("source check metrics are enabled only in internal installations")
	}

	const topic = "shared_partition_probe"
	cfg, err := SourceRecipe()
	require.NoError(t, err)
	cfg.Topic = topic
	admin := newClient(t, cfg)
	t.Cleanup(admin.Close)
	result, err := kadm.NewClient(admin).CreateTopic(t.Context(), 2, 1, nil, topic)
	require.NoError(t, err)
	require.NoError(t, result.Err)

	registry := solomon.NewRegistry(nil)
	provider := New(logger.Log, registry, cpclient.NewFakeClient(), &model.Transfer{ID: "shared-probe", Src: cfg}, &model.TransferOperation{}).(*Provider)
	attempt := stats.NewReplicationAttemptMetrics(registry)
	start := func(partition uint32) abstract.QueueToS3Source {
		src, err := provider.PartitionSource(abstract.NewPartition(topic, partition), attempt)
		require.NoError(t, err)
		done := make(chan error, 1)
		go func() { done <- src.Run(mocksink.NewMockQueueToS3Sink(nil, nil, nil)) }()
		t.Cleanup(func() {
			src.Stop()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) && !errors.Is(err, kgo.ErrClientClosed) {
					require.NoError(t, err)
				}
			case <-time.After(10 * time.Second):
				t.Errorf("partition %d did not stop", partition)
			}
		})
		return src
	}
	first := start(0)
	start(1)
	timestamps := func() map[string]float64 {
		result := make(map[string]float64)
		metrics, err := registry.Gather()
		if err != nil {
			return result
		}
		for _, metric := range metrics.List() {
			if metric.Name() == "replication.source_checked_at" && metric.Labels()["topic"] == topic {
				result[metric.Labels()["partition"]] = metric.Value().(float64)
			}
		}
		return result
	}
	require.Eventually(t, func() bool {
		values := timestamps()
		return values["0"] > 0 && values["1"] > 0
	}, sourcecheck.ProbeInterval+15*time.Second, 100*time.Millisecond)
	first.Stop()
	values := timestamps()
	require.NotContains(t, values, "0")
	require.Positive(t, values["1"])
}
