package metrics

import (
	"context"
	"strconv"

	"github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func topicPartition(database, topicForMetrics string, partitionForMetrics int64) sourcecheck.Partition {
	return sourcecheck.Partition{Database: database, Topic: topicForMetrics, Partition: strconv.FormatInt(partitionForMetrics, 10)}
}

// TopicChecks binds the reader's metric to the YDB consumer whose sessions are checked.
type TopicChecks struct {
	checks              *sourcecheck.Checks
	consumer            string
	sharedProbes        *sourcecheck.TopicConsumerProbes
	partitionForMetrics int64
}

func NewTopicChecks(checks *sourcecheck.Checks, consumer string) TopicChecks {
	return TopicChecks{checks: checks, consumer: consumer, sharedProbes: nil, partitionForMetrics: 0}
}

func (m TopicChecks) ForPartition(partition int64, sharedProbes *sourcecheck.TopicConsumerProbes) TopicChecks {
	m.sharedProbes = sharedProbes
	m.partitionForMetrics = partition
	return m
}

func (m TopicChecks) OnPartitionReadStart(info trace.TopicReaderPartitionReadStartResponseStartInfo) func(trace.TopicReaderPartitionReadStartResponseDoneInfo) {
	return func(done trace.TopicReaderPartitionReadStartResponseDoneInfo) {
		if m.checks != nil && done.Error == nil {
			m.checks.RegisterPartitionDone((*info.PartitionContext).Done(), topicPartition("", info.Topic, info.PartitionID))
		}
	}
}

// ProbeReader checks the live session. ReadMessageBatch may return buffered data.
func (m TopicChecks) ProbeReader(ctx context.Context, client *ydb.Driver, readSessionID func() string) {
	m.ProbeIdle(ctx, func(context.Context, string) (*ydb.Driver, string) { return client, readSessionID() })
}

func (m TopicChecks) NewReaderProbe(driver *ydb.Driver, readSessionID func() string) func() {
	if m.checks == nil {
		return nil
	}
	if m.sharedProbes == nil {
		return func() { m.ProbeReader(context.Background(), driver, readSessionID) }
	}
	probe := func(ctx context.Context, due map[sourcecheck.Partition]*sourcecheck.Check) {
		for key, check := range due {
			consumer := sourcecheck.TopicConsumer{Endpoint: driver.Endpoint(), Database: driver.Name(), Topic: key.Topic, Consumer: m.consumer}
			m.probeSharedPartition(ctx, consumer, driver.Topic(), readSessionID, check)
		}
	}
	return func() { m.checks.ProbeIdlePartitions(context.Background(), probe) }
}

func (m TopicChecks) probeSharedPartition(ctx context.Context, key sourcecheck.TopicConsumer, client topic.Client, readSessionID func() string, check *sourcecheck.Check) {
	sessionID := readSessionID()
	if sessionID == "" {
		return
	}
	sessions := m.sharedProbes.Sessions(ctx, key, func(ctx context.Context) map[int64]string {
		description, err := client.DescribeTopicConsumer(ctx, key.Topic, key.Consumer, topicoptions.IncludeConsumerStats())
		if err != nil {
			return nil
		}
		ids := make(map[int64]string, len(description.Partitions))
		for _, partition := range description.Partitions {
			ids[partition.PartitionID] = partition.PartitionConsumerStats.ReadSessionID
		}
		return ids
	})
	if readSessionID() == sessionID {
		sessions.RecordPartitionResponse(check, m.partitionForMetrics, sessionID)
	}
}

func (m TopicChecks) Assign(done <-chan struct{}, database string, topic string, partition int64) {
	if done != nil {
		m.checks.RegisterPartitionDone(done, topicPartition(database, topic, partition))
	}
}

func (m TopicChecks) Release(database string, topic string, partition int64) {
	if m.checks != nil {
		m.checks.Release(topicPartition(database, topic, partition))
	}
}

// ProbeIdle checks the active read session once per database and topic.
func (m TopicChecks) ProbeIdle(ctxForMetrics context.Context, sessionForMetrics func(context.Context, string) (*ydb.Driver, string)) {
	m.checks.ProbeIdlePartitions(ctxForMetrics, func(ctxForMetrics context.Context, partitionsForMetrics map[sourcecheck.Partition]*sourcecheck.Check) {
		sourcecheck.ProbeTopics(ctxForMetrics, partitionsForMetrics, func(database, topic string) {
			clientForMetrics, sessionIDForMetrics := sessionForMetrics(ctxForMetrics, database)
			if clientForMetrics != nil && sessionIDForMetrics != "" {
				m.probeTopic(ctxForMetrics, clientForMetrics, sessionIDForMetrics, database, topic, partitionsForMetrics)
			}
		})
	})
}

func (m TopicChecks) probeTopic(ctx context.Context, client *ydb.Driver, sessionID string, database string, topic string, partitions map[sourcecheck.Partition]*sourcecheck.Check) {
	description, err := client.Topic().DescribeTopicConsumer(ctx, topic, m.consumer, topicoptions.IncludeConsumerStats())
	if err != nil {
		return
	}
	for _, partition := range description.Partitions {
		key := topicPartition(database, topic, partition.PartitionID)
		if check := partitions[key]; check != nil && partition.PartitionConsumerStats.ReadSessionID == sessionID {
			check.RecordResponse()
		}
	}
}
