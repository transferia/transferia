package metrics

import (
	"context"
	"strconv"
	"time"

	"github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// SourceChecks tracks responses for the partitions assigned to one Kafka reader.
type SourceChecks struct {
	checksMetrics            *sourcecheck.Checks
	probeOptionsForMetrics   []kgo.Opt
	probeClientForMetrics    *kgo.Client
	requestShardedForMetrics func(context.Context, kmsg.Request) []kgo.ResponseShard
}

var (
	_ kgo.HookNewClient    = (*SourceChecks)(nil)
	_ kgo.HookClientClosed = (*SourceChecks)(nil)
)

func NewSourceChecks(checksMetrics *sourcecheck.Checks) *SourceChecks {
	if checksMetrics == nil {
		return nil
	}
	return &SourceChecks{
		checksMetrics:            checksMetrics,
		probeOptionsForMetrics:   nil,
		probeClientForMetrics:    nil,
		requestShardedForMetrics: nil,
	}
}

// OnNewClient starts a probe client with no request retries, preserving
// successful partition results when another partition must refresh its leader.
func (m *SourceChecks) OnNewClient(reader *kgo.Client) {
	clientForMetrics, err := kgo.NewClient(m.probeOptionsForMetrics...)
	if err != nil {
		m.requestShardedForMetrics = reader.RequestSharded
		return
	}
	m.probeClientForMetrics = clientForMetrics
	m.requestShardedForMetrics = clientForMetrics.RequestSharded
}

func (m *SourceChecks) OnClientClosed(_ *kgo.Client) {
	if m.probeClientForMetrics != nil {
		m.probeClientForMetrics.Close()
	}
}

func probeClientOptions(opts []kgo.Opt) []kgo.Opt {
	return append(append([]kgo.Opt(nil), opts...), kgo.ConsumerGroup(""), kgo.RequestRetries(0), kgo.ConnIdleTimeout(3*sourcecheck.ProbeInterval))
}

func (m *SourceChecks) ClientOptions(opts []kgo.Opt) []kgo.Opt {
	if m == nil {
		return opts
	}
	m.probeOptionsForMetrics = probeClientOptions(opts)
	return append(opts, kgo.WithHooks(m))
}

func (m *SourceChecks) GroupOptions(opts []kgo.Opt) []kgo.Opt {
	if m == nil {
		return opts
	}
	return append(m.ClientOptions(opts),
		kgo.OnPartitionsAssigned(func(ctx context.Context, _ *kgo.Client, topicsForMetrics map[string][]int32) {
			assignedForMetrics := false
			for topicForMetrics, partitionsForMetrics := range topicsForMetrics {
				for _, partitionForMetrics := range partitionsForMetrics {
					m.Assign(topicForMetrics, partitionForMetrics)
					assignedForMetrics = true
				}
			}
			if assignedForMetrics {
				m.checksMetrics.ProbeIdlePartitions(ctx, m.probeOffsets)
			}
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, partitionsForMetrics map[string][]int32) {
			m.Release(partitionsForMetrics)
		}),
	)
}

func sourcePartition(topicForMetrics string, partitionForMetrics int32) sourcecheck.Partition {
	return sourcecheck.Partition{Database: "", Topic: topicForMetrics, Partition: strconv.FormatInt(int64(partitionForMetrics), 10)}
}

func (m *SourceChecks) Assign(topicForMetrics string, partitionForMetrics int32) {
	if m != nil {
		m.checksMetrics.RegisterPartition(sourcePartition(topicForMetrics, partitionForMetrics))
	}
}

func (m *SourceChecks) Release(topicsForMetrics map[string][]int32) {
	if m == nil {
		return
	}
	for topicForMetrics, partitionsForMetrics := range topicsForMetrics {
		for _, partitionForMetrics := range partitionsForMetrics {
			m.checksMetrics.Release(sourcePartition(topicForMetrics, partitionForMetrics))
		}
	}
}

// ProbeIdlePartitionsBeforeFetch bounds the next poll so idle assignments get
// another broker check even when the normal fetch backoff exceeds a minute.
func (m *SourceChecks) ProbeIdlePartitionsBeforeFetch(ctxForMetrics context.Context, fetchTimeout time.Duration) time.Duration {
	if m == nil {
		return fetchTimeout
	}
	nextProbeForMetrics := m.checksMetrics.ProbeIdlePartitions(ctxForMetrics, m.probeOffsets)
	return min(fetchTimeout, time.Until(nextProbeForMetrics))
}

// PollRecords timing out is a local deadline. ListOffsets receives a
// partition-specific broker response even on topics with no new records.
func (m *SourceChecks) probeOffsets(ctxForMetrics context.Context, partitionsForMetrics map[sourcecheck.Partition]*sourcecheck.Check) {
	probeOffsets(ctxForMetrics, m.requestShardedForMetrics, partitionsForMetrics)
}

func probeOffsets(ctxForMetrics context.Context, requestSharded func(context.Context, kmsg.Request) []kgo.ResponseShard, partitionsForMetrics map[sourcecheck.Partition]*sourcecheck.Check) {
	byTopicForMetrics := make(map[string][]kmsg.ListOffsetsRequestTopicPartition)
	for keyForMetrics := range partitionsForMetrics {
		idForMetrics, errForMetrics := strconv.ParseInt(keyForMetrics.Partition, 10, 32)
		if errForMetrics != nil {
			continue
		}
		partForMetrics := kmsg.NewListOffsetsRequestTopicPartition()
		partForMetrics.Partition = int32(idForMetrics)
		partForMetrics.Timestamp = -1
		byTopicForMetrics[keyForMetrics.Topic] = append(byTopicForMetrics[keyForMetrics.Topic], partForMetrics)
	}
	reqForMetrics := kmsg.NewPtrListOffsetsRequest()
	for nameForMetrics, partsForMetrics := range byTopicForMetrics {
		topicForMetrics := kmsg.NewListOffsetsRequestTopic()
		topicForMetrics.Topic = nameForMetrics
		topicForMetrics.Partitions = partsForMetrics
		reqForMetrics.Topics = append(reqForMetrics.Topics, topicForMetrics)
	}
	for _, shardForMetrics := range requestSharded(ctxForMetrics, reqForMetrics) {
		if shardForMetrics.Err != nil {
			continue
		}
		respForMetrics := shardForMetrics.Resp.(*kmsg.ListOffsetsResponse)
		for _, topicForMetrics := range respForMetrics.Topics {
			for _, partForMetrics := range topicForMetrics.Partitions {
				if partForMetrics.ErrorCode != 0 {
					continue
				}
				keyForMetrics := sourcePartition(topicForMetrics.Topic, partForMetrics.Partition)
				partitionsForMetrics[keyForMetrics].RecordResponse()
			}
		}
	}
}
