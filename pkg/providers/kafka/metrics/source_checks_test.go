package metrics

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestPartitionChecksProbeAndRebalance(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	checksMetrics := sourcecheck.New(registry)
	defer checksMetrics.Close()
	sourceChecksMetrics := NewSourceChecks(checksMetrics)
	client, err := kgo.NewClient(sourceChecksMetrics.GroupOptions([]kgo.Opt{kgo.ConsumerGroup("test")})...)
	require.NoError(t, err)
	defer client.Close()
	onAssigned := client.OptValue(kgo.OnPartitionsAssigned).(func(context.Context, *kgo.Client, map[string][]int32))
	checksMetrics.RegisterPartition(sourcePartition("orders", 3)).RecordResponse()
	var calls atomic.Int32
	sourceChecksMetrics.requestShardedForMetrics = func(ctx context.Context, r kmsg.Request) []kgo.ResponseShard {
		req := r.(*kmsg.ListOffsetsRequest)
		assert.Len(t, req.Topics, 1)
		topic := req.Topics[0]
		assert.Equal(t, "orders", topic.Topic)
		var partitions []int32
		for _, part := range topic.Partitions {
			assert.EqualValues(t, -1, part.Timestamp)
			partitions = append(partitions, part.Partition)
		}
		switch calls.Add(1) {
		case 1:
			assert.ElementsMatch(t, []int32{0, 1, 2}, partitions)
			sourceChecksMetrics.Release(map[string][]int32{"orders": {1}})
			onAssigned(t.Context(), client, map[string][]int32{"orders": {1}})
			onAssigned(t.Context(), client, map[string][]int32{"orders": {4}})
			return []kgo.ResponseShard{
				{Err: errors.New("disconnected broker")},
				{Resp: &kmsg.ListOffsetsResponse{Topics: []kmsg.ListOffsetsResponseTopic{{
					Topic: "orders", Partitions: []kmsg.ListOffsetsResponseTopicPartition{
						{Partition: 1}, {Partition: 2, ErrorCode: 6}, {Partition: 0},
					},
				}}}},
			}
		case 2:
			assert.NoError(t, ctx.Err())
			assert.ElementsMatch(t, []int32{1, 4}, partitions)
			return []kgo.ResponseShard{{Resp: &kmsg.ListOffsetsResponse{Topics: []kmsg.ListOffsetsResponseTopic{{
				Topic: "orders", Partitions: []kmsg.ListOffsetsResponseTopicPartition{{Partition: 4}},
			}}}}}
		default:
			t.Error("unexpected extra probe")
			return nil
		}
	}
	// The initial assignment and both reassignments arrive without another fetch.
	onAssigned(t.Context(), client, map[string][]int32{"orders": {0, 1, 2, 3}})
	require.Eventually(t, func() bool {
		snapshot, err := registry.Gather()
		if err != nil {
			return false
		}
		for _, m := range snapshot.List() {
			if m.Labels()["partition"] == "4" && m.Value().(float64) > 0 {
				return true
			}
		}
		return false
	}, time.Second, time.Millisecond)
	require.EqualValues(t, 2, calls.Load())
	snapshot, err := registry.Gather()
	require.NoError(t, err)
	rows := make(map[string]float64)
	for _, m := range snapshot.List() {
		if m.Name() == "replication.source_checked_at" {
			rows[m.Labels()["partition"]] = m.Value().(float64)
		}
	}
	require.Len(t, rows, 5)
	require.Positive(t, rows["0"])
	require.Zero(t, rows["1"], "an old broker response must not update the new assignment")
	require.Zero(t, rows["2"])
	require.Positive(t, rows["3"])
	require.Positive(t, rows["4"])
}

func TestClientOptionsBindProbes(t *testing.T) {
	for _, isGroup := range []bool{false, true} {
		checksMetrics := sourcecheck.New(solomon.NewRegistry(nil))
		sourceCheckMetrics := NewSourceChecks(checksMetrics)
		opts := []kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")}
		if isGroup {
			opts = sourceCheckMetrics.GroupOptions(append(opts, kgo.ConsumerGroup("test")))
		} else {
			opts = sourceCheckMetrics.ClientOptions(opts)
		}
		client, err := kgo.NewClient(opts...)
		require.NoError(t, err)
		require.NotNil(t, sourceCheckMetrics.requestShardedForMetrics)
		require.NotNil(t, sourceCheckMetrics.probeClientForMetrics)
		require.Zero(t, sourceCheckMetrics.probeClientForMetrics.OptValue(kgo.RequestRetries))
		require.NotZero(t, client.OptValue(kgo.RequestRetries))
		require.Equal(t, 3*sourcecheck.ProbeInterval, sourceCheckMetrics.probeClientForMetrics.OptValue(kgo.ConnIdleTimeout))
		client.Close()
		checksMetrics.Close()
	}
}
