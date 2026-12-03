package metrics

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topictypes"
)

type topicConsumerClientForTest struct {
	topic.Client
	calls int
}

var _ topic.Client = (*topicConsumerClientForTest)(nil)

func (c *topicConsumerClientForTest) DescribeTopicConsumer(_ context.Context, path string, consumer string, options ...topicoptions.DescribeConsumerOption) (topictypes.TopicConsumerDescription, error) {
	c.calls++
	var description topictypes.TopicConsumerDescription
	if path == "orders" && consumer == "consumer" && len(options) > 0 {
		description.Partitions = []topictypes.DescribeConsumerPartitionInfo{
			{PartitionID: 3, PartitionConsumerStats: topictypes.PartitionConsumerStats{ReadSessionID: "session-a"}},
			{PartitionID: 7, PartitionConsumerStats: topictypes.PartitionConsumerStats{ReadSessionID: "session-b"}},
		}
	}
	return description, nil
}

func TestPartitionReadersShareConsumerDescription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		registry := solomon.NewRegistry(nil)
		first := sourcecheck.New(registry.WithTags(map[string]string{"reader": "first"}))
		second := sourcecheck.New(registry.WithTags(map[string]string{"reader": "second"}))
		defer first.Close()
		defer second.Close()

		var shared sourcecheck.TopicConsumerProbes
		firstMetrics := NewTopicChecks(first, "consumer").ForPartition(3, &shared)
		secondMetrics := NewTopicChecks(second, "consumer").ForPartition(7, &shared)
		key := sourcecheck.TopicConsumer{Endpoint: "endpoint", Database: "db", Topic: "orders", Consumer: "consumer"}
		firstRow := first.RegisterPartition(topicPartition("", key.Topic, 3))
		secondPartition := topicPartition("", key.Topic, 7)
		secondRow := second.RegisterPartition(secondPartition)
		sessionA := func() string { return "session-a" }
		sessionB := func() string { return "session-b" }

		requireTimestamps := func(firstValue, secondValue float64) {
			t.Helper()
			sensors, err := registry.Gather()
			require.NoError(t, err)
			values := make(map[string]float64)
			for _, sensor := range sensors.List() {
				values[sensor.Labels()["reader"]] = sensor.Value().(float64)
			}
			require.Equal(t, map[string]float64{"first": firstValue, "second": secondValue}, values)
		}

		var client topicConsumerClientForTest
		respondedAt := float64(time.Now().Unix())
		firstMetrics.probeSharedPartition(t.Context(), key, &client, sessionA, firstRow)
		time.Sleep(2 * time.Second)
		secondMetrics.probeSharedPartition(t.Context(), key, &client, sessionA, secondRow)
		requireTimestamps(respondedAt, 0)
		secondMetrics.probeSharedPartition(t.Context(), key, &client, sessionB, secondRow)
		requireTimestamps(respondedAt, respondedAt)

		reassigned := second.ReplacePartition(secondPartition)
		secondMetrics.probeSharedPartition(t.Context(), key, &client, sessionB, reassigned)
		requireTimestamps(respondedAt, 0)
		require.Equal(t, 1, client.calls)
	})
}

func TestNewAssignmentRetriesAtSharedSnapshotExpiry(t *testing.T) {
	for _, cachedSession := range []string{"old-session", "session-b"} {
		t.Run(cachedSession, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				registry := solomon.NewRegistry(nil)
				checks := sourcecheck.New(registry)
				defer checks.Close()
				var shared sourcecheck.TopicConsumerProbes
				consumer := sourcecheck.TopicConsumer{Endpoint: "endpoint", Database: "db", Topic: "orders", Consumer: "consumer"}
				cached := shared.Sessions(t.Context(), consumer, func(context.Context) map[int64]string {
					return map[int64]string{7: cachedSession}
				})
				expiresAt := time.Now().Add(sourcecheck.ProbeInterval)
				time.Sleep(50 * time.Second)

				partition := topicPartition("", consumer.Topic, 7)
				row := checks.RegisterPartition(partition)
				reader := NewTopicChecks(checks, consumer.Consumer).ForPartition(7, &shared)
				var client topicConsumerClientForTest
				scan := func() time.Time {
					next := checks.ProbeIdlePartitions(t.Context(), func(ctx context.Context, due map[sourcecheck.Partition]*sourcecheck.Check) {
						reader.probeSharedPartition(ctx, consumer, &client, func() string { return "session-b" }, due[partition])
					})
					synctest.Wait()
					return next
				}
				timestamp := func() float64 {
					t.Helper()
					sensors, err := registry.Gather()
					require.NoError(t, err)
					require.Len(t, sensors.List(), 1)
					return sensors.List()[0].Value().(float64)
				}

				scan()
				time.Sleep(9 * time.Second)
				require.Equal(t, expiresAt, scan())
				require.Zero(t, timestamp())
				require.Zero(t, client.calls)

				time.Sleep(time.Until(expiresAt))
				scan()
				require.Equal(t, float64(expiresAt.Unix()), timestamp())
				require.Equal(t, 1, client.calls)

				// A late stale result cannot shorten the interval after the fresh response.
				cached.RecordPartitionResponse(row, 7, "session-b")
				require.False(t, row.ReserveProbe(time.Now()))
				require.Equal(t, expiresAt.Add(sourcecheck.ProbeInterval), scan())
				require.Equal(t, float64(expiresAt.Unix()), timestamp())
				require.Equal(t, 1, client.calls)
			})
		})
	}
}
