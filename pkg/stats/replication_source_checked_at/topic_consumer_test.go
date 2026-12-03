package sourcecheck

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProbeTopicsGroupsPartitionsWithinDatabase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		due := map[Partition]*Check{
			{Database: "east", Topic: "orders", Partition: "0"}: nil,
			{Database: "east", Topic: "orders", Partition: "1"}: nil,
			{Database: "west", Topic: "orders", Partition: "0"}: nil,
		}
		calls := make(chan string, len(due))
		start := time.Now()
		ProbeTopics(t.Context(), due, func(database, topic string) {
			time.Sleep(time.Second)
			calls <- database + "/" + topic
		})
		require.Equal(t, time.Second, time.Since(start))
		require.Len(t, calls, 2)
		require.ElementsMatch(t, []string{"east/orders", "west/orders"}, []string{<-calls, <-calls})
	})
}

func TestTopicConsumerProbesShareResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var probes TopicConsumerProbes
		key := TopicConsumer{Endpoint: "endpoint", Database: "db", Topic: "orders", Consumer: "reader"}
		calls := 0
		describe := func(context.Context) map[int64]string {
			calls++
			time.Sleep(time.Second)
			sessions := make(map[int64]string, 100)
			for partition := range int64(100) {
				sessions[partition] = "reader-" + strconv.FormatInt(partition, 10)
			}
			return sessions
		}
		start := time.Now()
		for partition := range int64(100) {
			sessions := probes.Sessions(t.Context(), key, describe)
			require.Equal(t, "reader-"+strconv.FormatInt(partition, 10), sessions.SessionID(partition))
			require.Equal(t, start, sessions.StartedAt)
			require.Equal(t, start.Add(time.Second), sessions.RespondedAt)
			time.Sleep(time.Millisecond)
		}
		require.Equal(t, 1, calls)
		time.Sleep(time.Until(start.Add(ProbeInterval)))
		next := probes.Sessions(t.Context(), key, describe)
		require.Equal(t, start.Add(ProbeInterval), next.StartedAt)
		require.Equal(t, 2, calls)
	})
}

func TestTopicConsumerProbesThrottleFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var probes TopicConsumerProbes
		var key TopicConsumer
		calls := 0
		describe := func(context.Context) map[int64]string {
			calls++
			if calls == 1 {
				return nil
			}
			return map[int64]string{1: "recovered"}
		}
		for range 2 {
			result := probes.Sessions(t.Context(), key, describe)
			require.Zero(t, result.RespondedAt)
		}
		require.Equal(t, 1, calls)
		time.Sleep(ProbeInterval)
		require.Equal(t, "recovered", probes.Sessions(t.Context(), key, describe).SessionID(1))
	})
}

func TestTopicConsumerProbesThrottleTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var probes TopicConsumerProbes
		var key TopicConsumer
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		first := probes.Sessions(ctx, key, func(ctx context.Context) map[int64]string {
			<-ctx.Done()
			return nil
		})
		require.Zero(t, first.RespondedAt)
		cached := probes.Sessions(t.Context(), key, func(context.Context) map[int64]string {
			t.Fatal("unexpected probe after a broker timeout")
			return nil
		})
		require.Equal(t, first, cached)
	})
}

func TestTopicConsumerProbesRetryWhenFirstReaderStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var probes TopicConsumerProbes
		var key TopicConsumer
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go probes.Sessions(ctx, key, func(ctx context.Context) map[int64]string {
			<-ctx.Done()
			return nil
		})
		synctest.Wait()
		calls := 0
		results := make(chan TopicConsumerSessions, 2)
		for range 2 {
			go func() {
				results <- probes.Sessions(t.Context(), key, func(context.Context) map[int64]string {
					calls++
					return map[int64]string{0: "live"}
				})
			}()
		}
		synctest.Wait()
		cancel()
		for range 2 {
			require.Equal(t, "live", (<-results).SessionID(0))
		}
		require.Equal(t, 1, calls)
	})
}

func TestTopicConsumerProbesWaitForOngoingCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var probes TopicConsumerProbes
		var key TopicConsumer
		release := make(chan struct{})
		calls := 0
		describe := func(context.Context) map[int64]string {
			calls++
			<-release
			return map[int64]string{0: "shared"}
		}
		results := make(chan TopicConsumerSessions, 2)
		go func() { results <- probes.Sessions(t.Context(), key, describe) }()
		synctest.Wait()
		time.Sleep(ProbeInterval)
		go func() { results <- probes.Sessions(t.Context(), key, describe) }()
		synctest.Wait()

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		require.Zero(t, probes.Sessions(ctx, key, describe))
		other := key
		other.Database = "another-db"
		require.Equal(t, "other", probes.Sessions(t.Context(), other, func(context.Context) map[int64]string {
			return map[int64]string{0: "other"}
		}).SessionID(0))
		close(release)
		require.Equal(t, "shared", (<-results).SessionID(0))
		require.Equal(t, "shared", (<-results).SessionID(0))
		require.Equal(t, 1, calls)
	})
}
