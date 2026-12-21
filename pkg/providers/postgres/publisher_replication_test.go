package postgres

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/providers/postgres/sequencer"
	"github.com/transferia/transferia/pkg/stats"
)

func TestPendingStopsAtDeliveryWithoutAdvancingStandbyLSN(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		registry := solomon.NewRegistry(nil)
		attempt := stats.NewReplicationAttemptMetrics(registry)
		stop := attempt.Start()
		defer stop()
		p := &replication{
			metrics:   attempt.BuildSourceStats(registry).BuildRegisteredSourceStats(),
			mutex:     new(sync.Mutex),
			stopCh:    make(chan struct{}),
			sequencer: sequencer.NewSequencer(),
		}
		defer p.metrics.Close()
		synctest.Wait()
		age := func() float64 {
			time.Sleep(time.Second)
			synctest.Wait()
			return registry.Gauge("replication.oldest_pending_age_sec").(*solomon.Gauge).Value().(float64)
		}
		items := []abstract.ChangeItem{{ID: 1, LSN: 42}, {ID: 1, LSN: 42}, {ID: 2, LSN: 43}}
		require.NoError(t, p.startProcessing(items))
		require.NoError(t, p.ack(items[1:], time.Now()))
		require.Positive(t, age())
		require.Zero(t, p.maxLsn)
		require.NoError(t, p.ack(items[:1], time.Now()))
		require.Zero(t, age())
		require.Equal(t, uint64(42), p.maxLsn)

		// COPY can continue the same transaction with the same LSN.
		require.NoError(t, p.startProcessing(items[2:]))
		require.Positive(t, age())
		queue := queueToS3Replication{replication: p}
		require.NoError(t, queue.ack(abstract.QueueResult{Offsets: []uint64{43}}))
		require.Zero(t, age())
		require.Equal(t, uint64(42), p.maxLsn)

		// A transaction can have batches read at different times.
		firstBatch := []abstract.ChangeItem{{ID: 2, LSN: 44}, {ID: 2, LSN: 44}}
		secondBatch := []abstract.ChangeItem{{ID: 2, LSN: 45}}
		require.NoError(t, p.startProcessing(firstBatch))
		time.Sleep(3 * time.Second)
		require.NoError(t, p.startProcessing(secondBatch))
		require.NoError(t, p.ack(firstBatch[:1], time.Now()))
		require.EqualValues(t, 4, age())
		require.NoError(t, p.ack(firstBatch[1:], time.Now()))
		require.EqualValues(t, 2, age())
		require.NoError(t, p.ack(secondBatch, time.Now()))
		require.Zero(t, age())
		require.Equal(t, uint64(42), p.maxLsn)
	})
}

func TestPendingHandlesDecreasingLSNs(t *testing.T) {
	for _, tc := range []struct {
		name        string
		batches     [][]abstract.ChangeItem
		deliveries  [][]abstract.ChangeItem
		expectedLSN []uint64
	}{
		{
			name: "transactions with decreasing LSNs",
			batches: [][]abstract.ChangeItem{
				{{ID: 1, LSN: 200}},
				{{ID: 2, LSN: 150}},
			},
			deliveries: [][]abstract.ChangeItem{
				{{ID: 1, LSN: 200}},
				{{ID: 2, LSN: 150}},
			},
			expectedLSN: []uint64{200, 200},
		},
		{
			name: "batch contains transactions with decreasing LSNs",
			batches: [][]abstract.ChangeItem{
				{{ID: 1, LSN: 90}},
				{{ID: 2, LSN: 200}, {ID: 3, LSN: 150}},
			},
			deliveries: [][]abstract.ChangeItem{
				{{ID: 1, LSN: 90}},
				{{ID: 3, LSN: 150}},
				{{ID: 2, LSN: 200}},
			},
			expectedLSN: []uint64{90, 90, 200},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				registry := solomon.NewRegistry(nil)
				attempt := stats.NewReplicationAttemptMetrics(registry)
				stop := attempt.Start()
				defer stop()
				p := &replication{
					metrics:   attempt.BuildSourceStats(registry).BuildRegisteredSourceStats(),
					mutex:     new(sync.Mutex),
					stopCh:    make(chan struct{}),
					sequencer: sequencer.NewSequencer(),
				}
				defer p.metrics.Close()
				for _, batch := range tc.batches {
					require.NoError(t, p.startProcessing(batch))
					time.Sleep(2 * time.Second)
				}
				for i, delivered := range tc.deliveries {
					require.NoError(t, p.ack(delivered, time.Now()))
					time.Sleep(time.Second)
					synctest.Wait()
					age := registry.Gauge("replication.oldest_pending_age_sec").(*solomon.Gauge).Value().(float64)
					if i < len(tc.deliveries)-1 {
						require.Positive(t, age)
					} else {
						require.Zero(t, age)
					}
					require.Equal(t, tc.expectedLSN[i], p.maxLsn)
				}
			})
		})
	}
}
