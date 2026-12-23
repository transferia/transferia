package replication_pending

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
)

func TestPendingDeliveryAndCheckpointAreIndependent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		registry := solomon.NewRegistry(nil)
		meter := NewPendingMeter(registry)
		read := func() map[string]float64 {
			meter.publish()
			got, err := registry.Gather()
			require.NoError(t, err)
			values := make(map[string]float64)
			for _, metric := range got.List() {
				values[metric.Name()] = metric.Value().(float64)
			}
			return values
		}
		const pending = "replication.oldest_pending_age_sec"
		const delivery = "replication.oldest_undelivered_age_sec"
		legacy := meter.NewReader()
		require.NotContains(t, read(), delivery)
		source := meter.NewReaderWithDeliveryTracking()
		require.EqualValues(t, -1, read()[delivery], "partial coverage is not healthy delivery")
		legacy.Close()
		first, second := ExactKey(1), ExactKey(2)
		source.StartWaitingForPositionConfirmation(first)
		time.Sleep(2 * time.Minute)
		source.StartWaitingForPositionConfirmation(second)
		time.Sleep(10 * time.Second)
		require.Equal(t, map[string]float64{pending: 130, delivery: 130}, read())
		source.RecordDelivery(first)
		require.Equal(t, map[string]float64{pending: 130, delivery: 10}, read())
		source.RecordDelivery(second)
		require.Equal(t, map[string]float64{pending: 130, delivery: 0}, read())
		source.Confirm(first)
		require.Equal(t, map[string]float64{pending: 10, delivery: 0}, read())
		source.Confirm(second)
		require.Equal(t, map[string]float64{pending: 0, delivery: 0}, read())
		source.Close()
		require.Equal(t, map[string]float64{pending: -1, delivery: -1}, read())
	})
}

func TestOrderedDecimalCheckpoint(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	source := NewPendingMeter(registry).NewReader()
	defer source.Close()

	const earlier = "99999999999999999999"
	const later = "100000000000000000000"
	source.StartWaitingForPositionConfirmation(OrderedPosition("shard", earlier))
	source.StartWaitingForPositionConfirmation(OrderedPosition("shard", later))
	source.Confirm(OrderedPosition("shard", earlier))
	if len(source.streams["shard"]) == 0 {
		t.Fatal("earlier checkpoint cleared the later sequence number")
	}
	source.Confirm(OrderedPosition("shard", later))
	if len(source.streams["shard"]) != 0 {
		t.Fatal("later checkpoint did not clear the acknowledged sequence numbers")
	}
}

func TestExactConfirmationKeepsEarlierEventPending(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	meter := NewPendingMeter(registry)
	source := meter.NewReader()
	defer source.Close()

	source.StartWaitingForPositionConfirmation(ExactPosition("partition-A", 41))
	source.StartWaitingForPositionConfirmation(ExactPosition("partition-A", 42))
	source.Confirm(ExactPosition("partition-A", 42))
	meter.publish()

	snapshot, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, metric := range snapshot.List() {
		if metric.Name() == "replication.oldest_pending_age_sec" {
			if metric.Value().(float64) <= 0 {
				t.Fatal("confirming position 42 also cleared position 41")
			}
			return
		}
	}
	t.Fatal("missing pending age")
}

func TestOldestPendingAcrossReadersAndCheckpoints(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	meter := NewPendingMeter(registry)
	stop := meter.Start()
	first := meter.NewReader()
	second := meter.NewReader()
	// Two independent positions with the same offset must never clear one another.
	first.StartWaitingForPositionConfirmation(OrderedPosition("partition-A", uint64(42)))
	meter.mu.Lock()
	first.streams["partition-A"][0].since = time.Now().Add(-20 * time.Minute)
	meter.mu.Unlock()
	first.StartWaitingForPositionConfirmation(OrderedPosition("partition-A", uint64(43)))
	second.StartWaitingForPositionConfirmation(OrderedPosition("partition-B", uint64(42)))
	second.Confirm(OrderedPosition("partition-B", uint64(42)))
	meter.publish()
	value := func() float64 {
		t.Helper()
		snapshot, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, metric := range snapshot.List() {
			if metric.Name() == "replication.oldest_pending_age_sec" {
				return metric.Value().(float64)
			}
		}
		t.Fatal("missing pending age")
		return 0
	}
	if age := value(); age < 1200 {
		t.Fatalf("oldest pending age is %f", age)
	}
	first.Confirm(OrderedPosition("partition-A", uint64(42)))
	meter.publish()
	if age := value(); age >= 5 || age < 0 {
		t.Fatalf("age after partial checkpoint is %f", age)
	}
	first.Confirm(OrderedPosition("partition-A", uint64(43)))
	meter.publish()
	if value() != 0 {
		t.Fatal("all observed work was acknowledged")
	}
	first.Close()
	second.Close()
	if value() != -1 {
		t.Fatal("closing the last reader should withdraw the age without waiting for a publish tick")
	}
	stop()
	if value() != -1 {
		t.Fatal("closed attempt still reports an observed age")
	}
	meter = NewPendingMeter(registry)
	next := meter.NewReader()
	defer next.Close()
	first.StartWaitingForPositionConfirmation(OrderedPosition("late observation", uint64(200)))
	meter.publish()
	if value() != 0 {
		t.Fatal("a previous attempt contaminated its successor")
	}
}
