package sourcecheck

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
)

func TestIdleProbeUsesLastResponseAndFitsInsidePollBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		checks := New(solomon.NewRegistry(nil))
		defer checks.Close()
		row := checks.RegisterSource()
		row.RecordResponse()
		start := time.Now()
		time.Sleep(45 * time.Second) // Sending the synchronization event takes time.
		backoff := 20 * time.Second
		pollAt := time.Now().Add(backoff)
		probed := false
		require.True(t, row.WaitWithIdleProbe(context.Background(), backoff, func(ctx context.Context) error {
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.Equal(t, start.Add(ProbeInterval), time.Now())
			require.Equal(t, pollAt, deadline)
			time.Sleep(3 * time.Second)
			probed = ctx.Err() == nil
			return ctx.Err()
		}))
		require.True(t, probed)
		require.Equal(t, pollAt, time.Now())
	})
}

// scanAt waits for the reader's background probe so assertions see its completed result.
func scanAt(checks *Checks, now time.Time) (map[Partition]*Check, time.Time) {
	var due map[Partition]*Check
	next := checks.ProbeIdlePartitionsAt(context.Background(), now, func(_ context.Context, partitions map[Partition]*Check) {
		due = partitions
	})
	if checks.probeDone != nil {
		<-checks.probeDone
	}
	return due, next
}

func TestChecksAssignmentLifetime(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	sourceChecksMetrics := New(registry)
	a := Partition{Database: "", Topic: "payments", Partition: "0"}
	b := Partition{Database: "", Topic: "payments", Partition: "1"}
	snapshot := func() map[Partition]float64 {
		metrics, err := registry.Gather()
		require.NoError(t, err)
		rows := map[Partition]float64{}
		for _, m := range metrics.List() {
			tags := m.Labels()
			rows[Partition{Database: "", Topic: tags["topic"], Partition: tags["partition"]}] = m.Value().(float64)
		}
		return rows
	}
	aCheck := sourceChecksMetrics.RegisterPartition(a)
	sourceChecksMetrics.RegisterPartition(b)
	require.Equal(t, map[Partition]float64{a: 0, b: 0}, snapshot())
	aCheck.RecordResponse()
	first := aCheck.nextProbe.Add(-ProbeInterval)
	pending, next := scanAt(sourceChecksMetrics, first)
	require.Equal(t, aCheck.nextProbe, next)
	require.Len(t, pending, 1)
	require.NotNil(t, pending[b])
	idle, _ := scanAt(sourceChecksMetrics, first.Add(59*time.Second))
	require.Empty(t, idle)
	idle, _ = scanAt(sourceChecksMetrics, first.Add(61*time.Second))
	require.Len(t, idle, 2)

	sourceChecksMetrics.Release(b)
	require.NotContains(t, snapshot(), b)
	sourceChecksMetrics.RegisterPartition(b)
	pending[b].RecordResponse()
	pending[b].Close()
	require.Zero(t, snapshot()[b])
	// Reassignment makes b due immediately, even though a was just probed.
	idle, _ = scanAt(sourceChecksMetrics, first.Add(62*time.Second))
	require.Len(t, idle, 1)
	require.Same(t, sourceChecksMetrics.Partition(b), idle[b])
	sourceChecksMetrics.Partition(b).RecordResponse()
	require.Positive(t, snapshot()[b])
	require.Positive(t, snapshot()[a])
	sourceChecksMetrics.Close()
	require.Empty(t, snapshot())
}

func TestCheckPartitionContextReassignment(t *testing.T) {
	sourceChecksMetrics := New(solomon.NewRegistry(nil))
	key := Partition{Database: "", Topic: "payments", Partition: "1"}
	oldCtx, cancelOld := context.WithCancel(context.Background())
	defer cancelOld()
	newCtx, cancelNew := context.WithCancel(context.Background())
	defer cancelNew()
	sourceChecksMetrics.RegisterPartitionDone(oldCtx.Done(), key)
	old := sourceChecksMetrics.Partition(key)
	sourceChecksMetrics.RegisterPartitionDone(newCtx.Done(), key)
	cancelOld()
	old.Close()
	current := sourceChecksMetrics.Partition(key)
	require.NotNil(t, current)
	old.RecordResponse()
	require.True(t, current.nextProbe.IsZero())
	current.RecordResponse()
	require.False(t, current.nextProbe.IsZero())
	cancelNew()
	require.Eventually(t, func() bool { return sourceChecksMetrics.Partition(key) == nil }, time.Second, time.Millisecond)
}

func TestWorkerMeterReportsOldestAndFirstResponseSeparately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		registry := solomon.NewRegistry(nil)
		meter := NewMeter(registry)
		first, second := meter.NewChecks(), meter.NewChecks()
		snapshot := func() map[string]float64 {
			values, err := registry.Gather()
			require.NoError(t, err)
			got := make(map[string]float64)
			for _, m := range values.List() {
				require.Equal(t, checkedAtName, m.Name())
				got[m.Labels()["unconfirmed"]] = m.Value().(float64)
			}
			require.Len(t, values.List(), len(got))
			return got
		}

		key := Partition{Topic: "orders", Partition: "1"}
		old := first.RegisterPartition(key)
		fresh := second.RegisterPartition(key)
		require.Equal(t, map[string]float64{"0": 0}, snapshot())
		old.RecordResponse()
		start := float64(time.Now().Unix())
		require.Equal(t, map[string]float64{"0": start, "1": 0}, snapshot())
		time.Sleep(time.Minute)
		fresh.RecordResponse()
		for i := 0; i < 200; i++ {
			second.RegisterPartition(Partition{Topic: "payments", Partition: strconv.Itoa(i)}).RecordResponse()
		}
		require.Equal(t, map[string]float64{"0": start}, snapshot())
		replacement := first.ReplacePartition(key)
		old.RecordResponse()
		old.Close()
		require.Equal(t, map[string]float64{"0": start + 60, "1": 0}, snapshot())
		time.Sleep(time.Minute)
		replacement.RecordResponse()
		require.Equal(t, map[string]float64{"0": start + 60}, snapshot())
		second.Close()
		require.Equal(t, map[string]float64{"0": start + 120}, snapshot())
		first.Close()
		require.Empty(t, snapshot())
		late := meter.NewChecks().RegisterSource()
		meter.Close()
		late.RecordResponse()
		require.Empty(t, snapshot())
	})
}

func TestSharedProbeResponseKeepsSourceTimeAndAssignment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		registry := solomon.NewRegistry(nil)
		checks := New(registry)
		defer checks.Close()
		key := Partition{Database: "", Topic: "payments", Partition: "3"}
		row := checks.RegisterPartition(key)
		requireTimestamp := func(expected float64) {
			t.Helper()
			sensors, err := registry.Gather()
			require.NoError(t, err)
			require.Len(t, sensors.List(), 1)
			require.Equal(t, expected, sensors.List()[0].Value())
		}

		startedAt := time.Now()
		time.Sleep(time.Second)
		respondedAt := time.Now()
		time.Sleep(20 * time.Second)
		due, _ := scanAt(checks, time.Now())
		require.Same(t, row, due[key])
		row.RecordProbeResponse(startedAt, respondedAt)
		requireTimestamp(float64(respondedAt.Unix()))
		due, next := scanAt(checks, time.Now())
		require.Empty(t, due)
		require.Equal(t, respondedAt.Add(ProbeInterval), next)

		time.Sleep(time.Until(next))
		due, _ = scanAt(checks, time.Now())
		require.Same(t, row, due[key])
		row.RecordProbeResponse(startedAt, respondedAt)
		due, next = scanAt(checks, time.Now())
		require.Empty(t, due)
		require.Equal(t, time.Now().Add(ProbeInterval), next)

		row.RecordResponse()
		row.RecordProbeResponse(startedAt, respondedAt)
		requireTimestamp(float64(time.Now().Unix()))

		current := checks.ReplacePartition(key)
		current.RecordProbeResponse(startedAt, time.Now())
		row.RecordProbeResponse(time.Now(), time.Now())
		requireTimestamp(0)
		current.RecordProbeResponse(time.Now(), time.Now())
		requireTimestamp(float64(time.Now().Unix()))

		current.Close()
		current.RecordProbeResponse(time.Now(), time.Now())
		checks.Partition(key).RecordProbeResponse(startedAt, respondedAt)
		sensors, err := registry.Gather()
		require.NoError(t, err)
		require.Empty(t, sensors.List())
	})
}

func TestCloseStopsIdleProbeAndRejectsLateAssignments(t *testing.T) {
	sourceChecksMetrics := New(solomon.NewRegistry(nil))
	key := Partition{Database: "", Topic: "orders", Partition: "0"}
	sourceChecksMetrics.RegisterPartition(key)
	started := make(chan struct{})
	returned := make(chan struct{})
	sourceChecksMetrics.ProbeIdlePartitions(context.Background(), func(ctx context.Context, due map[Partition]*Check) {
		close(started)
		<-ctx.Done()
		due[key].RecordResponse()
		close(returned)
	})
	<-started
	sourceChecksMetrics.Close()
	select {
	case <-returned:
	default:
		t.Fatal("reader closed while its probe was still running")
	}
	require.Nil(t, sourceChecksMetrics.RegisterPartition(key))
	require.Nil(t, sourceChecksMetrics.ReplacePartition(key))
	sourceChecksMetrics.Close()
}

func TestProbeScanUsesNextPartitionDeadline(t *testing.T) {
	checks := New(solomon.NewRegistry(nil))
	defer checks.Close()
	row := checks.RegisterSource()
	tick := time.Now()
	// The broker's response arrived slightly after the previous scan.
	row.nextProbe = tick.Add(200 * time.Millisecond)

	due, next := scanAt(checks, tick)
	require.Empty(t, due)
	require.Equal(t, row.nextProbe, next)

	due, _ = scanAt(checks, next)
	require.Same(t, row, due[unpartitionedSource])
}

func TestDeferredProbeUsesLatestReaderSession(t *testing.T) {
	for _, cancelLatest := range []bool{false, true} {
		name := "new reader remains active"
		if cancelLatest {
			name = "new reader stops before the retry"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				checks := New(solomon.NewRegistry(nil))
				defer checks.Close()
				key := Partition{Database: "", Topic: "orders", Partition: "0"}
				checks.RegisterPartition(key)
				oldCtx, cancelOld := context.WithCancel(t.Context())
				defer cancelOld()
				finishRPC := make(chan struct{})
				runs := make(chan string, 3)
				checks.ProbeIdlePartitions(oldCtx, func(context.Context, map[Partition]*Check) {
					runs <- "old session"
					<-finishRPC
				})
				synctest.Wait()
				require.Equal(t, "old session", <-runs)
				cancelOld()

				checks.ReplacePartition(key)
				checks.ProbeIdlePartitions(t.Context(), func(context.Context, map[Partition]*Check) {
					runs <- "superseded session"
				})

				row := checks.ReplacePartition(key)
				latestDeadline := time.Now().Add(2 * time.Second)
				latestCtx, cancelLatestSession := context.WithDeadline(t.Context(), latestDeadline)
				defer cancelLatestSession()
				checks.ProbeIdlePartitions(latestCtx, func(ctx context.Context, due map[Partition]*Check) {
					deadline, ok := ctx.Deadline()
					if ok && deadline.Equal(latestDeadline) && ctx.Err() == nil && due[key] == row {
						runs <- "latest session"
					}
				})
				if cancelLatest {
					cancelLatestSession()
				}
				close(finishRPC)
				synctest.Wait()

				if cancelLatest {
					require.Empty(t, runs)
					require.True(t, row.ReserveProbe(time.Now()), "a canceled callback must not reserve the current assignment")
				} else {
					require.Len(t, runs, 1)
					require.Equal(t, "latest session", <-runs)
				}
			})
		})
	}
}
