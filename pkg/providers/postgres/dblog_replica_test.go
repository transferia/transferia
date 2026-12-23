package postgres

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgconn"
	"github.com/jackc/pgx/v4"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/dblog/tablequery"
)

type replicaProbe struct {
	pgx.Tx
	visibleOn   int
	unlogged    bool
	probes      []time.Time
	rolledBack  bool
	rollbackErr error
	err         error
	sql         string
	args        []any
}

func (p *replicaProbe) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	p.sql, p.args = sql, args
	return p
}

func (p *replicaProbe) Scan(dest ...any) error {
	p.probes = append(p.probes, time.Now())
	*dest[0].(*bool) = len(p.probes) == p.visibleOn
	*dest[1].(*bool) = !p.unlogged
	return p.err
}

func (p *replicaProbe) Rollback(ctx context.Context) error {
	p.rolledBack = true
	p.rollbackErr = ctx.Err()
	return p.rollbackErr
}

func TestDBLogReplicaWaitsForCurrentPartMark(t *testing.T) {
	reader := dbLogChunkReader{keeperSchema: `keep"er`, signalScope: "transfer/part"}
	table := abstract.TableID{Namespace: "public", Name: "orders"}
	low := uuid.New()
	ddlPending := &replicaProbe{err: &pgconn.PgError{Code: "42P01"}}
	ready := &replicaProbe{visibleOn: 2}
	probes := []*replicaProbe{ddlPending, ready}
	tx, err := reader.waitForLowWatermark(t.Context(), table, low, func(_ context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
		require.Equal(t, pgx.ReadOnly, opts.AccessMode)
		require.Equal(t, pgx.ReadCommitted, opts.IsoLevel)
		require.NotEmpty(t, probes)
		p := probes[0]
		probes = probes[1:]
		return p, nil
	})
	require.NoError(t, err)
	require.Same(t, ready, tx)
	require.True(t, ddlPending.rolledBack)
	require.Len(t, ready.probes, 2)
	require.False(t, ready.rolledBack)
	require.NotContains(t, ready.sql, "pg_is_in_recovery")
	require.Contains(t, ready.sql, `"keep""er"."__data_transfer_signal_table"`)
	require.Equal(t, []any{"public", "orders", "transfer/part", "L", low.String(), `"public"."orders"`}, ready.args)
}

func TestDBLogUnloggedTableUsesPrimaryDespiteVisibleWatermark(t *testing.T) {
	reader := dbLogChunkReader{keeperSchema: "public", signalScope: "transfer/part"}
	table := abstract.TableID{Namespace: `Sales`, Name: `daily"orders`}
	probe := &replicaProbe{visibleOn: 1, unlogged: true}
	tx, err := reader.waitForLowWatermark(t.Context(), table, uuid.New(), func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
		require.Empty(t, probe.probes, "unexpected retry for an unlogged table")
		return probe, nil
	})
	require.NoError(t, err)
	require.Nil(t, tx)
	require.True(t, probe.rolledBack)
	require.Len(t, probe.probes, 1)
	require.Contains(t, probe.sql, "relpersistence = 'p'")
	require.Equal(t, `"Sales"."daily""orders"`, probe.args[5])
}

func TestDBLogReplicaPolling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := dbLogChunkReader{keeperSchema: "public", signalScope: "transfer"}
		probe := &replicaProbe{visibleOn: 9}
		start := time.Now()
		tx, err := reader.waitForLowWatermark(t.Context(), abstract.TableID{Name: "orders"}, uuid.New(), func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
			require.Empty(t, probe.probes, "must reuse the same transaction")
			return probe, nil
		})
		require.NoError(t, err)
		require.Same(t, probe, tx)
		require.False(t, probe.rolledBack)
		var offsets []int64
		for _, at := range probe.probes {
			offsets = append(offsets, at.Sub(start).Milliseconds())
		}
		require.Equal(t, []int64{0, 1, 3, 7, 15, 31, 63, 113, 163}, offsets)
	})
}

func TestDBLogReplicaPollingDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := dbLogChunkReader{keeperSchema: "public", signalScope: "transfer"}
		ddl := &replicaProbe{err: &pgconn.PgError{Code: "3F000"}}
		stale := &replicaProbe{}
		start := time.Now()
		tx, err := reader.waitForLowWatermark(t.Context(), abstract.TableID{Name: "orders"}, uuid.New(), func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
			if !ddl.rolledBack {
				return ddl, nil
			}
			require.Empty(t, stale.probes, "unexpected new transaction")
			return stale, nil
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Nil(t, tx)
		require.True(t, stale.rolledBack)
		require.NoError(t, stale.rollbackErr)
		require.Equal(t, 5*time.Second, time.Since(start))
	})
}

func TestDBLogReplicaRejectsUnsafeRead(t *testing.T) {
	reader := dbLogChunkReader{signalScope: "transfer", keeperSchema: "public"}
	table := abstract.TableID{Namespace: "public", Name: "orders"}
	low := uuid.New()
	for _, tc := range []struct {
		name   string
		probe  *replicaProbe
		cancel bool
		want   string
	}{
		{"permission denied", &replicaProbe{err: errors.New("denied")}, false, "denied"},
		{"cancelled", &replicaProbe{}, true, "context canceled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			tx, err := reader.waitForLowWatermark(ctx, table, low, func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
				require.Empty(t, tc.probe.probes, "unexpected retry")
				if tc.cancel {
					cancel()
				}
				return tc.probe, nil
			})
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, tx)
			require.True(t, tc.probe.rolledBack)
			require.NoError(t, tc.probe.rollbackErr)
			require.Len(t, tc.probe.probes, 1)
		})
	}
}

func TestDBLogSingleHostUsesPrimary(t *testing.T) {
	src := &PgSource{DBLogEnabled: true, Hosts: []string{"primary"}}
	primary := &Storage{}
	chunkReader, err := newDBLogChunkReader(t.Context(), primary, src, "transfer")
	require.NoError(t, err)
	require.Same(t, primary, chunkReader.Storage)
	require.Nil(t, chunkReader.replica)
}

func TestDBLogCancelledReadDoesNotFallBack(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	reader := &dbLogChunkReader{}
	err := reader.LoadChunkAfterWatermark(ctx, tablequery.TableQuery{}, uuid.New(), nil)
	require.ErrorIs(t, err, context.Canceled)
}
