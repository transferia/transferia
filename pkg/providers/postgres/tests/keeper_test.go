package tests

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	provider_postgres "github.com/transferia/transferia/pkg/providers/postgres"
	"github.com/transferia/transferia/pkg/providers/postgres/pgrecipe"
	"github.com/transferia/transferia/pkg/stats"
	mocksink "github.com/transferia/transferia/tests/helpers/mock_sink"
)

func TestKeeperReportsLostLock(t *testing.T) {
	ctx := context.Background()
	target := pgrecipe.RecipeTarget(pgrecipe.WithPrefix(""))
	storage, err := provider_postgres.NewStorage(target.ToStorageParams())
	require.NoError(t, err)
	defer storage.Close()
	keeper, err := provider_postgres.NewKeeper(storage.Conn, logger.Log, "keeper_renewal")
	require.NoError(t, err)
	defer execAll(t, storage.Conn, "DROP SCHEMA keeper_renewal CASCADE")
	defer keeper.Stop()

	_, err = storage.Conn.Exec(ctx, "INSERT INTO keeper_renewal.__consumer_keeper VALUES ('consumer', now() - interval '1 second', 'another worker')")
	require.NoError(t, err)
	lock, err := keeper.Lock("consumer")
	require.ErrorIs(t, err, provider_postgres.ErrConsumerLocked)
	require.Nil(t, lock)

	_, err = storage.Conn.Exec(ctx, "UPDATE keeper_renewal.__consumer_keeper SET locked_till = now() - interval '31 seconds' WHERE consumer = 'consumer'")
	require.NoError(t, err)
	lock, err = keeper.Lock("consumer")
	require.NoError(t, err)
	var acquired bool
	require.NoError(t, storage.Conn.QueryRow(ctx, "SELECT locked_by <> 'another worker' FROM keeper_renewal.__consumer_keeper WHERE consumer = 'consumer'").Scan(&acquired))
	require.True(t, acquired)
	_, err = storage.Conn.Exec(ctx, "UPDATE keeper_renewal.__consumer_keeper SET locked_by = 'another worker', locked_till = now() + interval '30 seconds' WHERE consumer = 'consumer'")
	require.NoError(t, err)

	select {
	case err := <-lock:
		require.ErrorIs(t, err, provider_postgres.ErrConsumerLocked)
	case <-time.After(5 * time.Second):
		t.Fatal("keeper did not report the lost lock")
	}
	keeper.Stop()
	lock, err = keeper.Lock("another consumer")
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, lock)
}

func TestKeeperConcurrentAcquisition(t *testing.T) {
	ctx := t.Context()
	storage, err := provider_postgres.NewStorage(pgrecipe.RecipeTarget(pgrecipe.WithPrefix("")).ToStorageParams())
	require.NoError(t, err)
	defer storage.Close()
	for _, tc := range []struct {
		name   string
		stop   bool
		commit bool
		want   error
	}{
		{name: "concurrent owner", commit: true, want: provider_postgres.ErrConsumerLocked},
		{name: "stop during acquisition", stop: true, want: context.Canceled},
		{name: "acquisition timeout", want: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keeper, err := provider_postgres.NewKeeper(storage.Conn, logger.Log, "keeper_concurrent")
			require.NoError(t, err)
			defer execAll(t, storage.Conn, "DROP SCHEMA keeper_concurrent CASCADE")
			defer keeper.Stop()
			tx, err := storage.Conn.Begin(ctx)
			require.NoError(t, err)
			defer tx.Rollback(ctx)
			_, err = tx.Exec(ctx, "INSERT INTO keeper_concurrent.__consumer_keeper VALUES ('consumer', now(), 'another worker')")
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() {
				_, err := keeper.Lock("consumer")
				done <- err
			}()
			require.Eventually(t, func() bool {
				var waiting bool
				err := storage.Conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
WHERE wait_event_type = 'Lock' AND query ILIKE '%insert into "keeper_concurrent"."__consumer_keeper"%')`).Scan(&waiting)
				return err == nil && waiting
			}, 5*time.Second, 50*time.Millisecond)
			if tc.stop {
				keeper.Stop()
			} else if tc.commit {
				require.NoError(t, tx.Commit(ctx))
			}
			select {
			case err := <-done:
				require.ErrorIs(t, err, tc.want)
			case <-time.After(15 * time.Second):
				t.Fatal("keeper acquisition did not finish")
			}
			if !tc.commit {
				require.NoError(t, tx.Rollback(ctx))
				var exists bool
				require.NoError(t, storage.Conn.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM keeper_concurrent.__consumer_keeper WHERE consumer = 'consumer')").Scan(&exists))
				require.False(t, exists)
				return
			}
			var owner string
			require.NoError(t, storage.Conn.QueryRow(ctx, "SELECT locked_by FROM keeper_concurrent.__consumer_keeper WHERE consumer = 'consumer'").Scan(&owner))
			require.Equal(t, "another worker", owner)
		})
	}
}

type keeperTestSink struct {
	*mocksink.MockAsyncSink
	closed bool
}

var _ abstract.AsyncSink = (*keeperTestSink)(nil)

func newKeeperTestSink() *keeperTestSink {
	return &keeperTestSink{MockAsyncSink: mocksink.NewMockAsyncSink(nil)}
}

func (s *keeperTestSink) Close() error {
	s.closed = true
	return s.MockAsyncSink.Close()
}

func TestKeeperAcquisitionFailureRestartsAttempt(t *testing.T) {
	ctx := t.Context()
	src := pgrecipe.RecipeSource(pgrecipe.WithPrefix(""))
	src.SlotID = "keeper_initial_failure"
	src.KeeperSchema = "keeper_initial_failure"
	config, err := provider_postgres.MakeConnConfigFromSrc(logger.Log, src)
	require.NoError(t, err)
	conn, err := provider_postgres.NewPgConnPool(config, logger.Log)
	require.NoError(t, err)
	defer conn.Close()
	execAll(t, conn, "SELECT pg_create_logical_replication_slot('keeper_initial_failure', 'wal2json')")
	defer execAll(t, conn, "SELECT pg_drop_replication_slot('keeper_initial_failure')")

	keeper, err := provider_postgres.NewKeeper(conn, logger.Log, src.KeeperSchema)
	require.NoError(t, err)
	defer execAll(t, conn, "DROP SCHEMA keeper_initial_failure CASCADE")
	defer keeper.Stop()
	execAll(t, conn,
		"CREATE SEQUENCE keeper_initial_failure.attempted",
		`CREATE FUNCTION keeper_initial_failure.fail_write() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM nextval('keeper_initial_failure.attempted');
    RAISE EXCEPTION 'keeper write failed' USING ERRCODE = '53300';
END;
$$`,
		"CREATE TRIGGER fail_write BEFORE INSERT OR UPDATE ON keeper_initial_failure.__consumer_keeper FOR EACH ROW EXECUTE PROCEDURE keeper_initial_failure.fail_write()")

	for _, tc := range []struct {
		name          string
		dbLogSnapshot bool
	}{
		{name: "replication"},
		{name: "DBLog snapshot", dbLogSnapshot: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			execAll(t, conn, "ALTER SEQUENCE keeper_initial_failure.attempted RESTART WITH 1")
			worker, err := provider_postgres.NewSourceWrapper(src, src.SlotID, &model.DataObjects{}, logger.Log,
				stats.NewSourceStats(solomon.NewRegistry(nil)), coordinator.NewFakeClient(), tc.dbLogSnapshot)
			require.NoError(t, err)
			defer worker.Stop()
			sink := newKeeperTestSink()
			done := make(chan error, 1)
			go func() { done <- worker.Run(sink) }()
			select {
			case err := <-done:
				if tc.dbLogSnapshot {
					require.ErrorContains(t, err, "keeper write failed")
					require.False(t, abstract.IsFatal(err))
				} else {
					require.NoError(t, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("keeper acquisition failure did not finish the replication attempt")
			}
			require.True(t, sink.closed)
			var attempts int64
			var attempted bool
			require.NoError(t, conn.QueryRow(ctx, "SELECT last_value, is_called FROM keeper_initial_failure.attempted").Scan(&attempts, &attempted))
			require.True(t, attempted)
			require.Equal(t, int64(1), attempts)
		})
	}
}
