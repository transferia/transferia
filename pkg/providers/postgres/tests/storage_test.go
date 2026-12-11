package tests

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	error_codes "github.com/transferia/transferia/pkg/errors/codes"
	"github.com/transferia/transferia/pkg/providers"
	"github.com/transferia/transferia/pkg/providers/iceberg/iceberg_type"
	"github.com/transferia/transferia/pkg/providers/postgres"
	"github.com/transferia/transferia/pkg/providers/postgres/pgrecipe"
	"github.com/transferia/transferia/pkg/util"
)

func TestSlotSnapshotBoundary(t *testing.T) {
	for _, polling := range []bool{false, true} {
		t.Run(fmt.Sprintf("polling_%t", polling), func(t *testing.T) {
			f := newSlotSnapshotFixture(t, polling)
			expectedSnapshot := map[string]string{"1": "before_update", "2": "before_delete", "3": "between_activate_and_snapshot"}
			// Simulate a permanent slot left by an earlier activation.
			_, err := f.pool.Exec(f.ctx, "SELECT pg_create_logical_replication_slot($1, 'wal2json')", f.src.SlotID)
			require.NoError(t, err)
			require.NoError(t, f.activate(t, func() error {
				require.NoError(t, f.storage.BeginPGSnapshot(f.ctx))
				confirmed := f.confirmedLSN(t)
				var active bool
				require.NoError(t, f.pool.QueryRow(f.ctx, "SELECT active FROM pg_replication_slots WHERE slot_name = $1", f.src.SlotID).Scan(&active))
				require.False(t, active, "the protocol exporter must close after the SQL transaction takes ownership")
				require.Equal(t, expectedSnapshot, f.readSnapshot(t, f.storage))

				_, err := f.pool.Exec(f.ctx, "INSERT INTO "+f.tableSQL+" VALUES (4, 'during_upload'); "+
					"UPDATE "+f.tableSQL+" SET value = 'after_update' WHERE id = 1; "+
					"DELETE FROM "+f.tableSQL+" WHERE id = 2")
				require.NoError(t, err)
				aborted, err := f.pool.Begin(f.ctx)
				require.NoError(t, err)
				defer aborted.Rollback(context.Background())
				_, err = aborted.Exec(f.ctx, "INSERT INTO "+f.tableSQL+" VALUES (8, 'rolled_back')")
				require.NoError(t, err)
				require.NoError(t, aborted.Rollback(f.ctx))

				pushErr := errors.New("retry snapshot delivery")
				err = f.storage.LoadTable(f.ctx, f.table, func(items []abstract.ChangeItem) error {
					for _, item := range items {
						if item.IsRowEvent() {
							return pushErr
						}
					}
					return nil
				})
				require.ErrorIs(t, err, pushErr)
				require.Equal(t, expectedSnapshot, f.readSnapshot(t, f.storage), "retry must retain the original cut")
				late := f.lateWorker(t)
				require.Equal(t, expectedSnapshot, f.readSnapshot(t, late), "late reader must import the same cut")
				require.Equal(t, confirmed, f.confirmedLSN(t), "snapshot must not advance the slot")
				return f.storage.EndPGSnapshot(f.ctx)
			}))

			sink := &slotSnapshotSink{table: f.table.ID()}
			stop := f.startCDC(t, sink)
			sink.waitRows(t, 3)
			_, err = f.pool.Exec(f.ctx, "INSERT INTO "+f.tableSQL+" VALUES (5, 'after_startup')")
			require.NoError(t, err)
			sink.waitRows(t, 4)
			f.waitAck(t, sink.lastLSN())
			stop()
			expectedCDC := []string{"insert:4:during_upload", "update:1:after_update", "delete:2:", "insert:5:after_startup"}
			require.ElementsMatch(t, expectedCDC, sink.rows(), "snapshot rows and aborted changes must not appear in CDC")

			_, err = f.pool.Exec(f.ctx, "INSERT INTO "+f.tableSQL+" VALUES (6, 'while_stopped')")
			require.NoError(t, err)
			stop = f.startCDC(t, sink)
			sink.waitRows(t, 5)
			_, err = f.pool.Exec(f.ctx, "INSERT INTO "+f.tableSQL+" VALUES (7, 'after_restart')")
			require.NoError(t, err)
			sink.waitRows(t, 6)
			f.waitAck(t, sink.lastLSN())
			stop()
			expectedCDC = append(expectedCDC, "insert:6:while_stopped", "insert:7:after_restart")
			require.ElementsMatch(t, expectedCDC, sink.rows(), "source restart must preserve acknowledged progress")
		})
	}
}

func TestSlotSnapshotAdditionalUploadKeepsSlot(t *testing.T) {
	f := newSlotSnapshotFixture(t, false)
	_, err := f.pool.Exec(f.ctx, "SELECT pg_create_logical_replication_slot($1, 'wal2json')", f.src.SlotID)
	require.NoError(t, err)
	confirmed := f.confirmedLSN(t)
	task := &model.TransferOperation{OperationID: f.task.OperationID + "_reupload", TransferID: f.transfer.ID,
		TaskType: abstract.TaskType{Task: abstract.ReUpload{}}}
	provider := postgres.New(logger.Log, f.registry, f.cp, f.transfer, task).(*postgres.Provider)
	storage, err := provider.Storage()
	require.NoError(t, err)
	defer storage.Close()
	pgStorage := storage.(*postgres.Storage)
	require.NoError(t, pgStorage.BeginPGSnapshot(f.ctx))
	require.NotEmpty(t, pgStorage.SnapshotLSN())
	require.Equal(t, confirmed, f.confirmedLSN(t), "additional upload must not recreate or advance the CDC slot")
	require.NoError(t, pgStorage.EndPGSnapshot(f.ctx))
}

func TestSlotSnapshotExporterDisconnect(t *testing.T) {
	f := newSlotSnapshotFixture(t, false)
	err := f.activate(t, func() error {
		require.NoError(t, f.storage.BeginPGSnapshot(f.ctx))
		late := f.lateWorker(t)
		var pids []int32
		require.NoError(t, f.pool.QueryRow(f.ctx, `SELECT array_agg(pid) FROM pg_stat_activity
			WHERE datname = current_database() AND usename = current_user
			AND state = 'idle in transaction' AND xact_start = $1
			AND backend_xmin IS NOT NULL`, f.storage.ShardedStateTS).Scan(&pids))
		require.Len(t, pids, 1, "identify this upload's SQL snapshot exporter")
		var terminated bool
		require.NoError(t, f.pool.QueryRow(f.ctx, "SELECT pg_terminate_backend($1)", pids[0]).Scan(&terminated))
		require.True(t, terminated)
		require.Eventually(t, func() bool {
			var exists bool
			err := f.pool.QueryRow(f.ctx, "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)", pids[0]).Scan(&exists)
			return err == nil && !exists
		}, 5*time.Second, 20*time.Millisecond)
		require.Equal(t, 1, f.slotCount(t), "disconnecting the exporter must not drop the permanent slot")
		err := late.LoadTable(f.ctx, f.table, func([]abstract.ChangeItem) error {
			t.Error("failed snapshot import must not emit rows from a fresh cut")
			return nil
		})
		require.Error(t, err)
		require.True(t, error_codes.PostgresInvalidSnapshot.Contains(err), "%v", err)
		return err
	})
	require.Error(t, err)
	require.True(t, error_codes.PostgresInvalidSnapshot.Contains(err), "%v", err)
	require.Zero(t, f.slotCount(t), "activation rollback must remove the failed upload's slot")
}

type slotSnapshotDestination struct {
	model.MockDestination
}

var _ model.Destination = (*slotSnapshotDestination)(nil)

func (*slotSnapshotDestination) GetProviderType() abstract.ProviderType {
	return iceberg_type.ProviderType
}

type slotSnapshotFixture struct {
	ctx      context.Context
	pool     *pgxpool.Pool
	src      *postgres.PgSource
	transfer *model.Transfer
	task     *model.TransferOperation
	provider *postgres.Provider
	storage  *postgres.Storage
	registry *solomon.Registry
	cp       *coordinator.CoordinatorInMemory
	table    abstract.TableDescription
	tableSQL string
}

func newSlotSnapshotFixture(t *testing.T, polling bool, opts ...pgrecipe.RecipeOption) *slotSnapshotFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	name := "ss_" + strings.ToLower(strings.ReplaceAll(t.Name(), "/", "_"))
	src := pgrecipe.RecipeSource(append([]pgrecipe.RecipeOption{pgrecipe.WithPrefix("")}, opts...)...)
	src.SlotID, src.DBTables, src.UsePolling = name, []string{"public." + name}, polling
	src.PreSteps, src.PostSteps = nil, nil
	src.DBLogEnabled = false
	pool, err := postgres.MakeConnPoolFromSrc(src, logger.Log)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	table := abstract.TableDescription{Schema: "public", Name: name}
	tableSQL := pgx.Identifier{table.Schema, table.Name}.Sanitize()
	_, err = pool.Exec(ctx, "CREATE TABLE "+tableSQL+" (id integer PRIMARY KEY, value text NOT NULL); "+
		"INSERT INTO "+tableSQL+" VALUES (1, 'before_update'), (2, 'before_delete')")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), "DROP TABLE "+tableSQL)
		require.NoError(t, err)
	})
	// Select the PostgreSQL-to-Iceberg source mode without constructing the
	// destination sink: these tests exercise PostgreSQL through upload callbacks.
	transfer := &model.Transfer{ID: name, Type: abstract.TransferTypeSnapshotAndIncrement,
		Src: src, Dst: &slotSnapshotDestination{}}
	task := &model.TransferOperation{OperationID: name, TransferID: name, TaskType: abstract.TaskType{Task: abstract.Activate{}}}
	cp := coordinator.NewStatefulFakeClient()
	registry := solomon.NewRegistry(solomon.NewRegistryOpts())
	provider := postgres.New(logger.Log, registry, cp, transfer, task).(*postgres.Provider)
	t.Cleanup(func() { require.NoError(t, provider.CleanupSource(context.Background())) })
	storage, err := provider.Storage()
	require.NoError(t, err)
	t.Cleanup(storage.Close)
	pgStorage := storage.(*postgres.Storage)
	require.False(t, pgStorage.Config.PreferReplica)
	return &slotSnapshotFixture{ctx: ctx, pool: pool, src: src, transfer: transfer, task: task,
		provider: provider, storage: pgStorage, registry: registry, cp: cp, table: table, tableSQL: tableSQL}
}

func (f *slotSnapshotFixture) activate(t *testing.T, upload func() error) error {
	t.Helper()
	tables, err := f.storage.TableList(nil)
	require.NoError(t, err)
	rollbacks := new(util.Rollbacks)
	defer rollbacks.Do()
	err = f.provider.Activate(f.ctx, f.task, tables, providers.ActivateCallbacks{
		// In trunk the slot already exists here. This commit exposes the old
		// overlap between slot creation and the independently exported snapshot.
		Cleanup: func(abstract.TableMap) error {
			_, err := f.pool.Exec(f.ctx, "INSERT INTO "+f.tableSQL+" VALUES (3, 'between_activate_and_snapshot')")
			return err
		},
		CheckIncludes: func(abstract.TableMap) error { return nil },
		Upload:        func(abstract.TableMap) error { return upload() },
		Rollbacks:     rollbacks,
	})
	if err == nil {
		rollbacks.Cancel()
	}
	return err
}

func (f *slotSnapshotFixture) lateWorker(t *testing.T) *postgres.Storage {
	t.Helper()
	state, err := f.storage.ShardingContext()
	require.NoError(t, err)
	secondary := *f.transfer
	secondary.Runtime = &abstract.LocalRuntime{CurrentJob: 1, ShardingUpload: abstract.ShardUploadParams{JobCount: 2, ProcessCount: 1}}
	provider := postgres.New(logger.Log, f.registry, f.cp, &secondary, f.task).(*postgres.Provider)
	storage, err := provider.Storage()
	require.NoError(t, err)
	t.Cleanup(storage.Close)
	pgStorage := storage.(*postgres.Storage)
	require.NoError(t, pgStorage.SetShardingContext(state))
	return pgStorage
}

func (f *slotSnapshotFixture) readSnapshot(t *testing.T, storage *postgres.Storage) map[string]string {
	t.Helper()
	rows := make(map[string]string)
	require.NoError(t, storage.LoadTable(f.ctx, f.table, func(items []abstract.ChangeItem) error {
		for _, item := range items {
			if item.IsRowEvent() {
				row := item.AsMap()
				id := fmt.Sprint(row["id"])
				require.NotContains(t, rows, id)
				rows[id] = fmt.Sprint(row["value"])
			}
		}
		return nil
	}))
	return rows
}

func (f *slotSnapshotFixture) confirmedLSN(t *testing.T) string {
	t.Helper()
	var lsn string
	require.NoError(t, f.pool.QueryRow(f.ctx, "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1", f.src.SlotID).Scan(&lsn))
	return lsn
}

func (f *slotSnapshotFixture) slotCount(t *testing.T) int {
	t.Helper()
	var count int
	require.NoError(t, f.pool.QueryRow(f.ctx, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1", f.src.SlotID).Scan(&count))
	return count
}

func (f *slotSnapshotFixture) waitAck(t *testing.T, lsn uint64) {
	t.Helper()
	require.NotZero(t, lsn)
	require.Eventually(t, func() bool {
		var acknowledged bool
		err := f.pool.QueryRow(f.ctx, "SELECT confirmed_flush_lsn >= $2::pg_lsn FROM pg_replication_slots WHERE slot_name = $1",
			f.src.SlotID, fmt.Sprintf("%X/%X", lsn>>32, lsn&0xffffffff)).Scan(&acknowledged)
		return err == nil && acknowledged
	}, 20*time.Second, 20*time.Millisecond, "wait for durable publisher progress before stopping")
}

func (f *slotSnapshotFixture) startCDC(t *testing.T, sink abstract.AsyncSink) func() {
	t.Helper()
	source, err := f.provider.Source(nil)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- source.Run(sink) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			source.Stop()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("CDC source did not stop")
			}
		})
	}
	t.Cleanup(stop)
	if !f.src.UsePolling {
		require.Eventually(t, func() bool {
			var streaming bool
			err := f.pool.QueryRow(f.ctx, `SELECT EXISTS (SELECT 1 FROM pg_replication_slots s
				JOIN pg_stat_replication r ON r.pid = s.active_pid
				WHERE s.slot_name = $1 AND r.state = 'streaming')`, f.src.SlotID).Scan(&streaming)
			return err == nil && streaming
		}, 20*time.Second, 20*time.Millisecond, "streaming must not silently fall back to polling")
	}
	return stop
}

type slotSnapshotSink struct {
	mu       sync.Mutex
	table    abstract.TableID
	received []string
	lsn      uint64
}

var _ abstract.AsyncSink = (*slotSnapshotSink)(nil)

func (s *slotSnapshotSink) AsyncPush(items []abstract.ChangeItem) chan error {
	s.mu.Lock()
	for _, item := range items {
		if !item.IsRowEvent() || item.TableID() != s.table {
			continue
		}
		row := item.AsMap()
		id, value := row["id"], fmt.Sprint(row["value"])
		if item.Kind == abstract.DeleteKind {
			value = ""
			for i, key := range item.OldKeys.KeyNames {
				if key == "id" {
					id = item.OldKeys.KeyValues[i]
				}
			}
		}
		s.received = append(s.received, fmt.Sprintf("%s:%v:%s", item.Kind, id, value))
		s.lsn = item.LSN
	}
	s.mu.Unlock()
	result := make(chan error, 1)
	result <- nil
	close(result)
	return result
}

func (s *slotSnapshotSink) Close() error { return nil }

func (s *slotSnapshotSink) rows() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.received...)
}

func (s *slotSnapshotSink) lastLSN() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lsn
}

func (s *slotSnapshotSink) waitRows(t *testing.T, count int) {
	t.Helper()
	require.Eventually(t, func() bool { return len(s.rows()) >= count }, 20*time.Second, 20*time.Millisecond)
}
