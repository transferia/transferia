package dblog

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/dblog"
	"github.com/transferia/transferia/pkg/middlewares"
	"github.com/transferia/transferia/pkg/providers"
	provider_postgres "github.com/transferia/transferia/pkg/providers/postgres"
	postgres_dblog "github.com/transferia/transferia/pkg/providers/postgres/dblog"
	"github.com/transferia/transferia/pkg/providers/postgres/pgrecipe"
	"github.com/transferia/transferia/pkg/sink_factory"
	"github.com/transferia/transferia/pkg/worker/tasks"
	"github.com/transferia/transferia/tests/helpers/delivery"
	"github.com/transferia/transferia/tests/helpers/network"
	_ "github.com/transferia/transferia/tests/helpers/registration/postgres"
	"github.com/transferia/transferia/tests/helpers/storage"
	"github.com/transferia/transferia/tests/helpers/storage/storagecomparison"
	"github.com/transferia/transferia/tests/helpers/testmetrics"
	transferhelpers "github.com/transferia/transferia/tests/helpers/transfer"
)

var (
	TransferType = abstract.TransferTypeSnapshotAndIncrement
	Source       = *pgrecipe.RecipeSource(pgrecipe.WithInitDir("init_source"), pgrecipe.WithDBTables("public.__test"))
	Target       = *pgrecipe.RecipeTarget(pgrecipe.WithInitDir("init_target"))
	ctx          = context.Background()
)

func init() {
	_ = os.Setenv("YC", "1")                                                               // to not go to vanga
	transferhelpers.InitSrcDst(transferhelpers.TransferID, &Source, &Target, TransferType) // to WithDefaults() & FillDependentFields(): IsHomo, helpers.TransferID, IsUpdateable
	Source.DBLogEnabled = true
	Source.ChunkSize = 2
}

func newSnapshotAsyncSink(transfer *model.Transfer, operation *model.TransferOperation, cp coordinator.Coordinator) func(...abstract.SinkOption) (abstract.AsyncSink, error) {
	return func(options ...abstract.SinkOption) (abstract.AsyncSink, error) {
		return sink_factory.MakeAsyncSink(
			transfer,
			operation,
			logger.Log,
			testmetrics.EmptyRegistry(),
			cp,
			middlewares.MakeConfig(middlewares.WithEnableRetries),
			options...,
		)
	}
}

func setupSnapshotDatabases(
	t *testing.T, ctx context.Context, source *provider_postgres.PgSource, target *provider_postgres.PgDestination, schema, tableDDL string,
) (*pgxpool.Pool, *pgxpool.Pool) {
	t.Helper()
	src, err := provider_postgres.MakeConnPoolFromSrc(source, logger.Log)
	require.NoError(t, err)
	t.Cleanup(src.Close)
	dst, err := provider_postgres.MakeConnPoolFromDst(target, logger.Log)
	require.NoError(t, err)
	t.Cleanup(dst.Close)

	schema = pgx.Identifier{schema}.Sanitize()
	for _, conn := range []*pgxpool.Pool{src, dst} {
		_, err := conn.Exec(ctx, "CREATE SCHEMA "+schema)
		require.NoError(t, err)
		t.Cleanup(func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, err := conn.Exec(cleanupCtx, "DROP SCHEMA "+schema+" CASCADE")
			require.NoError(t, err)
		})
		if tableDDL != "" {
			_, err := conn.Exec(ctx, tableDDL)
			require.NoError(t, err)
		}
	}
	return src, dst
}

// waitForQueryResult waits for a change to reach PostgreSQL.
func waitForQueryResult[T comparable](t *testing.T, ctx context.Context, conn *pgxpool.Pool, want T, query string, args ...any) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var got T
		require.NoError(c, conn.QueryRow(ctx, query, args...).Scan(&got))
		require.Equal(c, want, got)
	}, time.Minute, 100*time.Millisecond, query)
}

func TestDBLog(t *testing.T) {
	defer func() {
		require.NoError(t, network.CheckConnections(
			network.LabeledPort{Label: "PG source", Port: Source.Port},
			network.LabeledPort{Label: "PG target", Port: Target.Port},
		))
	}()

	transfer := transferhelpers.MakeTransfer(transferhelpers.TransferID, &Source, &Target, TransferType)

	worker := delivery.Activate(t, transfer)
	defer worker.Close(t)

	require.NoError(t, storage.WaitEqualRowsCount(t, "public", "__test", storagecomparison.GetSampleableStorageByModel(t, Source), storagecomparison.GetSampleableStorageByModel(t, Target), 240*time.Second))
	require.NoError(t, storagecomparison.CompareStorages(t, Source, Target, storagecomparison.NewCompareStorageParams()))

	srcConn, err := provider_postgres.MakeConnPoolFromSrc(&Source, logger.Log)
	require.NoError(t, err)
	defer srcConn.Close()

	// after all the data has been copied from the source code, all kinds of watermarks are expected
	checkAllWatermarks(t, srcConn, true)

	dstConn, err := provider_postgres.MakeConnPoolFromDst(&Target, logger.Log)
	require.NoError(t, err)
	defer dstConn.Close()

	// check replication
	_, err = srcConn.Exec(ctx, "INSERT INTO __test VALUES('11', '11');")
	require.NoError(t, err)
	_, err = srcConn.Exec(ctx, "INSERT INTO __test VALUES('12', '12');")
	require.NoError(t, err)
	require.NoError(t, storage.WaitEqualRowsCount(t, "public", "__test", storagecomparison.GetSampleableStorageByModel(t, Source), storagecomparison.GetSampleableStorageByModel(t, Target), 240*time.Second))
	require.NoError(t, storagecomparison.CompareStorages(t, Source, Target, storagecomparison.NewCompareStorageParams()))
	worker.Close(t)
	shardedTransfer := *transfer
	transferhelpers.WithLocalRuntime(&shardedTransfer, 2, 1)
	activationCtx, cancelActivation := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancelActivation()
	err = tasks.ActivateDelivery(activationCtx, &model.TransferOperation{OperationID: "sharded"}, delivery.NewFakeCPErrRepl(), shardedTransfer, testmetrics.EmptyRegistry())
	require.ErrorContains(t, err, "set the snapshot worker count to 1")
	require.True(t, abstract.IsFatal(err))

	// if success watermark is not removed this row will not be transfered after the restart
	_, err = srcConn.Exec(ctx, "INSERT INTO __test VALUES('-1', '-1');")
	require.NoError(t, err)

	worker.Restart(t, transfer)
	require.NoError(t, storage.WaitEqualRowsCount(t, "public", "__test", storagecomparison.GetSampleableStorageByModel(t, Source), storagecomparison.GetSampleableStorageByModel(t, Target), 30*time.Second))
	require.NoError(t, storagecomparison.CompareStorages(t, Source, Target, storagecomparison.NewCompareStorageParams()))

	require.NoError(t, postgres_dblog.DeleteWatermarks(ctx, srcConn, Source.KeeperSchema, transfer.ID))
	checkAllWatermarks(t, srcConn, false)
}

func TestDBLogSnapshotOnlyDropsSlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	const schema = "dblog_snapshot_only"
	source, target := Source, Target
	source.SlotID, source.KeeperSchema = schema, schema
	source.DBTables = []string{schema + ".events"}
	source.PreSteps, source.PostSteps = &provider_postgres.PgDumpSteps{}, &provider_postgres.PgDumpSteps{}
	target.Cleanup = model.Truncate
	transfer := transferhelpers.MakeTransfer(transferhelpers.GenerateTransferID(t.Name()), &source, &target, abstract.TransferTypeSnapshotOnly)
	src, dst := setupSnapshotDatabases(t, ctx, &source, &target, schema, `CREATE TABLE dblog_snapshot_only.events (id int PRIMARY KEY)`)
	t.Cleanup(func() {
		require.NoError(t, provider_postgres.DropReplicationSlot(&source))
	})
	_, err := src.Exec(ctx, "INSERT INTO dblog_snapshot_only.events VALUES (42)")
	require.NoError(t, err)

	task := &model.TransferOperation{OperationID: "snapshot", TaskType: abstract.TaskType{Task: abstract.Activate{}}}
	require.NoError(t, tasks.ActivateDelivery(ctx, task, delivery.NewFakeCPErrRepl(), *transfer, testmetrics.EmptyRegistry()))

	var id int
	require.NoError(t, dst.QueryRow(ctx, "SELECT id FROM dblog_snapshot_only.events").Scan(&id))
	require.Equal(t, 42, id)
	var slotExists bool
	require.NoError(t, src.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)", source.SlotID).Scan(&slotExists))
	require.False(t, slotExists)
}

func TestDBLogReplicationWithoutSnapshotState(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	source, target := Source, Target
	source.DBTables = []string{"dblog_upgrade.data"}
	source.SlotID = "dblog_upgrade"
	source.KeeperSchema = "dblog_upgrade"
	// Establish a running canonical slot without the new DBLog activation state.
	source.DBLogEnabled = false
	source.PreSteps = &provider_postgres.PgDumpSteps{}
	source.PostSteps = &provider_postgres.PgDumpSteps{}
	target.Cleanup = model.Truncate
	transfer := transferhelpers.MakeTransfer(transferhelpers.GenerateTransferID("DBLogUpgrade"), &source, &target, TransferType)
	srcConn, dstConn := setupSnapshotDatabases(t, ctx, &source, &target, source.KeeperSchema, `CREATE TABLE dblog_upgrade.data (id integer PRIMARY KEY, value text)`)
	_, err := srcConn.Exec(ctx, "INSERT INTO dblog_upgrade.data VALUES (1, 'snapshot'), (2, 'delete-me')")
	require.NoError(t, err)
	cp := delivery.NewFakeCPErrRepl()
	worker, err := delivery.ActivateWithCP(transfer, cp, true)
	require.NoError(t, err)
	defer func() {
		worker.Close(t)
		require.NoError(t, tasks.Deactivate(context.Background(), cp, *transfer, model.TransferOperation{}, testmetrics.EmptyRegistry()))
	}()
	_, err = srcConn.Exec(ctx, "UPDATE dblog_upgrade.data SET value = 'old-reader' WHERE id = 1")
	require.NoError(t, err)
	waitForQueryResult(t, ctx, dstConn, "old-reader", "SELECT value FROM dblog_upgrade.data WHERE id = 1")
	worker.Close(t)
	source.DBLogEnabled = true
	target.PerTransactionPush = true
	provider := provider_postgres.New(logger.Log, testmetrics.EmptyRegistry(), cp, transfer, nil).(*provider_postgres.Provider)
	for _, tc := range []struct {
		name  string
		state any
	}{
		{name: "unfinished snapshot", state: map[string]any{"OperationID": "unfinished", "Completed": false}},
		{name: "missing operation ID", state: map[string]any{"Completed": true}},
		{name: "malformed boundary", state: map[string]any{"OperationID": "malformed", "Completed": "invalid"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, cp.SetTransferState(transfer.ID, map[string]*coordinator.TransferStateData{
				"postgres_dblog_snapshot": {Generic: tc.state},
			}))
			reader, err := provider.Source(nil)
			if reader != nil {
				reader.Stop()
			}
			require.Error(t, err, "present but invalid snapshot state must not be treated as an older transfer")
		})
		require.NoError(t, cp.RemoveTransferState(transfer.ID, []string{"postgres_dblog_snapshot"}))
	}
	_, err = srcConn.Exec(ctx, `UPDATE dblog_upgrade.data SET value = 'after-upgrade' WHERE id = 1;
		DELETE FROM dblog_upgrade.data WHERE id = 2;
		INSERT INTO dblog_upgrade.data VALUES (3, 'pending')`)
	require.NoError(t, err)
	var restartLSNBeforeOpen, confirmedFlushLSNBeforeOpen string
	require.NoError(t, srcConn.QueryRow(ctx, `SELECT restart_lsn::text, confirmed_flush_lsn::text
		FROM pg_replication_slots WHERE slot_name = $1`, source.SlotID).Scan(&restartLSNBeforeOpen, &confirmedFlushLSNBeforeOpen))
	reader, err := provider.Source(nil)
	require.NoError(t, err)
	reader.Stop()
	var restartLSNAfterOpen, confirmedFlushLSNAfterOpen string
	require.NoError(t, srcConn.QueryRow(ctx, `SELECT restart_lsn::text, confirmed_flush_lsn::text
		FROM pg_replication_slots WHERE slot_name = $1`, source.SlotID).Scan(&restartLSNAfterOpen, &confirmedFlushLSNAfterOpen))
	require.Equal(t, restartLSNBeforeOpen, restartLSNAfterOpen, "opening an older transfer must preserve its WAL retention position")
	require.Equal(t, confirmedFlushLSNBeforeOpen, confirmedFlushLSNAfterOpen, "opening an older transfer must not acknowledge pending WAL")
	worker.Restart(t, transfer)
	waitForQueryResult(t, ctx, dstConn, "1:after-upgrade,3:pending", `SELECT string_agg(id::text || ':' || value, ',' ORDER BY id)
			FROM dblog_upgrade.data`)
	worker.Close(t)

	otherTransferID := transfer.ID + "-other"
	for _, id := range []string{transfer.ID, otherTransferID} {
		signal, err := postgres_dblog.NewPgSignalTable(ctx, srcConn, logger.Log, id, source.KeeperSchema)
		require.NoError(t, err)
		_, err = signal.CreateWatermark(ctx, abstract.TableID{Namespace: "dblog_upgrade", Name: "data"}, dblog.SuccessWatermarkType, []string{"3"})
		require.NoError(t, err)
	}
	require.NoError(t, provider.CleanupSource(ctx))
	var remainingTransferID string
	signalTable := postgres_dblog.SignalTableTableID(source.KeeperSchema)
	require.NoError(t, srcConn.QueryRow(ctx, "SELECT string_agg(transfer_id, ',') FROM "+signalTable.Fqtn()).Scan(&remainingTransferID))
	require.Equal(t, otherTransferID, remainingTransferID)

	reader, err = provider.Source(nil)
	if reader != nil {
		reader.Stop()
	}
	require.Error(t, err, "a missing slot without saved-LSN recovery must not be recreated")
	var slotExists bool
	require.NoError(t, srcConn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)", source.SlotID).Scan(&slotExists))
	require.False(t, slotExists)
}

func TestManualUploadAfterDBLogActivation(t *testing.T) {
	ctx := t.Context()
	source, target := Source, Target
	source.SlotID = ""
	source.KeeperSchema = "dblog_manual_upload"
	source.DBTables = []string{"dblog_manual_upload.events"}
	source.PreSteps, source.PostSteps = &provider_postgres.PgDumpSteps{}, &provider_postgres.PgDumpSteps{}
	target.Cleanup = model.Truncate
	transfer := transferhelpers.MakeTransfer(transferhelpers.GenerateTransferID(t.Name()), &source, &target, abstract.TransferTypeSnapshotOnly)
	shardedTransfer := *transfer
	transferhelpers.WithLocalRuntime(&shardedTransfer, 2, 1)
	cp := delivery.NewFakeCPErrRepl()
	registry := testmetrics.EmptyRegistry()
	src, dst := setupSnapshotDatabases(t, ctx, &source, &target, source.KeeperSchema, `
		CREATE TABLE dblog_manual_upload.events (id int PRIMARY KEY, version int)`)
	_, err := src.Exec(ctx, "INSERT INTO dblog_manual_upload.events VALUES (1, 1)")
	require.NoError(t, err)
	_, err = delivery.ActivateShardedWithCP(ctx, cp, &model.TransferOperation{
		OperationID: "activation",
		TaskType:    abstract.TaskType{Task: abstract.Activate{}},
	}, &shardedTransfer, registry)
	require.NoError(t, err)

	_, err = src.Exec(ctx, "UPDATE dblog_manual_upload.events SET version = 2 WHERE id = 1")
	require.NoError(t, err)
	table := abstract.TableDescription{Schema: source.KeeperSchema, Name: "events"}
	spec := tasks.UploadSpec{Tables: []abstract.TableDescription{table}}
	require.NoError(t, tasks.Upload(ctx, cp, *transfer, &model.TransferOperation{OperationID: "manual-upload"}, spec, registry))

	var version int
	require.NoError(t, dst.QueryRow(ctx, "SELECT version FROM dblog_manual_upload.events WHERE id = 1").Scan(&version))
	require.Equal(t, 2, version)
}

func TestShardedDBLogRejectsPartitionedAndInheritedTables(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	const schema = "dblog_partitions"
	source, target := Source, Target
	source.SlotID, source.KeeperSchema = "", schema
	source.PreSteps, source.PostSteps = &provider_postgres.PgDumpSteps{}, &provider_postgres.PgDumpSteps{}
	target.Cleanup = model.Truncate
	src, dst := setupSnapshotDatabases(t, ctx, &source, &target, schema, "")
	_, err := src.Exec(ctx, `
		CREATE TABLE dblog_partitions.root (id int) PARTITION BY RANGE (id);
		CREATE TABLE dblog_partitions.leaf (id int PRIMARY KEY);
		ALTER TABLE dblog_partitions.root ATTACH PARTITION dblog_partitions.leaf FOR VALUES FROM (0) TO (100);
		CREATE TABLE dblog_partitions.parent (id int PRIMARY KEY);
		CREATE TABLE dblog_partitions.child (PRIMARY KEY (id)) INHERITS (dblog_partitions.parent);`)
	require.NoError(t, err)

	for _, name := range []string{"root", "leaf", "parent", "child"} {
		t.Run(name, func(t *testing.T) {
			source := source
			source.SlotID = "dblog_partitions_" + name
			table := pgx.Identifier{schema, name}.Sanitize()
			source.DBTables = []string{schema + "." + name}
			transfer := transferhelpers.WithLocalRuntime(
				transferhelpers.MakeTransfer(transferhelpers.GenerateTransferID(t.Name()), &source, &target, abstract.TransferTypeSnapshotOnly), 2, 1,
			)
			_, err := dst.Exec(ctx, "CREATE TABLE "+table+" (id int PRIMARY KEY); INSERT INTO "+table+" VALUES (1)")
			require.NoError(t, err)

			cp := delivery.NewFakeCPErrRepl()
			_, err = delivery.ActivateShardedWithCP(ctx, cp, nil, transfer, testmetrics.EmptyRegistry())
			require.ErrorContains(t, err, "sharded DBLog does not support partitioned or inherited tables")
			require.True(t, abstract.IsFatal(err))
			sourceCleaner, ok := providers.Source[providers.SrcCleanuper](logger.Log, testmetrics.EmptyRegistry(), cp, transfer)
			require.True(t, ok, "PostgreSQL provider does not support source cleanup")
			require.NoError(t, sourceCleaner.CleanupSource(ctx))
			var id int
			require.NoError(t, dst.QueryRow(ctx, "SELECT id FROM "+table).Scan(&id))
			require.Equal(t, 1, id)
		})
	}
}

func TestShardedDBLog(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	source, target := Source, Target
	source.DBTables = []string{"sharded_dblog.a", "sharded_dblog.b", "sharded_dblog.daily_events"}
	source.SlotID = ""
	source.KeeperSchema = "sharded_dblog"
	source.DBLogEnabled = true
	source.ChunkSize = 2
	source.SnapshotDegreeOfParallelism = 2
	source.DesiredTableSize = 1
	source.PreSteps = &provider_postgres.PgDumpSteps{}
	source.PostSteps = &provider_postgres.PgDumpSteps{}
	target.Cleanup = model.DisabledCleanup
	target.PerTransactionPush = true
	transfer := transferhelpers.WithLocalRuntime(
		transferhelpers.MakeTransfer(transferhelpers.GenerateTransferID(t.Name()), &source, &target, abstract.TransferTypeSnapshotAndIncrement), 2, 1,
	)

	srcConn, dstConn := setupSnapshotDatabases(t, ctx, &source, &target, source.KeeperSchema, `
		CREATE TABLE sharded_dblog.a (id integer PRIMARY KEY, value text NOT NULL);
		CREATE TABLE sharded_dblog.b (id numeric PRIMARY KEY, value text NOT NULL);
		CREATE TABLE sharded_dblog.daily_events (day date PRIMARY KEY, value text NOT NULL);`)
	_, err := srcConn.Exec(ctx, `
		INSERT INTO sharded_dblog.a SELECT id, 'a-' || id FROM generate_series(1, 20) id;
		INSERT INTO sharded_dblog.b SELECT 9007199254740992 + id::numeric, 'b-' || id FROM generate_series(1, 20) id;
		INSERT INTO sharded_dblog.daily_events SELECT DATE '2024-01-01' + i, 'event-' || i FROM generate_series(0, 4) i;
		ANALYZE sharded_dblog.a;
		ANALYZE sharded_dblog.b;
		ANALYZE sharded_dblog.daily_events;`)
	require.NoError(t, err)

	const lowerTerminalLock = 17169392
	const upperTerminalLock = lowerTerminalLock + 1
	_, err = postgres_dblog.NewPgSignalTable(ctx, srcConn, logger.Log, transfer.ID, source.KeeperSchema)
	require.NoError(t, err)
	// Pause before T commits, while main can still process WAL for other parts.
	_, err = srcConn.Exec(ctx, fmt.Sprintf(`
		CREATE FUNCTION sharded_dblog.block_terminal_watermark() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			CASE NEW.low_bound::jsonb ->> 0
				WHEN quote_literal(10) THEN PERFORM pg_advisory_xact_lock(%d);
				WHEN quote_literal(20) THEN PERFORM pg_advisory_xact_lock(%d);
			END CASE;
			RETURN NEW;
		END $$;
		CREATE TRIGGER block_terminal_watermark BEFORE INSERT OR UPDATE ON sharded_dblog.__data_transfer_signal_table
			FOR EACH ROW WHEN (NEW.table_name = 'a' AND NEW.mark_type = 'T')
			EXECUTE PROCEDURE sharded_dblog.block_terminal_watermark();`, lowerTerminalLock, upperTerminalLock))
	require.NoError(t, err)
	barrierConn, err := srcConn.Acquire(ctx)
	require.NoError(t, err)
	defer barrierConn.Release()
	_, err = barrierConn.Exec(ctx, "SELECT pg_advisory_lock($1)", upperTerminalLock)
	require.NoError(t, err)
	_, err = barrierConn.Exec(ctx, "SELECT pg_advisory_lock($1)", lowerTerminalLock)
	require.NoError(t, err)

	cp := delivery.NewFakeCPErrRepl()
	comparisonSource := source
	var worker *delivery.Worker
	var activationErr error
	activationDone := make(chan struct{})
	go func() {
		worker, activationErr = delivery.ActivateShardedWithCP(ctx, cp, nil, transfer, testmetrics.EmptyRegistry())
		close(activationDone)
	}()
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		_, upperUnlockErr := barrierConn.Exec(cleanupCtx, "SELECT pg_advisory_unlock($1)", upperTerminalLock)
		_, lowerUnlockErr := barrierConn.Exec(cleanupCtx, "SELECT pg_advisory_unlock($1)", lowerTerminalLock)
		cancel()
		select {
		case <-activationDone:
			if worker != nil {
				worker.Close(t)
			}
		case <-cleanupCtx.Done():
			t.Error("sharded DBLog activation did not stop")
		}
		require.NoError(t, upperUnlockErr)
		require.NoError(t, lowerUnlockErr)
	}()

	var parts []*abstract.OperationTablePart
	require.Eventually(t, func() bool {
		var err error
		parts, err = cp.GetOperationTablesParts(transfer.ID)
		return err == nil && len(parts) == 5
	}, time.Minute, 100*time.Millisecond)
	var completedPartScope string
	partsPerTable := make(map[string]int)
	for _, task := range parts {
		part, err := postgres_dblog.DecodePart(*task.ToTableDescription())
		require.NoError(t, err)
		partsPerTable[part.Table.Name]++
		if part.Table.Name == "daily_events" {
			require.Equal(t, postgres_dblog.TableModeUnsharded, part.Mode)
			require.Empty(t, part.Lower)
			require.Empty(t, part.Upper)
			continue
		}
		require.Equal(t, postgres_dblog.TableModeRanges, part.Mode)
		if part.Table.Name == "a" && len(part.Lower) == 0 {
			router, err := postgres_dblog.NewPartRouter(part)
			require.NoError(t, err)
			contains, err := router.Contains([]any{int32(10)})
			require.NoError(t, err)
			require.True(t, contains)
			contains, err = router.Contains([]any{int32(11)})
			require.NoError(t, err)
			require.False(t, contains)
			completedPartScope = transfer.ID + "/" + part.ID
		}
	}
	require.Equal(t, map[string]int{"a": 2, "b": 2, "daily_events": 1}, partsPerTable)
	require.NotEmpty(t, completedPartScope)
	const blockedLockQuery = `SELECT EXISTS (SELECT FROM pg_locks
		WHERE locktype = 'advisory' AND classid = 0 AND objid = $1 AND NOT granted)`
	waitForQueryResult(t, ctx, srcConn, true, blockedLockQuery, lowerTerminalLock)
	lateCommit, err := srcConn.Begin(ctx)
	require.NoError(t, err)
	defer lateCommit.Rollback(context.Background())
	_, err = lateCommit.Exec(ctx, "UPDATE sharded_dblog.a SET value = 'late-commit' WHERE id = 2")
	require.NoError(t, err)
	_, err = barrierConn.Exec(ctx, "SELECT pg_advisory_unlock($1)", lowerTerminalLock)
	require.NoError(t, err)
	waitForQueryResult(t, ctx, srcConn, true, `SELECT EXISTS (
		SELECT FROM sharded_dblog.__data_transfer_signal_table WHERE transfer_id = $1 AND mark_type = 'C')`, completedPartScope)
	waitForQueryResult(t, ctx, srcConn, true, blockedLockQuery, upperTerminalLock)

	const lowerPartRowValueQuery = "SELECT value FROM sharded_dblog.a WHERE id = 2"
	waitForQueryResult(t, ctx, dstConn, "a-2", lowerPartRowValueQuery)
	// The row's WAL record precedes terminal T, but its commit follows handoff.
	require.NoError(t, lateCommit.Commit(ctx))
	waitForQueryResult(t, ctx, dstConn, "late-commit", lowerPartRowValueQuery)

	// The other parts must finish writing before the test changes their rows.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		progress, err := cp.GetOperationProgress(transfer.ID)
		require.NoError(c, err)
		require.Equal(c, int64(len(parts)-1), progress.CompletedPartsCount)
	}, time.Minute, 100*time.Millisecond)

	_, err = srcConn.Exec(ctx, `
		UPDATE sharded_dblog.a SET value = 'main-during-snapshot' WHERE id = 2;
		UPDATE sharded_dblog.a SET id = 25, value = 'moved-across-ranges' WHERE id = 3;
		UPDATE sharded_dblog.a SET value = 'active-range' WHERE id = 12;
		DELETE FROM sharded_dblog.a WHERE id = 18;
		INSERT INTO sharded_dblog.a VALUES (26, 'inserted-during-snapshot');
		UPDATE sharded_dblog.b SET value = 'second-table' WHERE id = 9007199254740997.00;`)
	require.NoError(t, err)
	// The upper range is still blocked, so this update can only arrive through main's WAL reader.
	waitForQueryResult(t, ctx, dstConn, "main-during-snapshot", lowerPartRowValueQuery)
	t.Run("WAL for ranged and unsharded tables before snapshot completion", func(t *testing.T) {
		// The adjacent NUMERIC keys below have the same float64 representation.
		_, err := srcConn.Exec(ctx, `
			UPDATE sharded_dblog.b SET id = 9007199254741014.25 WHERE id = 9007199254740995.000;
			UPDATE sharded_dblog.b SET id = 9007199254740996.00, value = 'adjacent-key' WHERE id = 9007199254740996.0;
			UPDATE sharded_dblog.daily_events SET day = '2024-02-01', value = 'moved' WHERE day = '2024-01-02';
			DELETE FROM sharded_dblog.daily_events WHERE day = '2024-01-04';`)
		require.NoError(t, err)
		waitForQueryResult(t, ctx, dstConn, "adjacent-key,b-3", `SELECT string_agg(value, ',' ORDER BY id) FROM sharded_dblog.b
				WHERE id IN (9007199254740995, 9007199254740996, 9007199254741014.25)`)
		waitForQueryResult(t, ctx, dstConn, "2024-01-01=event-0,2024-01-03=event-2,2024-01-05=event-4,2024-02-01=moved",
			`SELECT string_agg(day::text || '=' || value, ',' ORDER BY day) FROM sharded_dblog.daily_events`)
	})
	lateReplicationCommit, err := srcConn.Begin(ctx)
	require.NoError(t, err)
	defer lateReplicationCommit.Rollback(context.Background())
	_, err = lateReplicationCommit.Exec(ctx, "UPDATE sharded_dblog.a SET value = 'late-replication-commit' WHERE id = 5")
	require.NoError(t, err)
	_, err = barrierConn.Exec(ctx, "SELECT pg_advisory_unlock($1)", upperTerminalLock)
	require.NoError(t, err)
	select {
	case <-activationDone:
		require.NoError(t, activationErr)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// This transaction stays open across snapshot completion and is delivered by CDC after commit.
	require.NoError(t, lateReplicationCommit.Commit(ctx))
	require.NoError(t, storagecomparison.WaitStoragesSynced(t, comparisonSource, target, 10, storagecomparison.NewCompareStorageParams()))

	parts, err = cp.GetOperationTablesParts(transfer.ID)
	require.NoError(t, err)
	workers := make(map[int]bool)
	for _, part := range parts {
		require.True(t, part.Completed)
		require.NotNil(t, part.WorkerIndex)
		workers[*part.WorkerIndex] = true
	}
	require.Len(t, workers, 2)
	for _, mark := range []string{"S", "C"} {
		var count int
		err := srcConn.QueryRow(ctx, `SELECT count(*) FROM sharded_dblog.__data_transfer_signal_table
			WHERE left(transfer_id, length($1)) = $1 AND mark_type = $2`, transfer.ID+"/", mark).Scan(&count)
		require.NoError(t, err)
		require.Equal(t, len(parts), count)
	}
	worker.Close(t)
	// Restore the main reader from persisted part completions without emitting
	// new T/C markers, as after a crash before the final boundary was saved.
	require.NoError(t, cp.SetTransferState(transfer.ID, map[string]*coordinator.TransferStateData{
		"postgres_dblog_snapshot": {Generic: map[string]any{"OperationID": transfer.ID, "Completed": false}},
	}))
	_, err = srcConn.Exec(ctx, "UPDATE sharded_dblog.a SET value = 'restored-main' WHERE id = 2")
	require.NoError(t, err)
	op := &model.TransferOperation{OperationID: transfer.ID, TaskType: abstract.TaskType{Task: abstract.Activate{}}}
	newSink := newSnapshotAsyncSink(transfer, op, cp)
	resumedProvider := provider_postgres.New(logger.Log, testmetrics.EmptyRegistry(), cp, transfer, op)
	resumedStorage, err := resumedProvider.(*provider_postgres.Provider).Storage()
	require.NoError(t, err)
	defer resumedStorage.Close()
	snapshotStorage := resumedStorage.(*provider_postgres.DBLogSnapshotStorage)
	require.NoError(t, snapshotStorage.StartMainRead(ctx, nil, parts, newSink))
	require.NoError(t, snapshotStorage.EndSnapshot(ctx))
	require.NoError(t, snapshotStorage.StartMainRead(ctx, nil, parts, func(...abstract.SinkOption) (abstract.AsyncSink, error) {
		return nil, fmt.Errorf("completed snapshot opened a sink")
	}))
	var restoredValue string
	require.NoError(t, dstConn.QueryRow(ctx, "SELECT value FROM sharded_dblog.a WHERE id = 2").Scan(&restoredValue))
	require.Equal(t, "main-during-snapshot", restoredValue)
	worker.Restart(t, transfer)

	_, err = srcConn.Exec(ctx, `
		UPDATE sharded_dblog.a SET value = 'after-snapshot' WHERE id = 2;
		DELETE FROM sharded_dblog.b WHERE id = 9007199254740993;
		INSERT INTO sharded_dblog.b VALUES (30, 'replicated-after-snapshot');`)
	require.NoError(t, err)
	require.NoError(t, storagecomparison.WaitStoragesSynced(t, comparisonSource, target, 10, storagecomparison.NewCompareStorageParams()))
	worker.Close(t)

	t.Run("unrepresentable WAL key stays pending", func(t *testing.T) {
		require.NoError(t, cp.SetTransferState(transfer.ID, map[string]*coordinator.TransferStateData{
			"postgres_dblog_snapshot": {Generic: map[string]any{"OperationID": transfer.ID, "Completed": false}},
		}))
		rawStorage, err := resumedProvider.(*provider_postgres.Provider).Storage()
		require.NoError(t, err)
		replay := rawStorage.(*provider_postgres.DBLogSnapshotStorage)
		defer replay.Close()
		_, err = srcConn.Exec(ctx, "INSERT INTO sharded_dblog.b VALUES ('NaN', 'unrepresentable-key')")
		require.NoError(t, err)
		require.NoError(t, replay.StartMainRead(ctx, nil, parts, newSink))
		require.NoError(t, replay.EndSnapshot(ctx))
		var pending bool
		require.NoError(t, srcConn.QueryRow(ctx, `SELECT EXISTS (
			SELECT FROM pg_logical_slot_peek_changes($1, NULL, NULL) WHERE data LIKE '%unrepresentable-key%'
		)`, transfer.ID).Scan(&pending))
		require.True(t, pending)
	})
}

func checkWatermarkExist(t *testing.T, mark dblog.WatermarkType, srcConn *pgxpool.Pool, expectedExist bool) {
	var hasWatermark bool
	err := srcConn.QueryRow(ctx, fmt.Sprintf("SELECT EXISTS (SELECT true FROM %s WHERE mark_type = ($1));", postgres_dblog.SignalTableName), mark).Scan(&hasWatermark)
	require.Equal(t, expectedExist, hasWatermark)
	require.NoError(t, err)
}

func checkAllWatermarks(t *testing.T, srcConn *pgxpool.Pool, expectedExist bool) {
	checkWatermarkExist(t, dblog.LowWatermarkType, srcConn, expectedExist)
	checkWatermarkExist(t, dblog.HighWatermarkType, srcConn, expectedExist)
	checkWatermarkExist(t, dblog.SuccessWatermarkType, srcConn, expectedExist)
}

func TestDBLogResumeAcrossTerminalWatermarks(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	const schema = "dblog_handoff_resume"
	source, target := Source, Target
	source.SlotID, source.KeeperSchema = schema, schema
	source.DBTables = []string{schema + ".accepted", schema + ".pending", schema + ".loading"}
	source.ExcludedTables = []string{schema + "." + postgres_dblog.SignalTableName}
	transfer := transferhelpers.WithLocalRuntime(
		transferhelpers.MakeTransfer(transferhelpers.GenerateTransferID(t.Name()), &source, &target, TransferType), 2, 1,
	)
	cp := delivery.NewFakeCPErrRepl()
	op := &model.TransferOperation{OperationID: transfer.ID + "/snapshot", TaskType: abstract.TaskType{Task: abstract.Activate{}}}
	newSink := newSnapshotAsyncSink(transfer, op, cp)
	provider := provider_postgres.New(logger.Log, testmetrics.EmptyRegistry(), cp, transfer, op).(*provider_postgres.Provider)
	src, dst := setupSnapshotDatabases(t, ctx, &source, &target, schema, `
				CREATE TABLE dblog_handoff_resume.accepted (id int PRIMARY KEY);
				CREATE TABLE dblog_handoff_resume.pending (id int PRIMARY KEY);
				CREATE TABLE dblog_handoff_resume.loading (id int PRIMARY KEY)`)
	_, err := provider.DBLogCreateSlotAndInit(ctx, provider_postgres.NewTracker(transfer.ID, cp))
	require.NoError(t, err)
	require.NoError(t, postgres_dblog.WriteSnapshotState(cp, transfer.ID, postgres_dblog.SnapshotState{OperationID: op.OperationID}))
	defer func() {
		_, err := src.Exec(context.Background(), "SELECT pg_drop_replication_slot($1)", source.SlotID)
		require.NoError(t, err)
	}()
	// Stand in for a canonical slot restored at an older position by pg_tm_aux.
	const restoredSlot = schema + "_restored"
	_, err = src.Exec(ctx, "SELECT pg_create_logical_replication_slot($1, 'wal2json')", restoredSlot)
	require.NoError(t, err)
	defer func() {
		_, err := src.Exec(context.Background(), "SELECT pg_drop_replication_slot($1)", restoredSlot)
		require.NoError(t, err)
	}()
	rawStorage, err := provider.Storage()
	require.NoError(t, err)
	snapshot := rawStorage.(*provider_postgres.DBLogSnapshotStorage)
	defer snapshot.Close()

	var parts []*abstract.OperationTablePart
	for _, name := range []string{"accepted", "pending", "loading"} {
		descriptions, err := snapshot.ShardTable(ctx, abstract.TableDescription{Schema: schema, Name: name})
		require.NoError(t, err)
		require.Len(t, descriptions, 1)
		parts = append(parts, abstract.NewOperationTablePartFromDescription(op.OperationID, &descriptions[0]))
	}
	require.NoError(t, cp.CreateOperationTablesParts(op.OperationID, parts))
	sink, err := newSink()
	require.NoError(t, err)
	defer func() { require.NoError(t, sink.Close()) }()
	push := abstract.PusherFromAsyncSink(sink)
	require.NoError(t, snapshot.LoadTable(ctx, *parts[0].ToTableDescription(), push))
	// The main reader had already acknowledged the first part's terminal marker.
	_, err = src.Exec(ctx, "SELECT count(*) FROM pg_logical_slot_get_changes($1, NULL, NULL)", source.SlotID)
	require.NoError(t, err)
	_, err = src.Exec(ctx, "INSERT INTO dblog_handoff_resume.accepted VALUES (3)")
	require.NoError(t, err)

	// A failed attempt emitted an earlier T. Both rows belong to the successful
	// secondary's snapshot, even though the canonical slot still contains them.
	pending := *parts[1].ToTableDescription()
	part, err := postgres_dblog.DecodePart(pending)
	require.NoError(t, err)
	signal := postgres_dblog.NewPartSignalTable(src, logger.Log, transfer.ID+"/"+part.ID, schema)
	_, err = src.Exec(ctx, "INSERT INTO dblog_handoff_resume.pending VALUES (1)")
	require.NoError(t, err)
	_, err = signal.CreateWatermark(ctx, part.Table, dblog.TerminalHighWatermarkType, nil)
	require.NoError(t, err)
	_, err = src.Exec(ctx, "INSERT INTO dblog_handoff_resume.pending VALUES (2)")
	require.NoError(t, err)
	require.NoError(t, snapshot.LoadTable(ctx, pending, push))
	const keeperTableQuery = "SELECT to_regclass('dblog_handoff_resume.__consumer_keeper') IS NOT NULL"
	var keeperTableExists bool
	require.NoError(t, dst.QueryRow(ctx, keeperTableQuery).Scan(&keeperTableExists))
	require.False(t, keeperTableExists, "secondary readers must leave Keeper DDL to main")
	var ids []int32
	require.NoError(t, dst.QueryRow(ctx, "SELECT array_agg(id ORDER BY id) FROM dblog_handoff_resume.pending").Scan(&ids))
	require.Equal(t, []int32{1, 2}, ids)
	// Older secondaries stored the terminal LSN in C.
	_, err = signal.CreateWatermark(ctx, part.Table, "C", []string{"1"})
	require.NoError(t, err)
	_, err = src.Exec(ctx, "INSERT INTO dblog_handoff_resume.pending VALUES (3)")
	require.NoError(t, err)
	_, err = dst.Exec(ctx, `CREATE TABLE dblog_handoff_resume.writes (id int);
		CREATE FUNCTION dblog_handoff_resume.record_write() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN INSERT INTO dblog_handoff_resume.writes VALUES (NEW.id); RETURN NEW; END $$;
		CREATE TRIGGER record_write AFTER INSERT OR UPDATE ON dblog_handoff_resume.pending
			FOR EACH ROW EXECUTE PROCEDURE dblog_handoff_resume.record_write();
		ALTER TABLE dblog_handoff_resume.pending ENABLE ALWAYS TRIGGER record_write`)
	require.NoError(t, err)
	loading := *parts[2].ToTableDescription()
	loadingPart, err := postgres_dblog.DecodePart(loading)
	require.NoError(t, err)
	loadingSignal := postgres_dblog.NewPartSignalTable(src, logger.Log, transfer.ID+"/"+loadingPart.ID, schema)
	_, err = loadingSignal.CreateWatermark(ctx, loadingPart.Table, dblog.TerminalHighWatermarkType, nil)
	require.NoError(t, err)
	_, err = src.Exec(ctx, "INSERT INTO dblog_handoff_resume.accepted VALUES (5)")
	require.NoError(t, err)
	require.NoError(t, snapshot.StartMainRead(ctx, nil, parts, newSink))
	// Main has delivered the WAL before the loading part's T. WAL after T
	// must wait for C, even when the row belongs to a completed part.
	require.Eventually(t, func() bool {
		var found bool
		err := dst.QueryRow(ctx, "SELECT EXISTS (SELECT FROM dblog_handoff_resume.writes WHERE id = 3)").Scan(&found)
		return err == nil && found
	}, 30*time.Second, 100*time.Millisecond)
	require.NoError(t, dst.QueryRow(ctx, keeperTableQuery).Scan(&keeperTableExists))
	require.True(t, keeperTableExists, "main must apply Keeper DDL before delivering WAL")
	require.Never(t, func() bool {
		var found bool
		assert.NoError(t, dst.QueryRow(ctx, "SELECT EXISTS (SELECT FROM dblog_handoff_resume.accepted WHERE id = 5)").Scan(&found))
		return found
	}, time.Second, 100*time.Millisecond)
	require.NoError(t, snapshot.LoadTable(ctx, loading, push))
	var partKeeperRowExists bool
	require.NoError(t, src.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM dblog_handoff_resume.__consumer_keeper WHERE consumer = $1)",
		postgres_dblog.PartSlotName(loadingPart)).Scan(&partKeeperRowExists))
	require.False(t, partKeeperRowExists, "a completed part must release its keeper row")
	for _, task := range parts {
		task.Completed = true
	}
	require.NoError(t, cp.UpdateOperationTablesParts(op.OperationID, parts))
	// This transaction commits after the reader has finished the snapshot window.
	lateTx, err := src.Begin(ctx)
	require.NoError(t, err)
	defer lateTx.Rollback(context.Background())
	_, err = lateTx.Exec(ctx, "INSERT INTO dblog_handoff_resume.pending VALUES (4)")
	require.NoError(t, err)
	require.NoError(t, snapshot.EndSnapshot(ctx))

	const writtenIDsQuery = "SELECT array_agg(DISTINCT id ORDER BY id) FROM dblog_handoff_resume.writes"
	require.NoError(t, dst.QueryRow(ctx, writtenIDsQuery).Scan(&ids))
	require.Equal(t, []int32{1, 2, 3}, ids)
	require.NoError(t, dst.QueryRow(ctx, "SELECT array_agg(id ORDER BY id) FROM dblog_handoff_resume.accepted").Scan(&ids))
	require.Contains(t, ids, int32(3))
	require.NoError(t, lateTx.Commit(ctx))
	_, err = dst.Exec(ctx, "TRUNCATE dblog_handoff_resume.writes")
	require.NoError(t, err)
	// A completed snapshot can start ordinary CDC.
	require.NoError(t, cp.SetTransferState(transfer.ID, map[string]*coordinator.TransferStateData{
		"postgres_dblog_snapshot": {Generic: map[string]any{"OperationID": op.OperationID, "Completed": true}},
	}))
	restoredSource := source
	restoredSource.SlotID = restoredSlot
	restoredTransfer := *transfer
	restoredTransfer.Src = &restoredSource
	repl := provider_postgres.New(logger.Log, testmetrics.EmptyRegistry(), cp, &restoredTransfer, nil).(*provider_postgres.Provider)
	reader, err := repl.Source(nil)
	require.NoError(t, err)
	cdcSink, err := newSink()
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- reader.Run(cdcSink) }()
	defer func() {
		reader.Stop()
		require.NoError(t, <-done)
	}()
	require.Eventually(t, func() bool {
		var found bool
		err := dst.QueryRow(ctx, "SELECT EXISTS (SELECT FROM dblog_handoff_resume.pending WHERE id = 4)").Scan(&found)
		return err == nil && found
	}, 30*time.Second, 100*time.Millisecond)
	require.NoError(t, dst.QueryRow(ctx, writtenIDsQuery).Scan(&ids))
	require.Equal(t, []int32{1, 2, 3, 4}, ids, "CDC replays the restored slot")
	require.NoError(t, dst.QueryRow(ctx, "SELECT array_agg(id ORDER BY id) FROM dblog_handoff_resume.pending").Scan(&ids))
	require.Equal(t, []int32{1, 2, 3, 4}, ids)
	require.NoError(t, dst.QueryRow(ctx, "SELECT array_agg(id ORDER BY id) FROM dblog_handoff_resume.accepted").Scan(&ids))
	require.Equal(t, []int32{3, 5}, ids)
}
