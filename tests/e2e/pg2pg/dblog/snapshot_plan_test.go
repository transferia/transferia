package dblog

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v4"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/dblog"
	"github.com/transferia/transferia/pkg/providers"
	"github.com/transferia/transferia/pkg/providers/postgres"
	postgres_dblog "github.com/transferia/transferia/pkg/providers/postgres/dblog"
	"github.com/transferia/transferia/pkg/worker/tasks"
	"github.com/transferia/transferia/tests/helpers/delivery"
	"github.com/transferia/transferia/tests/helpers/testmetrics"
	transferhelpers "github.com/transferia/transferia/tests/helpers/transfer"
)

func TestDBLogMainReaderErrorWhileWaitingForWorkers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	const schema = "dblog_main_error"
	source, target := Source, Target
	source.SlotID, source.KeeperSchema = schema, schema
	source.DBTables = []string{schema + ".events"}
	source.UsePolling = true
	source.PreSteps, source.PostSteps = &postgres.PgDumpSteps{}, &postgres.PgDumpSteps{}
	transfer := transferhelpers.WithLocalRuntime(
		transferhelpers.MakeTransfer(transferhelpers.GenerateTransferID(t.Name()), &source, &target, abstract.TransferTypeSnapshotOnly), 2, 1,
	)
	cp := delivery.NewFakeCPErrRepl()
	task := &model.TransferOperation{OperationID: transfer.ID, TaskType: abstract.TaskType{Task: abstract.Activate{}}}
	src, _ := setupSnapshotDatabases(t, ctx, &source, &target, schema, "CREATE TABLE dblog_main_error.events (id int PRIMARY KEY)")
	t.Cleanup(func() {
		_, err := src.Exec(context.Background(), "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1", source.SlotID)
		require.NoError(t, err)
	})
	done := make(chan struct{})
	var activationErr error
	go func() {
		defer close(done)
		activationErr = tasks.ActivateDelivery(ctx, task, cp, *transfer, testmetrics.EmptyRegistry())
	}()
	defer func() {
		cancel()
		<-done
	}()

	require.Eventually(t, func() bool {
		workers, err := cp.GetOperationWorkers(task.OperationID)
		return err == nil && len(workers) == 2
	}, 30*time.Second, 100*time.Millisecond)
	parts, err := cp.GetOperationTablesParts(task.OperationID)
	require.NoError(t, err)
	require.Len(t, parts, 1)
	part, err := postgres_dblog.DecodePart(*parts[0].ToTableDescription())
	require.NoError(t, err)

	// The last handoff revalidates the source while the worker rows are still pending.
	_, err = src.Exec(ctx, "CREATE TABLE dblog_main_error.child () INHERITS (dblog_main_error.events)")
	require.NoError(t, err)
	signal := postgres_dblog.NewPartSignalTable(src, logger.Log, transfer.ID+"/"+part.ID, schema)
	for _, mark := range []dblog.WatermarkType{dblog.TerminalHighWatermarkType, dblog.PartCompleteWatermarkType} {
		_, err := signal.CreateWatermark(ctx, part.Table, mark, nil)
		require.NoError(t, err)
	}
	<-done
	require.ErrorIs(t, activationErr, context.Canceled)
	var slotExists bool
	require.NoError(t, src.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)", source.SlotID).Scan(&slotExists))
	require.False(t, slotExists, "a fatal reader error drops the canonical slot")
}

func TestDBLogPartSlotCleanupWithoutKeeperTable(t *testing.T) {
	ctx := t.Context()
	conn, err := postgres.MakeConnPoolFromSrc(&Source, logger.Log)
	require.NoError(t, err)
	defer conn.Close()

	part := postgres_dblog.Part{ID: "cleanup_without_keeper"}
	slot := postgres_dblog.PartSlotName(part)
	_, err = conn.Exec(ctx, "SELECT pg_create_logical_replication_slot($1, 'wal2json')", slot)
	require.NoError(t, err)
	defer conn.Exec(context.Background(), "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1", slot)

	require.NoError(t, postgres_dblog.DropCompletedPartSlot(ctx, conn, "missing_keeper_schema", part, logger.Log))
	var exists bool
	require.NoError(t, conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)", slot).Scan(&exists))
	require.False(t, exists)
}

// FinishOperation clears the worker rows in the control plane. The in-memory coordinator
// keeps them, so each activation exposes its workers only after main registers them.
type activationAttemptCoordinator struct {
	coordinator.Coordinator
	workersRegistered atomic.Bool
}

func (a *activationAttemptCoordinator) GetOperationWorkers(operationID string) ([]*model.OperationWorker, error) {
	if !a.workersRegistered.Load() {
		return nil, nil
	}
	return a.Coordinator.GetOperationWorkers(operationID)
}

func (a *activationAttemptCoordinator) CreateOperationWorkers(operationID string, count int) error {
	if err := a.Coordinator.CreateOperationWorkers(operationID, count); err != nil {
		return err
	}
	a.workersRegistered.Store(true)
	return nil
}

func TestDBLogRecurringSnapshot(t *testing.T) {
	ctx := t.Context()
	source, target := Source, Target
	source.SlotID = ""
	source.KeeperSchema = "recurring_dblog"
	source.DBTables = []string{"recurring_dblog.events"}
	source.PreSteps, source.PostSteps = &postgres.PgDumpSteps{}, &postgres.PgDumpSteps{}
	target.Cleanup = model.Truncate
	transfer := transferhelpers.WithLocalRuntime(
		transferhelpers.MakeTransfer(transferhelpers.GenerateTransferID(t.Name()), &source, &target, abstract.TransferTypeSnapshotOnly), 2, 1,
	)
	transfer.RegularSnapshot = &abstract.RegularSnapshot{Enabled: true}
	cp := delivery.NewFakeCPErrRepl()

	src, dst := setupSnapshotDatabases(t, ctx, &source, &target, source.KeeperSchema, `CREATE TABLE recurring_dblog.events (id int PRIMARY KEY, version int)`)
	for _, step := range []struct {
		operationID                string
		sourceVersion, wantVersion int
	}{
		{"first", 1, 1},
		{"first", 2, 1}, // A retry keeps the completed snapshot.
		{"second", 3, 3},
	} {
		_, err := src.Exec(ctx, `INSERT INTO recurring_dblog.events VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET version = EXCLUDED.version`, step.sourceVersion)
		require.NoError(t, err)
		task := &model.TransferOperation{OperationID: step.operationID, TaskType: abstract.TaskType{Task: abstract.Activate{}}}
		attemptCP := &activationAttemptCoordinator{Coordinator: cp}
		_, err = delivery.ActivateShardedWithCP(ctx, attemptCP, task, transfer, testmetrics.EmptyRegistry())
		require.NoError(t, err)
		var version int
		require.NoError(t, dst.QueryRow(ctx, "SELECT version FROM recurring_dblog.events WHERE id = 1").Scan(&version))
		require.Equal(t, step.wantVersion, version, "operation %s", step.operationID)
		if step.sourceVersion == 1 {
			// Simulate a completed state written before completion operation IDs were recorded.
			require.NoError(t, postgres_dblog.WriteSnapshotState(cp, transfer.ID, postgres_dblog.SnapshotState{OperationID: step.operationID, Completed: true}))
		}
	}
	parts, err := cp.GetOperationTablesParts("second")
	require.NoError(t, err)
	require.Len(t, parts, 1)
	require.Equal(t, uint64(1), parts[0].CompletedRows)
	require.Positive(t, parts[0].ReadBytes)
}

func TestDBLogRecurringSnapshotAfterResumingPlan(t *testing.T) {
	ctx := t.Context()
	const schema = "recurring_dblog_resume"
	source, target := Source, Target
	source.SlotID, source.KeeperSchema = schema, schema
	source.DBTables = []string{schema + ".events"}
	source.PreSteps, source.PostSteps = &postgres.PgDumpSteps{}, &postgres.PgDumpSteps{}
	target.Cleanup = model.Truncate
	transfer := transferhelpers.WithLocalRuntime(
		transferhelpers.MakeTransfer(transferhelpers.GenerateTransferID(t.Name()), &source, &target, abstract.TransferTypeSnapshotOnly), 2, 1,
	)
	transfer.RegularSnapshot = &abstract.RegularSnapshot{Enabled: true}
	cp := delivery.NewFakeCPErrRepl()
	registry := testmetrics.EmptyRegistry()
	src, dst := setupSnapshotDatabases(t, ctx, &source, &target, schema, `CREATE TABLE recurring_dblog_resume.events (id int PRIMARY KEY, version int)`)

	planningOperation := &model.TransferOperation{OperationID: "planned", TaskType: abstract.TaskType{Task: abstract.Activate{}}}
	provider := postgres.New(logger.Log, registry, cp, transfer, planningOperation).(*postgres.Provider)
	_, err := provider.DBLogCreateSlotAndInit(ctx, postgres.NewTracker(transfer.ID, cp))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := src.Exec(context.Background(), "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1", source.SlotID)
		require.NoError(t, err)
	})
	require.NoError(t, postgres_dblog.WriteSnapshotState(cp, transfer.ID, postgres_dblog.SnapshotState{OperationID: planningOperation.OperationID}))
	storage, err := provider.Storage()
	require.NoError(t, err)
	defer storage.Close()
	parts, err := storage.(*postgres.DBLogSnapshotStorage).ShardTable(ctx, abstract.TableDescription{Schema: schema, Name: "events"})
	require.NoError(t, err)
	require.Len(t, parts, 1)
	require.NoError(t, cp.CreateOperationTablesParts(planningOperation.OperationID, []*abstract.OperationTablePart{
		abstract.NewOperationTablePartFromDescription(planningOperation.OperationID, &parts[0]),
	}))

	for _, step := range []struct {
		operationID, wantPlanID    string
		sourceVersion, wantVersion int
	}{
		{"resumed", "planned", 1, 1},
		{"resumed", "planned", 2, 1},
		{"scheduled", "scheduled", 3, 3},
	} {
		_, err = src.Exec(ctx, `INSERT INTO recurring_dblog_resume.events VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET version = EXCLUDED.version`, step.sourceVersion)
		require.NoError(t, err)
		task := &model.TransferOperation{OperationID: step.operationID, TaskType: abstract.TaskType{Task: abstract.Activate{}}}
		_, err = delivery.ActivateShardedWithCP(ctx, &activationAttemptCoordinator{Coordinator: cp}, task, transfer, registry)
		require.NoError(t, err, "operation %s, source version %d", step.operationID, step.sourceVersion)
		state, err := postgres_dblog.ReadSnapshotState(cp, transfer.ID)
		require.NoError(t, err)
		require.True(t, state.Completed)
		require.Equal(t, step.wantPlanID, state.OperationID)
		require.Equal(t, step.operationID, state.CompletedByOperationID)
		var slotExists bool
		require.NoError(t, src.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)", source.SlotID).Scan(&slotExists))
		require.False(t, slotExists)
		var version int
		require.NoError(t, dst.QueryRow(ctx, "SELECT version FROM recurring_dblog_resume.events WHERE id = 1").Scan(&version))
		require.Equal(t, step.wantVersion, version, "operation %s", step.operationID)
		if step.sourceVersion == 1 {
			// Recreate the slot to model a failure after the completed state was saved.
			_, err = src.Exec(ctx, "SELECT pg_create_logical_replication_slot($1, 'wal2json')", source.SlotID)
			require.NoError(t, err)
		}
	}
}

func TestDBLogSnapshotOnlyResumesPartiallyCompletedPlan(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	const schema = "dblog_partial_resume"
	source, target := Source, Target
	source.SlotID, source.KeeperSchema = schema, schema
	source.DBTables = []string{schema + ".pending", schema + ".completed"}
	source.UsePolling, source.BatchSize = true, 1 // Keep the terminal marker and the next update in separate WAL windows.
	source.PreSteps, source.PostSteps = &postgres.PgDumpSteps{}, &postgres.PgDumpSteps{}
	transfer := transferhelpers.WithLocalRuntime(
		transferhelpers.MakeTransfer(transferhelpers.GenerateTransferID(t.Name()), &source, &target, abstract.TransferTypeSnapshotOnly), 2, 1,
	)
	cp := delivery.NewFakeCPErrRepl()
	task := &model.TransferOperation{OperationID: transfer.ID, TaskType: abstract.TaskType{Task: abstract.Activate{}}}
	provider := postgres.New(logger.Log, testmetrics.EmptyRegistry(), cp, transfer, task).(*postgres.Provider)
	src, dst := setupSnapshotDatabases(t, ctx, &source, &target, schema, `
		CREATE TABLE dblog_partial_resume.pending (id int PRIMARY KEY);
		CREATE TABLE dblog_partial_resume.completed (id int PRIMARY KEY, version int);`)
	_, err := src.Exec(ctx, "INSERT INTO dblog_partial_resume.completed VALUES (1, 0)")
	require.NoError(t, err)
	_, err = provider.DBLogCreateSlotAndInit(ctx, postgres.NewTracker(transfer.ID, cp))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := src.Exec(context.Background(), "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1", source.SlotID)
		require.NoError(t, err)
	})
	require.NoError(t, postgres_dblog.WriteSnapshotState(cp, transfer.ID, postgres_dblog.SnapshotState{OperationID: task.OperationID}))
	rawStorage, err := provider.Storage()
	require.NoError(t, err)
	snapshot := rawStorage.(*postgres.DBLogSnapshotStorage)
	defer snapshot.Close()
	var parts []*abstract.OperationTablePart
	signals := make(map[string]*postgres_dblog.PartSignalTable)
	for _, name := range []string{"pending", "completed"} {
		descriptions, err := snapshot.ShardTable(ctx, abstract.TableDescription{Schema: schema, Name: name})
		require.NoError(t, err)
		require.Len(t, descriptions, 1)
		part, err := postgres_dblog.DecodePart(descriptions[0])
		require.NoError(t, err)
		signals[name] = postgres_dblog.NewPartSignalTable(src, logger.Log, transfer.ID+"/"+part.ID, schema)
		parts = append(parts, abstract.NewOperationTablePartFromDescription(task.OperationID, &descriptions[0]))
	}
	require.NoError(t, cp.CreateOperationTablesParts(task.OperationID, parts))
	pendingTable, completedTable := *parts[0].ToTableID(), *parts[1].ToTableID()
	_, err = src.Exec(ctx, "UPDATE dblog_partial_resume.completed SET version = 1 WHERE id = 1")
	require.NoError(t, err)
	_, err = signals["pending"].CreateWatermark(ctx, pendingTable, dblog.TerminalHighWatermarkType, nil)
	require.NoError(t, err)
	_, err = src.Exec(ctx, "UPDATE dblog_partial_resume.completed SET version = 2 WHERE id = 1")
	require.NoError(t, err)
	// Restore the state left by a secondary that delivered its rows and committed C.
	_, err = signals["completed"].CreateWatermark(ctx, completedTable, dblog.TerminalHighWatermarkType, nil)
	require.NoError(t, err)
	_, err = dst.Exec(ctx, "INSERT INTO dblog_partial_resume.completed VALUES (1, 2)")
	require.NoError(t, err)
	_, err = signals["completed"].CreateWatermark(ctx, completedTable, dblog.PartCompleteWatermarkType, nil)
	require.NoError(t, err)

	tables, err := snapshot.TableList(nil)
	require.NoError(t, err)
	const slotExistsQuery = "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)"
	// The loader can return success after logging a reader error during finalization.
	require.ErrorContains(t, provider.Activate(ctx, task, tables, providers.NopActivateCallback), "DBLog snapshot did not complete WAL replay")
	var slotExists bool
	require.NoError(t, src.QueryRow(ctx, slotExistsQuery, source.SlotID).Scan(&slotExists))
	require.True(t, slotExists)

	callbacks := providers.NopActivateCallback
	callbacks.Upload = func(abstract.TableMap) error {
		require.NoError(t, snapshot.StartMainRead(ctx, nil, parts, newSnapshotAsyncSink(transfer, task, cp)))
		_, err := signals["pending"].CreateWatermark(ctx, pendingTable, dblog.PartCompleteWatermarkType, nil)
		require.NoError(t, err)
		return snapshot.EndSnapshot(ctx)
	}
	require.NoError(t, provider.Activate(ctx, task, tables, callbacks))
	require.NoError(t, src.QueryRow(ctx, slotExistsQuery, source.SlotID).Scan(&slotExists))
	require.False(t, slotExists)
	var version int
	require.NoError(t, dst.QueryRow(ctx, "SELECT version FROM dblog_partial_resume.completed WHERE id = 1").Scan(&version))
	require.Equal(t, 2, version)
}

func TestShardedDBLogInitialCursor(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	const schema = "dblog_initial_cursor"
	source, target := Source, Target
	source.SlotID, source.KeeperSchema = schema, schema
	source.DBTables = []string{schema + ".events"}
	source.SnapshotDegreeOfParallelism = 2
	source.DesiredTableSize = 1
	source.PreSteps, source.PostSteps = &postgres.PgDumpSteps{}, &postgres.PgDumpSteps{}
	target.Cleanup = model.DisabledCleanup
	transfer := transferhelpers.WithLocalRuntime(
		transferhelpers.MakeTransfer(transferhelpers.GenerateTransferID(t.Name()), &source, &target, abstract.TransferTypeSnapshotOnly), 2, 1,
	)
	transfer.RegularSnapshot = &abstract.RegularSnapshot{
		Enabled: true,
		Incremental: []abstract.IncrementalTable{
			{Namespace: schema, Name: "events", CursorField: "seq", InitialState: "10"},
		},
	}
	cp := delivery.NewFakeCPErrRepl()
	src, dst := setupSnapshotDatabases(t, ctx, &source, &target, schema, `CREATE TABLE dblog_initial_cursor.events (id int PRIMARY KEY, seq int)`)
	_, err := src.Exec(ctx, `INSERT INTO dblog_initial_cursor.events VALUES (1, 11), (2, 10), (3, 9), (4, 9), (5, 10), (6, 12)`)
	require.NoError(t, err)

	_, err = delivery.ActivateShardedWithCP(ctx, cp, nil, transfer, testmetrics.EmptyRegistry())
	require.NoError(t, err)
	parts, err := cp.GetOperationTablesParts(transfer.ID)
	require.NoError(t, err)
	require.Len(t, parts, 2)

	var ids []int32
	require.NoError(t, dst.QueryRow(ctx, `SELECT array_agg(id ORDER BY id) FROM dblog_initial_cursor.events`).Scan(&ids))
	require.Equal(t, []int32{1, 6}, ids)
	state, err := cp.GetTransferStateByKeys(transfer.ID, []string{tasks.TablesFilterStateKey})
	require.NoError(t, err)
	require.NotContains(t, state, tasks.TablesFilterStateKey)
}

func TestDBLogSnapshotRequiresOperationID(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	source, target := Source, Target
	source.SlotID = ""
	source.KeeperSchema = "dblog_without_operation_id"
	source.DBTables = []string{"dblog_without_operation_id.events"}
	source.PreSteps, source.PostSteps = &postgres.PgDumpSteps{}, &postgres.PgDumpSteps{}
	target.Cleanup = model.Truncate
	transfer := transferhelpers.WithLocalRuntime(
		transferhelpers.MakeTransfer(transferhelpers.GenerateTransferID(t.Name()), &source, &target, abstract.TransferTypeSnapshotOnly), 2, 1,
	)
	cp := delivery.NewFakeCPErrRepl()
	src, dst := setupSnapshotDatabases(t, ctx, &source, &target, source.KeeperSchema, `CREATE TABLE dblog_without_operation_id.events (id int PRIMARY KEY)`)
	_, err := dst.Exec(ctx, `INSERT INTO dblog_without_operation_id.events VALUES (1)`)
	require.NoError(t, err)

	for _, task := range []*model.TransferOperation{nil, {}} {
		err := tasks.ActivateDelivery(ctx, task, cp, *transfer, testmetrics.EmptyRegistry())
		require.ErrorContains(t, err, "DBLog snapshot requires a transfer operation with a non-empty ID")
	}
	state, err := postgres_dblog.ReadSnapshotState(cp, transfer.ID)
	require.NoError(t, err)
	require.Empty(t, state)

	var slotExists bool
	require.NoError(t, src.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)`, transfer.ID).Scan(&slotExists))
	require.False(t, slotExists)

	// A change in worker count must not discard the ownership of a saved snapshot.
	require.NoError(t, postgres_dblog.WriteSnapshotState(cp, transfer.ID, postgres_dblog.SnapshotState{OperationID: "sharded"}))
	transferhelpers.WithLocalRuntime(transfer, 1, 1)
	err = tasks.ActivateDelivery(ctx, &model.TransferOperation{OperationID: "sharded"}, cp, *transfer, testmetrics.EmptyRegistry())
	require.ErrorContains(t, err, "at least 2 snapshot workers")
	require.True(t, abstract.IsFatal(err))

	var id int
	require.NoError(t, dst.QueryRow(ctx, `SELECT id FROM dblog_without_operation_id.events`).Scan(&id))
	require.Equal(t, 1, id)
}

func TestDBLogKeyOrderMatchesPostgres(t *testing.T) {
	ctx := t.Context()
	source := Source
	source.SnapshotDegreeOfParallelism, source.DesiredTableSize = 3, 1
	storage, err := postgres.NewStorage(source.ToStorageParams(nil))
	require.NoError(t, err)
	defer storage.Close()

	_, err = storage.Conn.Exec(ctx, `
		CREATE SCHEMA dblog_order;
		CREATE TABLE dblog_order.events (
			label text COLLATE "POSIX", code char(4) COLLATE "C", weight float8, amount numeric,
			PRIMARY KEY (amount, weight, code, label)
		);
		CREATE VIEW dblog_order.samples AS SELECT n, amount::numeric, weight::float8,
			code::bpchar COLLATE "C" AS code, label COLLATE "POSIX" AS label
		FROM (VALUES
			(0, '1.00', '-0', 'a ', 'z'), (1, '1', '0', 'a', 'z'),
			(2, '1', '0', 'a', 'å'), (3, '1', '0', 'b', 'a'),
			(4, '1', 'Infinity', 'a', 'z'), (5, '1.0', 'NaN', 'a', 'z'),
			(6, '1', 'NaN', 'a ', 'z'), (7, '2', '-Infinity', 'a', 'a'),
			(8, 'NaN', '0', 'a', 'a'), (9, '1e-1000', '0', 'a', 'a'), (10, '1e1000', '0', 'a', 'a'),
			(11, CASE WHEN current_setting('server_version_num')::int >= 140000 THEN '-Infinity' ELSE '-1e1001' END, '0', 'a', 'a'),
			(12, CASE WHEN current_setting('server_version_num')::int >= 140000 THEN 'Infinity' ELSE '1e1001' END, '0', 'a', 'a')
		) AS sample(n, amount, weight, code, label);
		INSERT INTO dblog_order.events SELECT label, code, weight, amount FROM dblog_order.samples ON CONFLICT DO NOTHING;
		ANALYZE dblog_order.events;`)
	require.NoError(t, err)
	defer func() {
		_, err := storage.Conn.Exec(ctx, "DROP SCHEMA dblog_order CASCADE")
		require.NoError(t, err)
	}()
	table := abstract.TableDescription{Schema: "dblog_order", Name: "events"}
	planner := postgres.NewDBLogPlanner(storage, &source)
	parts, err := planner.BuildTableParts(ctx, table, "key-order")
	require.NoError(t, err)
	require.Len(t, parts, 3)
	var savedParts []postgres_dblog.Part
	for _, description := range parts {
		part, err := postgres_dblog.DecodePart(description)
		require.NoError(t, err)
		savedParts = append(savedParts, part)
	}
	require.NoError(t, planner.ValidateParts(ctx, savedParts))
	conflictingPart := savedParts[0]
	require.ErrorContains(t, planner.ValidateParts(ctx, append(savedParts, conflictingPart)), "duplicate DBLog part")

	t.Run("mixed plan retains text routing on WAL connections", func(t *testing.T) {
		config := storage.Conn.Config().ConnConfig
		config.RuntimeParams["client_encoding"] = "LATIN1"
		ranged := savedParts[0]
		fallback := ranged
		fallback.Mode = postgres_dblog.TableModeUnsharded
		for _, tc := range []struct {
			name        string
			parts       []postgres_dblog.Part
			requireUTF8 bool
		}{
			{"range then fallback", []postgres_dblog.Part{ranged, fallback}, true},
			{"fallback then range", []postgres_dblog.Part{fallback, ranged}, true},
			{"fallback only", []postgres_dblog.Part{fallback}, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				readerConfig := postgres_dblog.ReaderConnectionConfig(config, postgres_dblog.RoutingRequiresUTF8(tc.parts...))
				conn, err := pgx.ConnectConfig(t.Context(), readerConfig)
				if conn != nil {
					defer conn.Close(t.Context())
				}
				if tc.requireUTF8 {
					require.ErrorContains(t, err, "text routing requires UTF8")
				} else {
					require.NoError(t, err)
					require.Equal(t, "LATIN1", conn.PgConn().ParameterStatus("client_encoding"))
				}
			})
		}
	})

	first := savedParts[0]
	var columnNames []string
	for _, column := range first.PrimaryKey {
		columnNames = append(columnNames, column.Schema.ColumnName)
	}
	require.Equal(t, []string{"amount", "weight", "code", "label"}, columnNames)
	order, err := postgres_dblog.NewLocalKeyOrder(first.PrimaryKey)
	require.NoError(t, err)
	rows, err := storage.Conn.Query(ctx, "SELECT amount::text, weight, code, label FROM dblog_order.samples ORDER BY n")
	require.NoError(t, err)
	defer rows.Close()
	var keys [][]any
	for rows.Next() {
		var amount, code, label string
		var weight float64
		require.NoError(t, rows.Scan(&amount, &weight, &code, &label))
		keys = append(keys, []any{amount, weight, code, label})
	}
	require.NoError(t, rows.Err())
	rows, err = storage.Conn.Query(ctx, `WITH keys AS (
		SELECT n, ROW(amount, weight, code, label) AS pk FROM dblog_order.samples
	) SELECT a.n, b.n, (a.pk > b.pk)::int - (a.pk < b.pk)::int, a.pk = b.pk FROM keys a CROSS JOIN keys b`)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var leftIndex, rightIndex, wantOrder int
		var wantEqual bool
		require.NoError(t, rows.Scan(&leftIndex, &rightIndex, &wantOrder, &wantEqual))
		sign, err := order.Compare(keys[leftIndex], keys[rightIndex])
		require.NoError(t, err)
		require.Equal(t, wantOrder, sign, "compare samples %d and %d", leftIndex, rightIndex)
		leftID, err := order.KeyID(keys[leftIndex])
		require.NoError(t, err)
		rightID, err := order.KeyID(keys[rightIndex])
		require.NoError(t, err)
		require.Equal(t, wantEqual, leftID == rightID, "key IDs of samples %d and %d", leftIndex, rightIndex)
	}
	require.NoError(t, rows.Err())

	for _, part := range savedParts {
		router, err := postgres_dblog.NewPartRouter(part)
		require.NoError(t, err)
		predicate, err := part.Predicate()
		require.NoError(t, err)
		rows, err := storage.Conn.Query(ctx, "SELECT n, "+string(predicate)+" FROM dblog_order.samples")
		require.NoError(t, err)
		defer rows.Close()
		for rows.Next() {
			var sampleIndex int
			var wantInRange bool
			require.NoError(t, rows.Scan(&sampleIndex, &wantInRange))
			contains, err := router.Contains(keys[sampleIndex])
			require.NoError(t, err)
			require.Equal(t, wantInRange, contains, "sample %d in part %s", sampleIndex, part.ID)
		}
		require.NoError(t, rows.Err())
	}
}
