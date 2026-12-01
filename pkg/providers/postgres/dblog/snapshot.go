package dblog

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"strings"

	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/worker/tasks/table_part_provider/shared_memory"
	"go.ytsaurus.tech/library/go/core/log"
)

// SnapshotBackend supplies the endpoint resources used by the snapshot workers.
type SnapshotBackend interface {
	abstract.Storage
	OpenSnapshotReader(ctx context.Context, tables []string, requireUTF8 bool) (abstract.Source, error)
	LoadSnapshotPart(context.Context, Part, abstract.TableDescription, abstract.Pusher) error
}

type Snapshot struct {
	backend        SnapshotBackend
	planner        *Planner
	keeperSchema   string
	operationID    string
	transfer       *model.Transfer
	cp             coordinator.Coordinator
	logger         log.Logger
	restoredTasks  []*abstract.OperationTablePart
	restoredShards map[abstract.TableID][]abstract.TableDescription
	stopMainReader func()
	mainReaderDone chan struct{}
	mainReaderErr  error
}

func NewSnapshot(
	backend SnapshotBackend,
	planner *Planner,
	keeperSchema,
	operationID string,
	transfer *model.Transfer,
	cp coordinator.Coordinator,
	logger log.Logger,
) *Snapshot {
	return &Snapshot{
		backend:        backend,
		planner:        planner,
		keeperSchema:   keeperSchema,
		operationID:    operationID,
		transfer:       transfer,
		cp:             cp,
		logger:         logger,
		restoredTasks:  nil,
		restoredShards: nil,
		stopMainReader: nil,
		mainReaderDone: nil,
		mainReaderErr:  nil,
	}
}

func (s *Snapshot) BeginSnapshot(ctx context.Context, tables ...abstract.TableDescription) error {
	if err := ctx.Err(); err != nil {
		return xerrors.Errorf("begin DBLog snapshot: %w", err)
	}
	state, err := ReadSnapshotState(s.cp, s.transfer.ID)
	if err != nil {
		return xerrors.Errorf("restore DBLog snapshot plan: %w", err)
	}
	if state.OperationID == "" {
		return xerrors.Errorf("DBLog snapshot operation is not initialized")
	}
	currentOperationID := s.operationID
	tasks, err := s.cp.GetOperationTablesParts(currentOperationID)
	if err != nil {
		return xerrors.Errorf("read current DBLog tasks: %w", err)
	}
	rebind := len(tasks) == 0 && currentOperationID != state.OperationID
	if rebind {
		tasks, err = s.cp.GetOperationTablesParts(state.OperationID)
		if err != nil {
			return xerrors.Errorf("read saved DBLog plan: %w", err)
		}
	}
	if len(tasks) == 0 {
		s.restoredTasks = nil
		s.restoredShards = nil
		if state.Completed {
			return xerrors.Errorf("completed DBLog snapshot has no saved plan")
		}
		signalTable := pgx.Identifier{s.keeperSchema, SignalTableName}.Sanitize()
		query := "SELECT EXISTS (SELECT 1 FROM " + signalTable + " WHERE left(transfer_id, length($1)) = $1 AND mark_type = 'R')"
		var hasStartedParts bool
		if err := s.planner.Conn.QueryRow(ctx, query, s.transfer.ID+"/").Scan(&hasStartedParts); err != nil {
			return xerrors.Errorf("check for started DBLog parts: %w", err)
		}
		if hasStartedParts {
			return xerrors.Errorf("DBLog snapshot has started parts but its saved plan is missing")
		}
		if currentOperationID == state.OperationID {
			return nil
		}
		state.OperationID = currentOperationID
		if err := WriteSnapshotState(s.cp, s.transfer.ID, state); err != nil {
			return xerrors.Errorf("rebind DBLog snapshot plan to current operation: %w", err)
		}
		return nil
	}

	shards := make(map[abstract.TableID][]abstract.TableDescription, len(tables))
	for _, table := range tables {
		if table.Filter != "" || table.Offset != 0 {
			return xerrors.Errorf("DBLog saved plan cannot resume with an original filter or offset: %s", table.Fqtn())
		}
		shards[table.ID()] = nil
	}
	// The splitter assigns PartIndex by position. The coordinator can return parts in ETA order.
	tasksByPartIndex := slices.SortedFunc(slices.Values(tasks), func(a, b *abstract.OperationTablePart) int {
		return cmp.Compare(a.PartIndex, b.PartIndex)
	})
	for _, task := range tasksByPartIndex {
		table := *task.ToTableID()
		if _, ok := shards[table]; !ok {
			return xerrors.Errorf("DBLog saved table is no longer selected: %s", table.Fqtn())
		}
		shards[table] = append(shards[table], *task.ToTableDescription())
	}
	for table, parts := range shards {
		if len(parts) == 0 {
			return xerrors.Errorf("selected table is absent from saved DBLog plan: %s", table.Fqtn())
		}
	}
	if rebind {
		if err := s.rebindTableParts(ctx, state, tasks); err != nil {
			return xerrors.Errorf("rebind DBLog table parts: %w", err)
		}
	}
	s.restoredTasks = tasks
	s.restoredShards = shards
	return nil
}

func (s *Snapshot) rebindTableParts(ctx context.Context, state SnapshotState, tasks []*abstract.OperationTablePart) error {
	signals := NewPartSignalTable(s.planner.Conn, s.logger, s.transfer.ID, s.keeperSchema)
	for i, savedTask := range tasks {
		part, err := DecodePart(*savedTask.ToTableDescription())
		if err != nil {
			return xerrors.Errorf("decode saved DBLog part: %w", err)
		}
		if part.OperationID != state.OperationID {
			return xerrors.Errorf("saved DBLog part belongs to a different snapshot plan")
		}
		completed, err := signals.ForPart(s.transfer.ID+"/"+part.ID).IsComplete(ctx, part.Table)
		if err != nil {
			return xerrors.Errorf("read DBLog completion: %w", err)
		}
		if completed {
			if err := DropCompletedPartSlot(ctx, s.planner.Conn, s.keeperSchema, part, s.logger); err != nil {
				return xerrors.Errorf("restore completed DBLog part %s: %w", part.ID, err)
			}
		} else if state.Completed {
			return xerrors.Errorf("completed DBLog snapshot part %s has no completion marker", part.ID)
		}
		task := savedTask.Copy()
		task.OperationID = s.operationID
		task.WorkerIndex = nil
		task.Completed = completed
		tasks[i] = task
	}
	if err := s.cp.CreateOperationTablesParts(s.operationID, tasks); err != nil {
		return xerrors.Errorf("store restored DBLog tasks: %w", err)
	}
	return nil
}

type restoredPlanMemory struct {
	abstract.SharedMemory
}

// Store does nothing because the coordinator already owns the restored rows.
// Another store would append duplicates and clear their progress.
func (restoredPlanMemory) Store([]*abstract.OperationTablePart) error { return nil }

func (s *Snapshot) BuildSharedMemory(_ context.Context, _ any, workerType abstract.WorkerType, _ any) (abstract.SharedMemory, error) {
	if workerType == abstract.WorkerTypeSingleWorker {
		return shared_memory.NewLocal(s.operationID), nil
	}
	remote := shared_memory.NewRemote(s.cp, s.operationID, s.transfer.CurrentJobIndex())
	if workerType == abstract.WorkerTypeMain && s.restoredTasks != nil {
		return restoredPlanMemory{remote}, nil
	}
	return remote, nil
}

func (s *Snapshot) ShardingContext() ([]byte, error) {
	state, err := ReadSnapshotState(s.cp, s.transfer.ID)
	if err != nil {
		return nil, xerrors.Errorf("read DBLog sharding operation: %w", err)
	}
	if state.OperationID == "" {
		return nil, xerrors.Errorf("DBLog sharding operation is not initialized")
	}
	return json.Marshal(state.OperationID)
}

func (s *Snapshot) SetShardingContext(shardedState []byte) error {
	var operationID string
	if err := json.Unmarshal(shardedState, &operationID); err != nil {
		return xerrors.Errorf("decode DBLog sharding operation: %w", err)
	}
	state, err := ReadSnapshotState(s.cp, s.transfer.ID)
	if err != nil {
		return xerrors.Errorf("read DBLog sharding operation: %w", err)
	}
	if operationID == "" || operationID != state.OperationID {
		return xerrors.Errorf("DBLog sharding operation does not match saved state")
	}
	return nil
}

func (s *Snapshot) ShardTable(ctx context.Context, table abstract.TableDescription) ([]abstract.TableDescription, error) {
	if s.restoredShards != nil {
		parts, ok := s.restoredShards[table.ID()]
		if !ok {
			return nil, xerrors.Errorf("table is absent from saved DBLog plan: %s", table.Fqtn())
		}
		return parts, nil
	}
	state, err := ReadSnapshotState(s.cp, s.transfer.ID)
	if err != nil {
		return nil, xerrors.Errorf("read operation for DBLog sharding: %w", err)
	}
	return s.planner.BuildTableParts(ctx, table, state.OperationID)
}

func (s *Snapshot) LoadTable(ctx context.Context, table abstract.TableDescription, pusher abstract.Pusher) error {
	requested, err := DecodePart(table)
	if err != nil {
		return xerrors.Errorf("decode requested DBLog part: %w", err)
	}
	state, err := ReadSnapshotState(s.cp, s.transfer.ID)
	if err != nil {
		return xerrors.Errorf("read DBLog operation: %w", err)
	}
	if state.OperationID != requested.OperationID {
		return xerrors.Errorf("DBLog part belongs to a different operation")
	}
	// The coordinator assigns this descriptor from the persisted plan validated by main.
	return s.backend.LoadSnapshotPart(ctx, requested, table, pusher)
}

func PartSlotName(part Part) string {
	return "dblog_" + strings.ReplaceAll(part.ID, "-", "")
}

func DropCompletedPartSlot(ctx context.Context, conn *pgxpool.Pool, keeperSchema string, part Part, logger log.Logger) error {
	slot := PartSlotName(part)
	_, err := conn.Exec(ctx, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1", slot)
	if err != nil {
		return xerrors.Errorf("drop completed DBLog slot: %w", err)
	}
	removePartKeeperRow(ctx, conn, keeperSchema, slot, logger)
	return nil
}

func removePartKeeperRow(ctx context.Context, conn *pgxpool.Pool, keeperSchema, slot string, logger log.Logger) {
	keeperTable := pgx.Identifier{keeperSchema, abstract.TableConsumerKeeper}.Sanitize()
	if _, err := conn.Exec(ctx, "DELETE FROM "+keeperTable+" WHERE consumer = $1", slot); err != nil {
		logger.Warn("Could not remove DBLog part from keeper", log.String("slot", slot), log.Error(err))
	}
}
