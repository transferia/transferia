package postgres

import (
	"cmp"
	"context"
	"slices"

	"github.com/jackc/pgx/v4"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	postgres_dblog "github.com/transferia/transferia/pkg/providers/postgres/dblog"
	"github.com/transferia/transferia/pkg/stats"
)

var (
	_ abstract.Storage                = (*DBLogSnapshotStorage)(nil)
	_ abstract.SharedMemoryBuilder    = (*DBLogSnapshotStorage)(nil)
	_ abstract.ShardingStorage        = (*DBLogSnapshotStorage)(nil)
	_ abstract.ShardingContextStorage = (*DBLogSnapshotStorage)(nil)
	_ abstract.SnapshotableStorage    = (*DBLogSnapshotStorage)(nil)
	_ abstract.MainSnapshotReader     = (*DBLogSnapshotStorage)(nil)
)

// DBLogSnapshotStorage adds the DBLog snapshot lifecycle to the PostgreSQL storage.
type DBLogSnapshotStorage struct {
	dbLogTableStorage
	*postgres_dblog.Snapshot
}

// dbLogTableStorage exposes table metadata without the regular snapshot cursor lifecycle.
type dbLogTableStorage interface {
	abstract.Storage
	abstract.PartitionExpander
	abstract.SkippableStorage
}

// snapshotBackend opens the PostgreSQL source and part slots for a snapshot.
type snapshotBackend struct {
	*Storage
	provider *Provider
	src      *PgSource
}

func newDBLogSnapshotStorage(storage *Storage, p *Provider, src *PgSource) *DBLogSnapshotStorage {
	// Exclude service tables from the list used to build or restore the snapshot plan.
	storage.Config.TableFilter = abstract.IncludeableFunc(func(table abstract.TableID) bool {
		return !table.IsSystemTable() && src.Include(table)
	})

	backend := &snapshotBackend{
		Storage:  storage,
		provider: p,
		src:      src,
	}
	snapshot := postgres_dblog.NewSnapshot(
		backend,
		NewDBLogPlanner(storage, src),
		src.KeeperSchema,
		p.activationOperationID,
		p.transfer,
		p.cp,
		p.logger,
	)
	return &DBLogSnapshotStorage{dbLogTableStorage: storage, Snapshot: snapshot}
}

func (s *DBLogSnapshotStorage) Close() {
	s.Snapshot.Close()
}

func (s *DBLogSnapshotStorage) LoadTable(ctx context.Context, table abstract.TableDescription, pusher abstract.Pusher) error {
	return s.Snapshot.LoadTable(ctx, table, pusher)
}

func (s *DBLogSnapshotStorage) ShardTable(ctx context.Context, table abstract.TableDescription) ([]abstract.TableDescription, error) {
	return s.Snapshot.ShardTable(ctx, table)
}

func (s *DBLogSnapshotStorage) ShardingContext() ([]byte, error) {
	return s.Snapshot.ShardingContext()
}

func (s *DBLogSnapshotStorage) SetShardingContext(shardedState []byte) error {
	return s.Snapshot.SetShardingContext(shardedState)
}

func (s *snapshotBackend) newSnapshotWorker(src PgSource, requireUTF8, isForcedNotTrackedSlot bool) (abstract.Source, error) {
	src.CollapseInheritTables = false
	// The plan supplies exact table names. Endpoint exclusions must not hide the signal table.
	src.ExcludedTables = nil
	tables := append(slices.Clone(src.DBTables), postgres_dblog.SignalTableTableID(src.KeeperSchema).Fqtn())
	p := s.provider
	walConnOption := func(config *pgx.ConnConfig) *pgx.ConnConfig {
		return postgres_dblog.ReaderConnectionConfig(config, requireUTF8)
	}
	return newSourceWorker(&src, p.transfer.ID, &model.DataObjects{IncludeObjects: tables},
		p.logger, stats.NewSourceStats(p.registry), p.cp, true, isForcedNotTrackedSlot, walConnOption)
}

func (s *snapshotBackend) OpenSnapshotReader(ctx context.Context, tables []string, requireUTF8 bool) (abstract.Source, error) {
	source := *s.src
	source.DBTables = tables
	reader, err := s.newSnapshotWorker(source, requireUTF8, false)
	if err != nil {
		return nil, xerrors.Errorf("open DBLog main reader: %w", err)
	}
	context.AfterFunc(ctx, reader.Stop)
	return reader, nil
}

// WithDBLogSnapshotPart configures each physical connection used to scan the part.
func WithDBLogSnapshotPart(part postgres_dblog.Part) StorageOpt {
	return withConnectionConfigOption(postgres_dblog.SnapshotConnectionConfig(part))
}

func (s *snapshotBackend) LoadSnapshotPart(
	ctx context.Context,
	part postgres_dblog.Part,
	table abstract.TableDescription,
	pusher abstract.Pusher,
) error {
	p := s.provider
	params := s.src.ToStorageParams(p.transfer)
	params.CollapseInheritTables = false
	params.TableFilter = nil
	storage, err := NewStorage(params, WithMetrics(p.registry), WithTypeMapping(s.typeNameToOID), WithDBLogSnapshotPart(part))
	if err != nil {
		return xerrors.Errorf("open DBLog part storage: %w", err)
	}
	defer storage.Close()
	storage.IsHomo = s.src.IsHomo
	partScope := p.transfer.ID + "/" + part.ID
	signal := postgres_dblog.NewPartSignalTable(storage.Conn, p.logger, partScope, s.src.KeeperSchema)
	completed, err := signal.IsComplete(ctx, part.Table)
	if err != nil {
		return xerrors.Errorf("read DBLog completion: %w", err)
	}
	if completed {
		if err := postgres_dblog.DropCompletedPartSlot(ctx, storage.Conn, s.src.KeeperSchema, part, p.logger); err != nil {
			return xerrors.Errorf("resume completed DBLog part %s: %w", part.ID, err)
		}
		return nil
	}
	chunkReader, err := newDBLogChunkReader(ctx, storage, s.src, partScope)
	if err != nil {
		return xerrors.Errorf("open DBLog part chunk reader: %w", err)
	}
	defer chunkReader.closeReplica()
	partSource := *s.src
	partSource.DBTables = []string{part.Table.Fqtn()}
	partSource.SlotID = postgres_dblog.PartSlotName(part)
	slot := NewNotTrackedSlot(storage.Conn, p.logger, &partSource)
	exists, err := slot.Exist()
	if err != nil {
		return xerrors.Errorf("check DBLog part slot: %w", err)
	}
	ready, err := signal.CheckSlotReady(ctx, part.Table)
	if err != nil {
		return xerrors.Errorf("read DBLog slot readiness: %w", err)
	}
	if !exists {
		if ready {
			return abstract.NewFatalError(xerrors.Errorf("DBLog part slot %s is missing after snapshot started", partSource.SlotID))
		}
		if err := slot.Create(); err != nil {
			return xerrors.Errorf("create DBLog part slot: %w", err)
		}
	}
	if !ready {
		if err := signal.MarkSlotReady(ctx, part.Table); err != nil {
			return xerrors.Errorf("save DBLog slot readiness: %w", err)
		}
	}
	// The transfer's saved LSN belongs to the main slot.
	source, err := s.newSnapshotWorker(partSource, postgres_dblog.RoutingRequiresUTF8(part), true)
	if err != nil {
		return xerrors.Errorf("initialize DBLog part reader: %w", err)
	}
	defer source.Stop()
	unregisterStopOnCancel := context.AfterFunc(ctx, source.Stop)
	defer unregisterStopOnCancel()
	loader, err := postgres_dblog.NewStorage(
		p.logger,
		source,
		chunkReader,
		storage.Conn,
		s.src.ChunkSize,
		partScope,
		s.src.KeeperSchema, Represent,
		postgres_dblog.WithPart(part, signal),
	)
	if err != nil {
		return xerrors.Errorf("initialize DBLog loader: %w", err)
	}
	partID := table.GeneratePartID()
	// The loader applies the part bounds. Replace the saved descriptor with scan-only filters.
	table.Filter = abstract.NoFilter
	if regular := p.transfer.RegularSnapshot; regular != nil {
		table.Filter = initialCursorFilter(table.ID(), regular.Incremental)
	}
	if err := loader.LoadTable(ctx, table, func(items []abstract.ChangeItem) error {
		for i := range items {
			items[i].PartID = partID
		}
		return pusher(items)
	}); err != nil {
		return xerrors.Errorf("load DBLog part: %w", err)
	}
	return postgres_dblog.DropCompletedPartSlot(ctx, storage.Conn, s.src.KeeperSchema, part, p.logger)
}

// prepareDBLogSnapshot selects the slot to use and reports whether destination data must be preserved.
func (p *Provider) prepareDBLogSnapshot(ctx context.Context, src *PgSource, task *model.TransferOperation, tables abstract.TableMap, tracker *Tracker) (bool, error) {
	state, err := postgres_dblog.ReadSnapshotState(p.cp, p.transfer.ID)
	if err != nil {
		return false, xerrors.Errorf("read DBLog snapshot state: %w", err)
	}
	if p.transfer.SnapshotOnly() && state.Completed &&
		task != nil && task.OperationID != "" && cmp.Or(state.CompletedByOperationID, state.OperationID) != task.OperationID {
		if err := p.cleanupDBLogSnapshot(ctx, src, state.OperationID); err != nil {
			return false, xerrors.Errorf("clear previous DBLog snapshot: %w", err)
		}
		state = postgres_dblog.SnapshotState{OperationID: "", Completed: false, CompletedByOperationID: ""}
	}
	if !p.usesShardedDBLog() {
		if state.OperationID != "" {
			return false, abstract.NewFatalError(xerrors.New("resume the sharded DBLog snapshot with at least 2 snapshot workers"))
		}
		return p.DBLogCreateSlotAndInit(ctx, tracker)
	}
	if task == nil || task.OperationID == "" {
		return false, xerrors.New("DBLog snapshot requires a transfer operation with a non-empty ID")
	}
	if !model.IsShardeableDestination(p.transfer.Dst) {
		return false, abstract.NewFatalError(xerrors.New("the destination does not support sharded DBLog snapshots"))
	}
	conn, err := MakeConnPoolFromSrc(src, p.logger)
	if err != nil {
		return false, xerrors.Errorf("connect to check source tables for sharded DBLog: %w", err)
	}
	defer conn.Close()
	for table := range tables {
		if err := postgres_dblog.CheckStandaloneTable(ctx, conn, table); err != nil {
			return false, xerrors.Errorf("validate sharded DBLog source: %w", err)
		}
	}

	if state.OperationID != "" {
		if p.transfer.SnapshotOnly() && state.Completed {
			return true, nil // Finalization can be retried even if the canonical slot has already been dropped.
		}
		exists, err := NewNotTrackedSlot(conn, p.logger, src).Exist()
		if err != nil {
			return false, xerrors.Errorf("check canonical DBLog slot: %w", err)
		}
		if !exists {
			return false, abstract.NewFatalError(xerrors.New("canonical DBLog slot is missing for a saved operation; refusing to recreate it"))
		}
		return true, nil
	}
	// Legacy snapshots register table progress before writing the first watermark.
	registeredParts, err := p.cp.GetOperationTablesParts(task.OperationID)
	if err != nil {
		return false, xerrors.Errorf("check table progress before starting sharded DBLog: %w", err)
	}
	if len(registeredParts) != 0 {
		return false, abstract.NewFatalError(xerrors.New("set the snapshot worker count to 1 to resume the legacy DBLog snapshot"))
	}
	slotExisted, err := p.DBLogCreateSlotAndInit(ctx, tracker)
	if err != nil {
		return false, xerrors.Errorf("prepare canonical DBLog slot: %w", err)
	}
	if slotExisted {
		legacyWatermarks, err := postgres_dblog.HasLegacySnapshotWatermarks(ctx, conn, src.KeeperSchema, p.transfer.ID)
		if err != nil {
			return false, xerrors.Errorf("check legacy DBLog snapshot watermarks: %w", err)
		}
		if legacyWatermarks {
			return false, abstract.NewFatalError(xerrors.New("set the snapshot worker count to 1 to resume the legacy DBLog snapshot"))
		}
	}
	return false, nil
}

func (p *Provider) cleanupDBLogSnapshot(ctx context.Context, src *PgSource, operationID string) error {
	conn, err := MakeConnPoolFromSrc(src, p.logger)
	if err != nil {
		return xerrors.Errorf("connect for DBLog cleanup: %w", err)
	}
	defer conn.Close()
	return postgres_dblog.CleanupSnapshot(ctx, p.cp, conn, p.transfer.ID, src.KeeperSchema, operationID, p.logger, func(slotName string) error {
		partSource := *src
		partSource.SlotID = slotName
		return NewNotTrackedSlot(conn, p.logger, &partSource).Suicide()
	})
}
