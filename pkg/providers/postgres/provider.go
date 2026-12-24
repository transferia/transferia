package postgres

import (
	"context"
	"slices"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/transferia/transferia/internal/logger"
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/errors"
	"github.com/transferia/transferia/pkg/errors/categories"
	"github.com/transferia/transferia/pkg/errors/coded"
	error_codes "github.com/transferia/transferia/pkg/errors/codes"
	"github.com/transferia/transferia/pkg/middlewares"
	"github.com/transferia/transferia/pkg/providers"
	postgres_dblog "github.com/transferia/transferia/pkg/providers/postgres/dblog"
	"github.com/transferia/transferia/pkg/providers/postgres/pgerrors"
	"github.com/transferia/transferia/pkg/stats"
	backoffutil "github.com/transferia/transferia/pkg/util/backoff"
	"github.com/transferia/transferia/pkg/util/gobwrapper"
	"go.ytsaurus.tech/library/go/core/log"
)

func init() {
	gobwrapper.RegisterName("*server.PgSource", new(PgSource))
	gobwrapper.RegisterName("*server.PgDestination", new(PgDestination))
	model.RegisterDestination(ProviderType, func() model.LoggableDestination {
		return new(PgDestination)
	})
	model.RegisterSource(ProviderType, func() model.LoggableSource {
		return new(PgSource)
	})

	abstract.RegisterProviderName(ProviderType, "PostgreSQL")
	abstract.RegisterTableIDParser(ProviderType, func(object string) (*abstract.TableID, error) {
		return abstract.NewTableIDFromStringPg(object, false)
	})
	providers.Register(ProviderType, New)

	/*
		"__consumer_keeper":
			consumer TEXT, locked_till TIMESTAMPTZ, locked_by TEXT
			Table in which we regularly write something. The fact of writing is important here, not the data itself.
			The problem that we solve is if there is no record in the cluster, then we do not receive any events
			from the slot, and we do not commit any progress of reading replication slot.
			And if we don't commit any progress, then WAL accumulates.

		"__data_transfer_lsn":
			transfer_id TEXT, schema_name TEXT, table_name TEXT, lsn BIGINT
			Table (in target) needed for resolving data overlapping during SNAPSHOT_AND_INCREMENT transfers.
	*/
	abstract.RegisterSystemTables(TableConsumerKeeper, TableLSN, postgres_dblog.SignalTableName)
}

const (
	TableConsumerKeeper = abstract.TableConsumerKeeper // "__consumer_keeper"
	TableLSN            = abstract.TableLSN            // "__data_transfer_lsn"
)

const ProviderType = abstract.ProviderType("pg")

// To verify providers contract implementation
var (
	_ providers.Checksumable = (*Provider)(nil)
	_ providers.Snapshot     = (*Provider)(nil)
	_ providers.TableLister  = (*Provider)(nil)
	_ providers.Replication  = (*Provider)(nil)
	_ providers.Sinker       = (*Provider)(nil)
	_ providers.Verifier     = (*Provider)(nil)
	_ providers.Activator    = (*Provider)(nil)
	_ providers.Deactivator  = (*Provider)(nil)
	_ providers.SrcCleanuper = (*Provider)(nil)

	_ providers.PartitionableSource     = (*Provider)(nil)
	_ providers.PartitionListerProvider = (*Provider)(nil)
)

type Provider struct {
	logger   log.Logger
	registry core_metrics.Registry
	cp       coordinator.Coordinator
	transfer *model.Transfer

	activationOperationID string
}

func (p *Provider) CleanupSuitable(transferType abstract.TransferType) bool {
	src, ok := p.transfer.Src.(*PgSource)
	return transferType != abstract.TransferTypeSnapshotOnly || (ok && src.DBLogEnabled)
}

func (p *Provider) CleanupSource(ctx context.Context) error {
	src, err := p.srcParamsFromTransfer()
	if err != nil {
		return xerrors.Errorf("error getting src params from transfer: %w", err)
	}
	return p.dropReplicationResources(ctx, src, true)
}

func (p *Provider) Deactivate(ctx context.Context, task *model.TransferOperation) error {
	src, err := p.srcParamsFromTransfer()
	if err != nil {
		return xerrors.Errorf("error getting src params from transfer: %w", err)
	}

	if err := p.dropReplicationResources(ctx, src, false); err != nil {
		return err
	}
	if p.transfer.SnapshotOnly() {
		return nil
	}

	if !p.transfer.IncrementOnly() && src.PostSteps.AnyStepIsTrue() {
		pgdump, err := ExtractPgDumpSchema(p.transfer)
		if err != nil {
			return xerrors.Errorf("failed to extract schema from source: %w", err)
		}
		if err := ApplyPgDumpPostSteps(pgdump, p.transfer, task, p.registry); err != nil {
			return xerrors.Errorf("failed to apply pre-steps to transfer schema: %w", err)
		}
	}
	return nil
}

func (p *Provider) Activate(ctx context.Context, task *model.TransferOperation, tables abstract.TableMap, callbacks providers.ActivateCallbacks) error {
	src, err := p.srcParamsFromTransfer()
	if err != nil {
		return xerrors.Errorf("error getting src params from transfer: %w", err)
	}
	if err := src.Compatible(p.transfer.Dst, p.transfer.Type); err != nil {
		return xerrors.Errorf("source is not compatible with target: %w", err)
	}
	if err := VerifyPostgresTables(src, p.transfer, p.logger); err != nil {
		if isPKeyCheckError(err) {
			if !p.transfer.SnapshotOnly() {
				return xerrors.Errorf("some tables have no PRIMARY KEY. This is allowed for Snapshot-only transfers. Error: %w", err)
			}
			logger.Log.Warn("Some tables have no PRIMARY KEY. This is allowed for Snapshot-only transfers", log.Error(err))
		} else {
			return xerrors.Errorf("tables verification failed: %w", err)
		}
	}
	p.logger.Info("Preparing PostgreSQL source")
	tracker := NewTracker(p.transfer.ID, p.cp)
	dbLogSnapshot := src.DBLogEnabled && !p.transfer.IncrementOnly()
	shardedDBLog := p.usesShardedDBLog()
	dbLogResuming := false
	if dbLogSnapshot {
		dbLogResuming, err = p.prepareDBLogSnapshot(ctx, src, task, tables, tracker)
		if err != nil {
			return xerrors.Errorf("initialize DBLog snapshot: %w", err)
		}
	} else if !p.transfer.SnapshotOnly() && !src.usesPrimarySlotSnapshot(p.transfer) {
		if err := CreateReplicationSlot(src, tracker); err != nil {
			return xerrors.Errorf("failed to create a replication slot %q at source: %w", src.SlotID, err)
		}
	}
	if !shardedDBLog && (dbLogSnapshot || !p.transfer.SnapshotOnly()) {
		callbacks.Rollbacks.Add(func() {
			if err := DropReplicationSlot(src, tracker); err != nil {
				logger.Log.Error("Unable to drop replication slot", log.Error(err), log.String("slot_name", src.SlotID))
			}
		})
	}

	if !p.transfer.IncrementOnly() {
		if dbLogResuming {
			logger.Log.Info("Resuming DBLog snapshot without destination cleanup")
		} else {
			if err := callbacks.Cleanup(tables); err != nil {
				return xerrors.Errorf("failed to cleanup sink: %w", err)
			}
		}
	}
	if src.PreSteps.AnyStepIsTrue() && (!shardedDBLog || !dbLogResuming) {
		pgdump, err := ExtractPgDumpSchema(p.transfer)
		if err != nil {
			return xerrors.Errorf("failed to extract schema from source: %w", err)
		}
		if err := ApplyPgDumpPreSteps(pgdump, p.transfer, task, p.registry); err != nil {
			return xerrors.Errorf("failed to apply pre-steps to transfer schema: %w", err)
		}
	}
	if shardedDBLog && !dbLogResuming {
		state := postgres_dblog.SnapshotState{OperationID: task.OperationID, Completed: false, CompletedByOperationID: ""}
		if err := postgres_dblog.WriteSnapshotState(p.cp, p.transfer.ID, state); err != nil {
			return xerrors.Errorf("save DBLog snapshot operation: %w", err)
		}
	}
	if !p.transfer.IncrementOnly() {
		if err := callbacks.CheckIncludes(tables); err != nil {
			return xerrors.Errorf("Failed in accordance with configuration: %w", err)
		}

		if dbLogSnapshot && !shardedDBLog {
			if err := p.DBLogUpload(ctx, tables, task); err != nil {
				return xerrors.Errorf("DBLog snapshot loading failed: %w", p.maybeWrapError(ctx, src, err))
			}
		} else {
			if err := callbacks.Upload(tables); err != nil {
				return xerrors.Errorf("Snapshot loading failed: %w", p.maybeWrapError(ctx, src, err))
			}
		}
	}
	if p.transfer.SnapshotOnly() && src.PostSteps.AnyStepIsTrue() {
		pgdump, err := ExtractPgDumpSchema(p.transfer)
		if err != nil {
			return xerrors.Errorf("failed to extract schema from source: %w", err)
		}
		if err := ApplyPgDumpPostSteps(pgdump, p.transfer, task, p.registry); err != nil {
			return xerrors.Errorf("failed to apply post-steps to transfer schema: %w", err)
		}
	}
	if p.transfer.SnapshotOnly() && dbLogSnapshot {
		if shardedDBLog {
			state, err := postgres_dblog.ReadSnapshotState(p.cp, p.transfer.ID)
			if err != nil {
				return xerrors.Errorf("read DBLog snapshot state before dropping the slot: %w", err)
			}
			if !state.Completed {
				return xerrors.New("DBLog snapshot did not complete WAL replay")
			}
		}
		if err := DropReplicationSlot(src, tracker); err != nil {
			return xerrors.Errorf("drop completed DBLog snapshot slot: %w", err)
		}
	}
	return nil
}

func (p *Provider) usesShardedDBLog() bool {
	transfer := p.transfer
	src, ok := transfer.Src.(*PgSource)
	return ok && src.DBLogEnabled && !transfer.IncrementOnly() && transfer.IsSnapshotSharded()
}

func (p *Provider) dropReplicationResources(ctx context.Context, src *PgSource, clearLegacyWatermarks bool) error {
	var state postgres_dblog.SnapshotState
	if src.DBLogEnabled {
		var err error
		state, err = postgres_dblog.ReadSnapshotState(p.cp, p.transfer.ID)
		if err != nil {
			return xerrors.Errorf("read DBLog snapshot state for cleanup: %w", err)
		}
	}
	if p.transfer.SnapshotOnly() && state.OperationID == "" && !p.usesShardedDBLog() {
		return nil
	}
	if err := DropReplicationSlot(src, NewTracker(p.transfer.ID, p.cp)); err != nil {
		return xerrors.Errorf("Unable to drop replication slot: %w", err)
	}
	if state.OperationID != "" || (src.DBLogEnabled && clearLegacyWatermarks && !p.transfer.SnapshotOnly()) {
		return p.cleanupDBLogSnapshot(ctx, src, state.OperationID)
	}
	return nil
}

// maybeWrapError adds the role connection limit and the transfer parallelism to a "too many connections" error.
func (p *Provider) maybeWrapError(ctx context.Context, src *PgSource, err error) error {
	if pgerrors.IsPgError(err, pgerrors.ErrcTooManyConnections) || error_codes.PostgresTooManyConnections.Contains(err) {
		if conn, connErr := MakeConnPoolFromSrc(src, p.logger); connErr == nil {
			defer conn.Close()
			var connLimit int
			params := p.transfer.ParallelismParams()
			parallelism := params.JobCount * params.ProcessCount
			queryErr := conn.QueryRow(ctx, "SELECT rolconnlimit FROM pg_roles WHERE rolname = current_user").Scan(&connLimit)
			if queryErr == nil && connLimit >= 0 && connLimit < parallelism {
				return coded.Errorf(error_codes.PostgresConnectionLimitTooLow, "role connection limit is %d, transfer parallelism is %d (%d workers x %d threads): %w",
					connLimit, parallelism, params.JobCount, params.ProcessCount, err)
			}
		}
	}
	return err
}

func (p *Provider) Verify(ctx context.Context) error {
	src, err := p.srcParamsFromTransfer()
	if err != nil {
		return xerrors.Errorf("error getting src snapshot sink params from transfer: %w", err)
	}
	if src.SubNetworkID != "" {
		return xerrors.New("unable to verify derived network")
	}
	if err := VerifyPostgresTables(src, p.transfer, p.logger); err != nil {
		if isPKeyCheckError(err) && p.transfer.SnapshotOnly() {
			logger.Log.Warnf("Some tables dont have primary key but it is still allowed for snapshot only transfers: %v", err)
		} else {
			return xerrors.Errorf("unable to verify postgres tables: %w", err)
		}
	}
	if !p.transfer.SnapshotOnly() {
		tracker := NewTracker(p.transfer.ID, p.cp)
		if err := CreateReplicationSlot(src, tracker); err == nil {
			if err := DropReplicationSlot(src, tracker); err != nil {
				return xerrors.Errorf("unable to drop replication slot: %w", err)
			}
		} else {
			return xerrors.Errorf("unable to create replication slot: %w", err)
		}
	}
	return nil
}

func isPKeyCheckError(err error) bool {
	var codederr coded.CodedError
	if xerrors.As(err, &codederr) {
		return codederr.Code() == error_codes.PostgresNoPrimaryKeyCode
	}
	return false
}

func (p *Provider) dstParamsFromTransfer() (*PgDestination, error) {
	transferDst, ok := p.transfer.Dst.(*PgDestination)
	if !ok {
		return nil, xerrors.Errorf("unexpected type: %T", p.transfer.Dst)
	}
	// prevent accidental transfer params mutation as it may break tests
	dst := *transferDst
	if p.transfer.SrcType() != ProviderType {
		dst.MaintainTables = true
	}
	dst.CopyUpload = false
	return &dst, nil
}

func (p *Provider) Sink(mwConfig middlewares.Config) (abstract.Sinker, error) {
	dst, err := p.dstParamsFromTransfer()
	if err != nil {
		return nil, xerrors.Errorf("error getting dst sink params from transfer: %w", err)
	}
	return NewSink(p.logger, p.transfer.ID, dst.ToSinkParams(), p.registry)
}

func (p *Provider) SnapshotSink(mwConfig middlewares.Config) (abstract.Sinker, error) {
	dst, err := p.dstParamsFromTransfer()
	if err != nil {
		return nil, xerrors.Errorf("error getting dst snapshot sink params from transfer: %w", err)
	}
	if p.transfer.SrcType() == ProviderType {
		dst.CopyUpload = true
	}
	dst.PerTransactionPush = false // should be always disabled for snapshot stage
	return NewSink(p.logger, p.transfer.ID, dst.ToSinkParams(), p.registry)
}

func (p *Provider) Source(attemptMetrics *stats.ReplicationAttemptMetrics) (abstract.Source, error) {
	s, err := p.srcParamsFromTransfer()
	if err != nil {
		return nil, xerrors.Errorf("error getting source params from transfer: %w", err)
	}
	sourceStats := attemptMetrics.BuildSourceStats(p.registry)
	return backoff.RetryNotifyWithData(func() (abstract.Source, error) {
		source := s
		if s.DBLogEnabled && !p.transfer.IncrementOnly() {
			state, err := postgres_dblog.ReadSnapshotState(p.cp, p.transfer.ID)
			if err != nil {
				return nil, xerrors.Errorf("read DBLog snapshot boundary: %w", err)
			}
			// Older DBLog transfers have no snapshot state and resume their existing slot.
			// A recorded snapshot must finish before replication starts.
			if state.OperationID != "" && !state.Completed {
				return nil, backoff.Permanent(abstract.NewFatalError(xerrors.New("DBLog snapshot has no completed WAL boundary")))
			}
			if state.OperationID != "" {
				// The snapshot reader consumes the watermarks. CDC still needs the keeper heartbeat.
				cdcSource := *s
				cdcSource.ExcludedTables = append(slices.Clone(s.ExcludedTables), postgres_dblog.SignalTableTableID(s.KeeperSchema).Fqtn())
				source = &cdcSource
			}
		}
		reader, err := NewSourceWrapper(source, p.transfer.ID, p.transfer.DataObjects, p.logger, sourceStats, p.cp, false)
		if err != nil {
			return nil, xerrors.Errorf("initialize PostgreSQL replication source: %w", err)
		}
		return reader, nil
	}, backoff.WithMaxRetries(backoffutil.NewExponentialBackOff(), 3), backoffutil.LogWithLogger(context.Background(), p.logger, "unable to init pg source"))
}

func (p *Provider) PartitionLister() (abstract.PartitionLister, error) {
	src, err := p.srcParamsFromTransfer()
	if err != nil {
		return nil, xerrors.Errorf("error getting source params from transfer: %w", err)
	}
	return NewPartitionLister(src.SlotID), nil
}

func (p *Provider) PartitionSource(partition abstract.Partition, attemptMetrics *stats.ReplicationAttemptMetrics) (abstract.QueueToS3Source, error) {
	src, err := p.srcParamsFromTransfer()
	if err != nil {
		return nil, xerrors.Errorf("error getting source params from transfer: %w", err)
	}
	sourceStats := attemptMetrics.BuildSourceStats(p.registry)
	return NewPartitionSource(src, p.transfer.ID, p.transfer.DataObjects, partition, p.logger, sourceStats, p.cp)
}

// Build a type mapping and print elapsed time in log.
func buildTypeMapping(ctx context.Context, storage *Storage) (TypeNameToOIDMap, error) {
	startTime := time.Now()
	logger.Log.Info("Building type map for the destination database")
	typeMapping, err := storage.BuildTypeMapping(ctx)

	logger.Log.Info("Built type map for the destination database", log.Duration("elapsed", time.Since(startTime)), log.Int("entries_count", len(typeMapping)), log.Error(err))
	return typeMapping, err
}

func (p *Provider) Storage() (abstract.Storage, error) {
	src, err := p.srcParamsFromTransfer()
	if err != nil {
		return nil, xerrors.Errorf("error getting src storage params from transfer: %w", err)
	}
	opts := []StorageOpt{WithMetrics(p.registry)}
	if p.activationOperationID != "" && src.usesPrimarySlotSnapshot(p.transfer) {
		opts = append(opts, withSlotSnapshot(src, NewTracker(p.transfer.ID, p.cp)))
	}
	storage, err := NewStorage(src.ToStorageParams(p.transfer), opts...)
	if err != nil {
		return nil, xerrors.Errorf("failed to create a PostgreSQL storage: %w", err)
	}
	if pgDst, ok := p.transfer.Dst.(*PgDestination); ok {
		// Source codecs need destination OIDs to encode arrays and composites for COPY.
		// Defer the query: snapshot pre-steps may create destination types after
		// this storage has already been opened for table discovery.
		storage.loadTypeMapping = func(ctx context.Context) (TypeNameToOIDMap, error) {
			ctx, cancel := context.WithTimeout(ctx, time.Minute)
			defer cancel()
			dstStorage, err := newStorage(ctx, pgDst.ToStorageParams())
			if err != nil {
				return nil, errors.CategorizedErrorf(categories.Target, "failed to connect to the destination cluster to get type information: %w", err)
			}
			defer dstStorage.Close()
			typeMap, err := buildTypeMapping(ctx, dstStorage)
			if err != nil {
				return nil, errors.CategorizedErrorf(categories.Target, "failed to build destination database type mapping: %w", err)
			}
			return typeMap, nil
		}
	}
	storage.IsHomo = src.IsHomo
	if p.activationOperationID != "" && p.usesShardedDBLog() {
		// DBLog has its own snapshot lifecycle and its planner retains this pool.
		// Prepare codecs before creating the wrapper, as secondary parts inherit them.
		if err := storage.PrepareTypeMapping(context.Background()); err != nil {
			// The caller receives no storage on failure, so we must close it here.
			storage.Close()
			return nil, err
		}
		return newDBLogSnapshotStorage(storage, p, src), nil
	}
	return storage, nil
}

func (p *Provider) ListTables(ctx context.Context) (abstract.TableMap, error) {
	src, err := p.srcParamsFromTransfer()
	if err != nil {
		return nil, xerrors.Errorf("error getting src storage params from transfer: %w", err)
	}
	return p.listTables(ctx, src.ToStorageParams(p.transfer), src.IsHomo, false)
}

var _ providers.ReplicationTableLister = (*Provider)(nil)

func (p *Provider) NewReplicationTableLister() (providers.TableListFunc, error) {
	src, err := p.srcParamsFromTransfer()
	if err != nil {
		return nil, xerrors.Errorf("error getting replication source: %w", err)
	}
	filter, err := abstract.BuildIncludeableFromObjects(p.transfer.DataObjects.GetIncludeObjects(), ProviderType)
	if err != nil {
		return nil, xerrors.Errorf("invalid PostgreSQL table filter: %w", err)
	}
	params := src.ToStorageParams(nil)
	params.TableFilter = abstract.IncludeableFunc(func(id abstract.TableID) bool {
		return !(id.Namespace == src.KeeperSchema && id.IsSystemTable()) && filter.Include(id) && src.Include(id)
	})
	return func(ctx context.Context) (abstract.TableMap, error) {
		return p.listTables(ctx, params, src.IsHomo, true)
	}, nil
}

func (p *Provider) listTables(
	ctx context.Context, params *PgStorageParams, homo, forSchemaLogging bool,
) (abstract.TableMap, error) {
	params.PreferReplica = false // the replica lookup is not bound to ctx
	storage, err := newStorage(ctx, params, WithMetrics(p.registry))
	if err != nil {
		return nil, xerrors.Errorf("failed to create a PostgreSQL storage: %w", err)
	}
	defer storage.Close()
	storage.IsHomo = homo
	storage.forSchemaLogging = forSchemaLogging
	return storage.tableList(ctx, nil, true)
}

func (p *Provider) srcParamsFromTransfer() (*PgSource, error) {
	transferSrc, ok := p.transfer.Src.(*PgSource)
	if !ok {
		return nil, xerrors.Errorf("unexpected type: %T", p.transfer.Src)
	}
	// prevent accidental transfer params mutation as it may break tests
	src := *transferSrc
	if src.SlotID == "" {
		src.SlotID = p.transfer.ID
	}
	if !src.IsHomo {
		src.IsHomo = p.transfer.DstType() == ProviderType
	}
	if src.NoHomo {
		src.IsHomo = false
	}

	return &src, nil
}

func (p *Provider) SourceChecksumableStorage() (abstract.ChecksumableStorage, []abstract.TableDescription, error) {
	src, err := p.srcParamsFromTransfer()
	if err != nil {
		return nil, nil, xerrors.Errorf("error getting src sampleable storage params from transfer: %w", err)
	}
	srcStorage, err := NewStorage(src.ToStorageParams(p.transfer))
	if err != nil {
		return nil, nil, xerrors.Errorf(`unable to create pg storage: %w`, err)
	}
	defer srcStorage.Close()
	if _, ok := p.transfer.Dst.(*PgDestination); ok {
		srcStorage.IsHomo = true // Need to toggle is homo to exclude view and mat views
	}
	all, err := srcStorage.TableList(nil)
	if err != nil {
		return nil, nil, xerrors.Errorf(`unable to get table map from source storage: %w`, err)
	}
	var tables []abstract.TableDescription
	for tID, tInfo := range all {
		if abstract.IsSystemTable(tID.Name) {
			continue
		}
		if src.Include(tID) {
			tables = append(tables, abstract.TableDescription{
				Name:   tID.Name,
				Schema: tID.Namespace,
				Filter: "",
				EtaRow: tInfo.EtaRow,
				Offset: 0,
			})
		}
	}
	return srcStorage, tables, nil
}

func (p *Provider) DestinationChecksumableStorage() (abstract.ChecksumableStorage, error) {
	dst, ok := p.transfer.Dst.(*PgDestination)
	if !ok {
		return nil, xerrors.Errorf("unexpected type: %T", p.transfer.Src)
	}
	return NewStorage(dst.ToStorageParams())
}

func (p *Provider) Type() abstract.ProviderType {
	return ProviderType
}

// DBLogCreateSlotAndInit creates the replication slot if it does not exist and ensures the signal table is ready.
// It returns true if the replication slot already existed before this call, meaning we are resuming a previous run.
func (p *Provider) DBLogCreateSlotAndInit(ctx context.Context, tracker *Tracker) (bool, error) {
	src, ok := p.transfer.Src.(*PgSource)
	if !ok {
		return false, xerrors.Errorf("unexpected type: %T", p.transfer.Src)
	}

	exists, err := CreateReplicationSlotIfNotExists(src, tracker)
	if err != nil {
		return false, xerrors.Errorf("failed to create a replication slot (1) %q at source: %w", src.SlotID, err)
	}

	pgStorage, err := NewStorage(src.ToStorageParams(p.transfer))
	if err != nil {
		return false, xerrors.Errorf("failed to create postgres storage: %w", err)
	}
	// ensure SignalTable exists
	_, err = postgres_dblog.NewPgSignalTable(ctx, pgStorage.Conn, logger.Log, p.transfer.ID, src.KeeperSchema)
	if err != nil {
		return false, xerrors.Errorf("unable to create signal table: %w", err)
	}
	if !exists {
		// delete previous watermarks - only if slot previously not existed. It existed - it's just dataplane restart
		if err := postgres_dblog.DeleteWatermarks(ctx, pgStorage.Conn, src.KeeperSchema, p.transfer.ID); err != nil {
			return false, xerrors.Errorf("unable to delete watermarks: %w", err)
		}
	}
	return exists, nil
}

func (p *Provider) DBLogUpload(ctx context.Context, tables abstract.TableMap, task *model.TransferOperation) error {
	src, ok := p.transfer.Src.(*PgSource)
	if !ok {
		return xerrors.Errorf("unexpected type: %T", p.transfer.Src)
	}
	pgStorage, err := NewStorage(src.ToStorageParams(p.transfer))
	if err != nil {
		return xerrors.Errorf("failed to create postgres storage: %w", err)
	}
	defer pgStorage.Close()
	chunkReader, err := newDBLogChunkReader(ctx, pgStorage, src, p.transfer.ID)
	if err != nil {
		return xerrors.Errorf("open DBLog chunk reader: %w", err)
	}
	defer chunkReader.closeReplica()

	tableDescs := tables.ConvertToTableDescriptions()
	if p.transfer.RegularSnapshot != nil {
		tableDescs = pgStorage.BuildArrTableDescriptionWithIncrementalState(tableDescs, p.transfer.RegularSnapshot.Incremental)
	}
	newStorage := func(opts ...postgres_dblog.StorageOption) (abstract.Storage, error) {
		sourceWrapper, err := NewSourceWrapper(src, src.SlotID, p.transfer.DataObjects, p.logger, stats.NewSourceStats(p.registry), p.cp, true)
		if err != nil {
			return nil, xerrors.Errorf("failed to create source wrapper: %w", err)
		}
		dblogStorage, err := postgres_dblog.NewStorage(
			p.logger, sourceWrapper, chunkReader, pgStorage.Conn, src.ChunkSize, p.transfer.ID, src.KeeperSchema, Represent, opts...,
		)
		if err != nil {
			return nil, xerrors.Errorf("failed to create DBLog storage: %w", err)
		}
		return dblogStorage, nil
	}
	return postgres_dblog.UploadTables(ctx, tableDescs, p.transfer, task, p.registry, p.cp, pgStorage, newStorage)
}

func New(lgr log.Logger, registry core_metrics.Registry, cp coordinator.Coordinator, transfer *model.Transfer, operation *model.TransferOperation) providers.Provider {
	var activationOperationID string
	if operation != nil {
		switch operation.TaskType.Task.(type) {
		case abstract.Activate, *abstract.Activate:
			activationOperationID = operation.OperationID
		}
	}
	return &Provider{
		logger:   lgr,
		registry: registry,
		cp:       cp,
		transfer: transfer,

		activationOperationID: activationOperationID,
	}
}
