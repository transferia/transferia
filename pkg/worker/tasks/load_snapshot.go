package tasks

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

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
	provider_greenplum "github.com/transferia/transferia/pkg/providers/greenplum"
	provider_postgres "github.com/transferia/transferia/pkg/providers/postgres"
	"github.com/transferia/transferia/pkg/sink_factory"
	"github.com/transferia/transferia/pkg/snapshot/progress_tracker"
	"github.com/transferia/transferia/pkg/storage_factory"
	"github.com/transferia/transferia/pkg/util"
	backoffutil "github.com/transferia/transferia/pkg/util/backoff"
	"github.com/transferia/transferia/pkg/util/set"
	"github.com/transferia/transferia/pkg/worker/tasks/table_part_provider"
	"github.com/transferia/transferia/pkg/worker/tasks/table_part_provider/shared_memory"
	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/library/go/core/log/ctxlog"
	"golang.org/x/sync/errgroup"
)

const (
	mainWorkerRestartedErrorText string = "main worker job was terminated by runtime. Check logs to see the cause"
	resolveStorageErrorText      string = "failed to resolve storage: %w"
	tableListErrorText           string = "failed to list tables and their schemas: %w"
)

type SnapshotLoader struct {
	cp        coordinator.Coordinator
	operation *model.TransferOperation
	transfer  *model.Transfer
	registry  core_metrics.Registry

	lgr log.Logger

	// Transfer params
	parallelismParams *abstract.ShardUploadParams
	workerIndex       int

	// Snapshot state
	sourceStorage          abstract.Storage
	slotKiller             abstract.SlotKiller
	slotKillerErrorChannel <-chan error

	// Progress, metrics
	progressUpdateMutex sync.Mutex

	schemaCache map[abstract.TableID]*abstract.TableSchema
	schemaLock  sync.Mutex
}

// NewSnapshotLoader creates a loader that the caller must Close after its work finishes.
func NewSnapshotLoader(cp coordinator.Coordinator, operation *model.TransferOperation, transfer *model.Transfer, registry core_metrics.Registry) *SnapshotLoader {
	return &SnapshotLoader{
		cp:        cp,
		operation: operation,
		transfer:  transfer,
		registry:  registry,

		lgr: log.With(logger.Log, log.Int("worker_index", transfer.CurrentJobIndex())),

		parallelismParams: transfer.ParallelismParams(),
		workerIndex:       transfer.CurrentJobIndex(),

		sourceStorage:          nil,
		slotKiller:             abstract.MakeStubSlotKiller(),
		slotKillerErrorChannel: nil,

		progressUpdateMutex: sync.Mutex{},

		schemaCache: make(map[abstract.TableID]*abstract.TableSchema),
		schemaLock:  sync.Mutex{},
	}
}

func (l *SnapshotLoader) newAsyncSink(options ...abstract.SinkOption) (abstract.AsyncSink, error) {
	return sink_factory.MakeAsyncSink(
		l.transfer,
		l.operation,
		l.lgr,
		l.registry,
		l.cp,
		middlewares.MakeConfig(middlewares.WithEnableRetries),
		options...,
	)
}

// Close releases the source storage owned by this loader after its consumers finish.
func (l *SnapshotLoader) Close() {
	if l.sourceStorage != nil {
		l.sourceStorage.Close()
		l.sourceStorage = nil
	}
}

func (l *SnapshotLoader) getSourceStorage() (abstract.Storage, error) {
	if l.sourceStorage == nil {
		source, err := storage_factory.NewStorageForOperation(l.transfer, l.cp, l.registry, l.operation)
		if err != nil {
			return nil, err
		}
		l.sourceStorage = source
	}
	return l.sourceStorage, nil
}

func (l *SnapshotLoader) LoadSnapshot(ctx context.Context) error {
	tables, err := l.obtainSnapshotTables()
	if err != nil {
		return errors.CategorizedErrorf(categories.Source, tableListErrorText, err)
	}
	return l.loadSnapshot(ctx, tables)
}

func (l *SnapshotLoader) loadSnapshot(ctx context.Context, tables abstract.TableMap) error {
	tableDescriptions := tables.ConvertToTableDescriptions()
	l.schemaLock.Lock()
	for tID, tInfo := range tables {
		l.schemaCache[tID] = tInfo.Schema
	}
	l.schemaLock.Unlock()

	logger.Log.Infof("storage resolved: %d tables in total", len(tables))
	if err := l.CheckIncludeDirectives(tableDescriptions, l.sourceStorage); err != nil {
		return xerrors.Errorf("failed in accordance with configuration: %w", err)
	}
	if err := l.UploadTables(ctx, tableDescriptions, true); err != nil {
		return xerrors.Errorf("failed to upload tables: %w", err)
	}
	return nil
}

func (l *SnapshotLoader) CheckIncludeDirectives(tables []abstract.TableDescription, srcStorage abstract.Storage) error {
	if srcStorage == nil {
		return xerrors.Errorf("unable to check includes: %w", storage_factory.UnsupportedSourceErr)
	}
	unfulfilledIncludes := set.New[string]()
	_, isFTL := srcStorage.(model.FilteredTableLister)

	// FilteredTableLister sources validate include directives during listing
	// itself (e.g. YT's filterByIncludes fails with "object not found"), so
	// the per-object check below would re-validate against already-filtered
	// tables and falsely report unfulfilled includes.
	if l.transfer.DataObjects != nil && !isFTL {
		for _, includeObject := range l.transfer.DataObjects.IncludeObjects {
			fulfilled, err := isIncludeFulfilledByTableID(includeObject, l.transfer.SrcType(), tables)
			if err != nil {
				return err
			}
			if !fulfilled {
				unfulfilledIncludes.Add(includeObject)
			}
		}
	} else if includeable, ok := l.transfer.Src.(model.Includeable); ok {
		unfulfilledIncludes.Add(includeable.AllIncludes()...)
		for _, table := range tables {
			if unfulfilledIncludes.Empty() {
				break
			}
			fulfilledIncludes := includeable.FulfilledIncludes(table.ID())
			unfulfilledIncludes.Remove(fulfilledIncludes...)
		}
	}

	// handle 'skips'
	if skippableStorage, ok := srcStorage.(abstract.SkippableStorage); ok {
		keys := unfulfilledIncludes.Slice()
		for _, key := range keys {
			requiredTableID, err := abstract.ParseTableIDForProvider(key, l.transfer.SrcType())
			if err != nil {
				return xerrors.Errorf("unable to parse table id: %w", err)
			}
			skipped, err := skippableStorage.Skipped(*requiredTableID)
			if err != nil {
				return xerrors.Errorf("unable to check if table skipped, err: %w", err)
			}
			if skipped {
				unfulfilledIncludes.Remove(key)
			}
		}
	}

	if !unfulfilledIncludes.Empty() {
		return errors.CategorizedErrorf(categories.Source, "some tables from include list are missing in the source database: %v", unfulfilledIncludes.SortedSliceFunc(func(a, b string) bool { return a < b }))
	}
	return nil
}

// isIncludeFulfilledByTableID is the default include-on-fulfillment check that
// matches parsed TableIDs with Includes(). Providers with hierarchical paths
// should implement FilteredTableLister instead — their include validation
// happens during listing, so this check is skipped for them.
func isIncludeFulfilledByTableID(includeObject string, providerType abstract.ProviderType, tables []abstract.TableDescription) (bool, error) {
	requiredTableID, err := abstract.ParseTableIDForProvider(includeObject, providerType)
	if err != nil {
		return false, xerrors.Errorf("unable to parse table id: %w", err)
	}
	for _, table := range tables {
		if requiredTableID.Includes(table.ID()) {
			return true, nil
		}
	}
	return false, nil
}

// TODO Remove, legacy hacks
func (l *SnapshotLoader) endpointsPreSnapshotActions(sourceStorage abstract.Storage) {
	switch specificStorage := sourceStorage.(type) {
	case *provider_greenplum.Storage:
		specificStorage.SetWorkersCount(l.parallelismParams.JobCount)
	case *provider_greenplum.GpfdistStorage:
		// Gpfdist storage and sink handles multi-threading by themselves.
		l.parallelismParams.ProcessCount = 1
	}

	if dst, ok := l.transfer.Dst.(model.HackableTarget); ok {
		dst.PreSnapshotHacks()
	}
}

// TODO Remove, legacy hacks
func (l *SnapshotLoader) endpointsPostSnapshotActions() {
	switch dst := l.transfer.Dst.(type) {
	case model.HackableTarget:
		defer dst.PostSnapshotHacks()
	}
}

func (l *SnapshotLoader) buildNextIncrementalStateEntities(
	ctx context.Context,
	sourceStorage abstract.Storage, // it's 'abstract1' storage!
	tables []abstract.TableDescription,
	updateIncrementalState bool,
) ([]abstract.TableDescription, []abstract.IncrementalState, error) {
	currTables := slices.Clone(tables)
	var err error
	if incrementalStorage, ok := sourceStorage.(abstract.IncrementalStorage); ok {
		currTables, err = l.getIncrementalStateAndMergeWithTables(currTables, incrementalStorage)
		if err != nil {
			return nil, nil, xerrors.Errorf("unable to fill table state: %w", err)
		}
	}

	logger.Log.Info("Preparing incremental state..")
	var nextIncrement []abstract.IncrementalState
	if updateIncrementalState {
		nextIncrement, err = l.getNextIncrementalState(ctx, sourceStorage)
		logger.Log.Infof("Next incremental state: %v", nextIncrement)
		if err != nil {
			return nil, nil, xerrors.Errorf("unable to get next incremental state: %w", err)
		}
		currTables, err = l.mergeIncrementWithTables(currTables, nextIncrement)
		logger.Log.Infof("Merged incremental state: %v", currTables)
		if err != nil {
			return nil, nil, xerrors.Errorf("unable to merge current with next incremental state: %w", err)
		}
	}
	return currTables, nextIncrement, err
}

func (l *SnapshotLoader) updateIncrementalState(updateIncrementalState bool, nextState []abstract.IncrementalState) error {
	if !updateIncrementalState {
		return nil
	}

	err := l.setIncrementalState(nextState)
	if err != nil {
		return errors.CategorizedErrorf(categories.Internal, "unable to set incremental state: %w", err)
	}
	logger.Log.Info("next incremental state uploaded", log.Any("state", nextState))
	return nil
}

func (l *SnapshotLoader) beginSnapshot(
	ctx context.Context,
	tables []abstract.TableDescription,
) error {
	switch specificStorage := l.sourceStorage.(type) {
	case abstract.SnapshotableStorage:
		err := specificStorage.BeginSnapshot(ctx, tables...)
		if err != nil {
			return errors.CategorizedErrorf(categories.Source, "Can't begin %s snapshot: %w", l.transfer.SrcType(), err)
		}
	case *provider_postgres.Storage:
		err := specificStorage.BeginPGSnapshot(ctx)
		if err != nil {
			if abstract.IsFatal(err) {
				return err
			}
			logger.Log.Warn("unable to begin snapshot", log.Error(err))
		} else {
			logger.Log.Infof("begin postgres snapshot on lsn: %v", specificStorage.SnapshotLSN())
		}
		if !l.transfer.SnapshotOnly() {
			var err error
			tracker := provider_postgres.NewTracker(l.transfer.ID, l.cp)
			l.slotKiller, l.slotKillerErrorChannel, err = specificStorage.RunSlotMonitor(ctx, l.transfer.Src, l.registry, tracker)
			if err != nil {
				return errors.CategorizedErrorf(categories.Source, "failed to start slot monitor: %w", err)
			}
		}
	case *provider_greenplum.Storage:
		if err := specificStorage.BeginGPSnapshot(ctx, tables); err != nil {
			return errors.CategorizedErrorf(categories.Source, "failed to initialize a Greenplum snapshot: %w", err)
		}
		if !l.transfer.SnapshotOnly() {
			var err error
			l.slotKiller, l.slotKillerErrorChannel, err = specificStorage.RunSlotMonitor(ctx, l.transfer.Src, l.registry)
			if err != nil {
				return errors.CategorizedErrorf(categories.Source, "failed to start liveness monitor for Greenplum storage: %w", err)
			}
		}
		workersGpConfig := specificStorage.WorkersGpConfig()
		logger.Log.Info(
			"Greenplum snapshot source runtime configuration",
			log.Any("cluster", workersGpConfig.GetCluster()),
			log.Array("sharding", workersGpConfig.GetWtsList()),
		)
	}
	return nil
}

func (l *SnapshotLoader) endSnapshot(
	ctx context.Context,
) error {
	switch specificStorage := l.sourceStorage.(type) {
	case abstract.SnapshotableStorage:
		if err := specificStorage.EndSnapshot(ctx); err != nil {
			logger.Log.Error("Failed to end snapshot", log.Error(err))
		}
	case *provider_postgres.Storage:
		if err := specificStorage.EndPGSnapshot(ctx); err != nil {
			logger.Log.Error("Failed to end snapshot in PostgreSQL", log.Error(err))
		}
	case *provider_greenplum.Storage:
		esCtx, esCancel := context.WithTimeout(context.Background(), provider_greenplum.PingTimeout)
		defer esCancel()
		if err := specificStorage.EndGPSnapshot(esCtx); err != nil {
			logger.Log.Error("Failed to end snapshot in Greenplum", log.Error(err))
			// When we are here, snapshot could not be finished on coordinator.
			// This may be due to various reasons, which include transaction failure (e.g. due to coordinator-standby fallback).
			// For this reason, we must retry the transfer, as the data obtained from Greenplum segments may be inconsistent.
			return errors.CategorizedErrorf(categories.Source, "failed to end snapshot in Greenplum (on coordinator): %w", err)
		}
	}
	return nil
}

func (l *SnapshotLoader) endDestination(ctx context.Context) error {
	cfg := middlewares.MakeConfig(middlewares.WithNoData)
	baseSink, err := sink_factory.ConstructBaseSink(l.transfer, l.operation, logger.Log, l.registry, l.cp, cfg)
	if err != nil {
		return xerrors.Errorf("unable to create sink to complete snapshot: %w", err)
	}
	defer func() {
		if err := baseSink.Close(); err != nil {
			logger.Log.Warn("failed sink Close", log.Error(err))
		}
	}()

	if commitableSink, ok := baseSink.(abstract.Committable); ok {
		if err := commitableSink.Commit(ctx); err != nil {
			return xerrors.Errorf("unable to commit sink to complete snapshot: %w", err)
		}
	}

	if l.transfer.Dst.CleanupMode() == model.Replace {
		replacableSink, ok := baseSink.(abstract.Replacable)
		if !ok {
			return xerrors.Errorf("sinks that support replace cleanup policy must implement Replace interface: %w", err)
		}
		if err := replacableSink.Replace(); err != nil {
			return xerrors.Errorf("unable to move temporary tables to complete snapshot: %w", err)
		}
	}
	return nil
}

func (l *SnapshotLoader) UploadTables(ctx context.Context, tables []abstract.TableDescription, updateIncrementalState bool) error {
	if updateIncrementalState {
		logger.Log.Info("Checking if we need to update incremental state for this transfer, applicable only for SnapshotOnly type")
		updateIncrementalState = l.transfer.SnapshotOnly() && l.transfer.RegularSnapshot != nil
		logger.Log.Infof("Need to update incremental state: %v, transfer type is SnapshotOnly: %v", updateIncrementalState, l.transfer.SnapshotOnly())
	}
	if l.transfer.IsAbstract2() {
		if l.transfer.IsIncremental() && !updateIncrementalState {
			return xerrors.Errorf(
				"upload is not supported for incremental abstract2 transfers (src is %s, dst id %s)",
				l.transfer.Src.GetProviderType().Name(),
				l.transfer.Dst.GetProviderType().Name(),
			)
		}

		if err := l.UploadV2(ctx, nil, tables); err != nil {
			return xerrors.Errorf("unable to upload(v2) tables: %w", err)
		}
		return nil
	}

	if l.transfer.IsSnapshotInSingleWorkerMode() || l.transfer.IsMain() {
		if _, err := l.getSourceStorage(); err != nil {
			return errors.CategorizedErrorf(categories.Source, resolveStorageErrorText, err)
		}
		if owner, ok := providers.Destination[providers.SnapshotOperationCloser](l.lgr, l.registry, l.cp, l.transfer, l.operation); ok {
			// Service sinks close between control events. Shared snapshot resources
			// must live until the operation's upload goroutines have finished.
			defer owner.CloseSnapshotOperation()
		}
	}

	if l.transfer.IsSnapshotInSingleWorkerMode() {
		err := l.uploadSingleWorkerMode(ctx, tables, updateIncrementalState)
		if err != nil {
			return xerrors.Errorf("unable to upload tables: %w", err)
		}
	} else {
		err := l.uploadShardedMode(ctx, tables, updateIncrementalState)
		if err != nil {
			return xerrors.Errorf("unable to sharded upload tables: %w", err)
		}
	}

	return nil
}

// uploadSingleWorkerMode - load snapshot, in case when either runtime is not sharded or amount of workers == 1
func (l *SnapshotLoader) uploadSingleWorkerMode(ctx context.Context, tables []abstract.TableDescription, updateIncrementalState bool) error {
	if len(tables) == 0 {
		return abstract.NewFatalError(xerrors.New("no tables in snapshot"))
	}

	ctx, cancelUpload := context.WithCancel(ctx)
	defer cancelUpload()

	if err := AddExtraTransformers(ctx, l.transfer, l.registry); err != nil {
		return xerrors.Errorf("failed to set extra runtime transformations: %w", err)
	}

	l.endpointsPreSnapshotActions(l.sourceStorage)

	tables, nextIncrementalState, err := l.startSnapshotIncremental(ctx, tables, updateIncrementalState)
	if err != nil {
		return err
	}

	tppGetter, tppSetter, err := l.BuildTPP(
		ctx,
		logger.Log,
		l.sourceStorage,
		tables,
		abstract.WorkerTypeSingleWorker,
	)
	if err != nil {
		return xerrors.Errorf("failed to create table part provider, err: %w", err)
	}

	metricsTracker := NewNotShardedSnapshotTableMetricsTracker(ctx, l.transfer, l.registry, tppSetter.AllPartsOrNil(), &l.progressUpdateMutex)

	if err := l.sendTableControlEvent(ctx, l.sourceStorage, abstract.InitShardedTableLoad, tppSetter.Tables()); err != nil {
		return errors.CategorizedErrorf(categories.Source, "unable to start loading tables: %w", err)
	}

	uploadGroup, uploadCtx := errgroup.WithContext(ctx)
	uploadGroup.Go(func() error {
		return l.DoUploadTables(uploadCtx, l.sourceStorage, tppGetter)
	})
	uploadGroup.Go(func() error {
		return tppSetter.AsyncLoadPartsIfNeeded(uploadCtx, l.sourceStorage, tables, l.transfer.ID, l.operation.OperationID)
	})
	var slotErr error
	var group errgroup.Group
	group.Go(uploadGroup.Wait)
	group.Go(func() error {
		slotErr = l.waitForSlot(uploadCtx, cancelUpload)
		return slotErr
	})
	err = group.Wait()
	err = cmp.Or(slotErr, err, ctx.Err())
	if err != nil {
		return errors.CategorizedErrorf(categories.Internal, "upload of %d tables failed: %w", len(tables), err)
	}

	if err := l.endSnapshot(ctx); err != nil {
		return errors.CategorizedErrorf(categories.Internal, "unable to end snapshot: %w", err)
	}

	if err := l.sendTableControlEvent(ctx, l.sourceStorage, abstract.DoneShardedTableLoad, tppSetter.Tables()); err != nil {
		return errors.CategorizedErrorf(categories.Target, "unable to finish tables loading: %w", err)
	}

	if err := l.endDestination(ctx); err != nil {
		return errors.CategorizedErrorf(categories.Target, "unable to end snapshot on sink: %w", err)
	}

	logger.Log.Infof("Will update next incremental state for transfer: %v", nextIncrementalState)
	if err := l.updateIncrementalState(updateIncrementalState, nextIncrementalState); err != nil {
		return errors.CategorizedErrorf(categories.Internal, "unable to update incremental state: %w", err)
	}

	l.endpointsPostSnapshotActions()

	metricsTracker.Close()

	return nil
}

// uploadShardedMode - load snapshot, in case when runtime is sharded && amount of workers >1
// uploadShardedMode can be either 'Main' or 'Secondary'
func (l *SnapshotLoader) uploadShardedMode(ctx context.Context, tables []abstract.TableDescription, updateIncrementalState bool) error {
	if l.transfer.IsMain() {
		err := l.uploadMain(ctx, tables, updateIncrementalState)
		if err != nil {
			return xerrors.Errorf("unable to sharded upload(main_worker) tables: %w", err)
		}
		return nil
	} else {
		err := l.uploadSecondary(ctx)
		if err != nil {
			return xerrors.Errorf("unable to sharded upload(secondary_worker) tables: %w", err)
		}
		return nil
	}
}

func (l *SnapshotLoader) uploadMain(ctx context.Context, inTables []abstract.TableDescription, updateIncrementalState bool) error {
	workers, err := l.cp.GetOperationWorkers(l.operation.OperationID)
	if err != nil {
		return xerrors.Errorf("failed to get operation workers: %w", err)
	}
	if len(workers) != 0 {
		return coded.Errorf(error_codes.RuntimeMainWorkerRestart, mainWorkerRestartedErrorText)
	}

	runtime, ok := l.transfer.Runtime.(abstract.ShardingTaskRuntime)
	if !ok || runtime.SnapshotWorkersNum() <= 1 {
		return errors.CategorizedErrorf(categories.Internal, "run sharding upload with non sharding runtime for operation '%v'", l.operation.OperationID)
	}

	if len(inTables) == 0 {
		return abstract.NewFatalError(xerrors.New("no tables in snapshot"))
	}

	ctx, cancelUpload := context.WithCancel(ctx)
	defer cancelUpload()

	l.endpointsPreSnapshotActions(l.sourceStorage)

	tables, nextIncrementalState, err := l.startSnapshotIncremental(ctx, inTables, updateIncrementalState)
	if err != nil {
		return errors.CategorizedErrorf(categories.Internal, "unable to start snapshot incremental, err: %w", err)
	}

	_, tppSetter, err := l.BuildTPP(
		ctx,
		logger.Log,
		l.sourceStorage,
		tables,
		abstract.WorkerTypeMain,
	)
	if err != nil {
		return xerrors.Errorf("failed to create table part provider, err: %w", err)
	}

	err = l.enrichShardedState(ctx, l.sourceStorage, tppSetter)
	if err != nil {
		return errors.CategorizedErrorf(categories.Internal, "unable to set sharded state: %w", err)
	}

	metricsTracker := NewShardedSnapshotTableMetricsTracker(ctx, l.transfer, l.registry, l.operation.OperationID, l.cp)

	if err := l.sendTableControlEvent(ctx, l.sourceStorage, abstract.InitShardedTableLoad, tppSetter.Tables()); err != nil {
		return errors.CategorizedErrorf(categories.Target, "unable to start loading tables: %w", err)
	}

	if mainReader, ok := l.sourceStorage.(abstract.MainSnapshotReader); ok {
		if err := mainReader.StartMainRead(ctx, cancelUpload, tppSetter.AllPartsOrNil(), l.newAsyncSink); err != nil {
			return errors.CategorizedErrorf(categories.Source, "unable to start main snapshot read: %w", err)
		}
	}

	if err := l.cp.CreateOperationWorkers(l.operation.OperationID, runtime.SnapshotWorkersNum()); err != nil {
		return errors.CategorizedErrorf(categories.Internal, "unable to create operation workers for operation '%v': %w", l.operation.OperationID, err)
	}

	uploadGroup, uploadCtx := errgroup.WithContext(ctx)
	uploadGroup.Go(func() error {
		return l.WaitWorkersCompleted(uploadCtx, l.sourceStorage, runtime.SnapshotWorkersNum())
	})
	uploadGroup.Go(func() error {
		return tppSetter.AsyncLoadPartsIfNeeded(uploadCtx, l.sourceStorage, tables, l.transfer.ID, l.operation.OperationID)
	})
	var slotErr error
	var group errgroup.Group
	group.Go(uploadGroup.Wait)
	group.Go(func() error {
		slotErr = l.waitForSlot(uploadCtx, cancelUpload)
		return slotErr
	})
	err = group.Wait()
	err = cmp.Or(slotErr, err, ctx.Err())
	if err != nil {
		return errors.CategorizedErrorf(categories.Internal, "failed to upload %d tables: %w", len(tables), err)
	}

	if err := l.endSnapshot(ctx); err != nil {
		return errors.CategorizedErrorf(categories.Internal, "unable to end snapshot: %w", err)
	}

	if err := l.sendTableControlEvent(ctx, l.sourceStorage, abstract.DoneShardedTableLoad, tppSetter.Tables()); err != nil {
		return errors.CategorizedErrorf(categories.Target, "unable to finish tables loading: %w", err)
	}

	if err := l.endDestination(ctx); err != nil {
		return errors.CategorizedErrorf(categories.Target, "unable to end snapshot on sink: %w", err)
	}

	if err := l.updateIncrementalState(updateIncrementalState, nextIncrementalState); err != nil {
		return errors.CategorizedErrorf(categories.Internal, "unable to update incremental state: %w", err)
	}

	l.endpointsPostSnapshotActions()

	metricsTracker.Close()

	return nil
}

func (l *SnapshotLoader) uploadSecondary(ctx context.Context) error {
	runtime, ok := l.transfer.Runtime.(abstract.ShardingTaskRuntime)
	if !ok || runtime.SnapshotWorkersNum() <= 1 {
		return errors.CategorizedErrorf(categories.Internal, "run sharding upload with non sharding runtime for operation '%v'", l.operation.OperationID)
	}

	ctx, cancelUpload := context.WithCancel(ctx)
	defer cancelUpload()

	logger.Log.Infof("Sharding upload on worker '%v' started", l.workerIndex)

	shardedState, err := l.ReadFromCPShardState(ctx)
	if err != nil {
		return errors.CategorizedErrorf(categories.Internal, "unable to get shard state: %w", err)
	}

	prevAssignedTablesParts, err := l.cp.ClearAssignedTablesParts(ctx, l.operation.OperationID, l.workerIndex)
	if err != nil {
		return errors.CategorizedErrorf(categories.Internal, "unable clear assigned tables parts for worker %v: %w", l.workerIndex, err)
	}
	if prevAssignedTablesParts > 0 {
		logger.Log.Warnf("Worker %v restarted, cleared assigned tables parts count %v", l.workerIndex, prevAssignedTablesParts)
	}

	if err := AddExtraTransformers(ctx, l.transfer, l.registry); err != nil {
		return xerrors.Errorf("failed to set extra runtime transformations: %w", err)
	}

	if _, err := l.getSourceStorage(); err != nil {
		return errors.CategorizedErrorf(categories.Source, resolveStorageErrorText, err)
	}

	l.endpointsPreSnapshotActions(l.sourceStorage)

	if err := l.SetShardedStateToSource(l.sourceStorage, shardedState); err != nil {
		return errors.CategorizedErrorf(categories.Internal, "can't set sharded state to storage: %w", err)
	}

	logger.Log.Infof("Start uploading tables on worker %v", l.workerIndex)

	tppGetter, _, err := l.BuildTPP(
		ctx,
		logger.Log,
		l.sourceStorage,
		nil, // nil - bcs 'tables' needed only for setter
		abstract.WorkerTypeSecondary,
	)
	if err != nil {
		return xerrors.Errorf("failed to create table part provider, err: %w", err)
	}

	if err := l.DoUploadTables(ctx, l.sourceStorage, tppGetter); err != nil {
		return xerrors.Errorf("upload of tables failed on worker '%v': %w", l.workerIndex, err)
	}

	logger.Log.Infof("Done uploading tables on worker %v", l.workerIndex)

	l.endpointsPostSnapshotActions()

	return nil
}

// createServicePusher returns pusher for sink that provides sinker functionality for `UploadTables()` itself,
// but without middlewares. If no error returned by createServicePusher you should defer Rollbacks.Do() to close
// created sink.
func (l *SnapshotLoader) createServicePusher() (abstract.Pusher, *util.Rollbacks, error) {
	cfg := middlewares.MakeConfig(middlewares.WithNoData)
	serviceSink, err := sink_factory.MakeAsyncSink(l.transfer, l.operation, logger.Log, l.registry, l.cp, cfg)
	if err != nil {
		return nil, nil, xerrors.Errorf("failed to create sink: %w", err)
	}

	closeSink := &util.Rollbacks{}
	closeSink.Add(func() {
		if err := serviceSink.Close(); err != nil {
			logger.Log.Warn("service sink's Close failed", log.Error(err))
		}
	})
	return abstract.PusherFromAsyncSink(serviceSink), closeSink, nil
}

func (l *SnapshotLoader) startSnapshotIncremental(
	ctx context.Context,
	inTables []abstract.TableDescription,
	isUpdateIncrementalState bool,
) ([]abstract.TableDescription, []abstract.IncrementalState, error) {
	tables, nextIncrementalState, err := l.buildNextIncrementalStateEntities(ctx, l.sourceStorage, inTables, isUpdateIncrementalState)
	if err != nil {
		return nil, nil, errors.CategorizedErrorf(categories.Internal, "unable to prepare incremental state: %w", err)
	}
	logger.Log.Infof("Incremental state for load_snapshot: %v", tables)

	// When using regular incremental snapshot (aka dolivochki) by some cursor field, we assume that this field value
	// only grows monotonically, ie data with id=5 is always accessible when id=6 appears.
	// But strictly speaking, it is never guaranteed, even for ids generated by serial sequence.
	// In postgres it is a common problem, see NOTES section here: https://www.postgresql.org/docs/12/sql-createsequence.html
	// Аs for other data types and DBs, the sequential values may appear in mixed order just because the transaction race:
	// For example:
	//        if transaction A (inserting value '12:00:01') takes just some milliseconds longer,
	//      than transaction B (inserting value '12:00:02'), record with '12:00:02' may become visible when '12:00:01' is not visible yet.
	//      If this B-value happens to be used as next cursor state,
	//      the A-value will not be read neither now - as it is not visible yet, nor next time,  as cursor will be moved forward by that time
	//
	// The simplest way to overcome this situation is to make a pause after getting max_cursor_value and before loading data itself
	// Thus we'll make sure that all concurrent transactions carrying values preceding to max_cursor_value are completed
	// and all data within current cursor borders is visible

	if !isUpdateIncrementalState || l.transfer.RegularSnapshot == nil || l.transfer.RegularSnapshot.IncrementDelaySeconds == 0 {
		logger.Log.Info("No load delay is configured for transfer, starting snapshot immediately")
	} else {
		logger.Log.Infof("Load delay for concurrent transactions is set to '%v', waiting for data to be ready..", l.transfer.RegularSnapshot.IncrementDelaySeconds)
		time.Sleep(time.Duration(l.transfer.RegularSnapshot.IncrementDelaySeconds * int64(time.Second)))
	}

	// Note: it is critical to take snapshot only AFTER incremental state was calculated
	// Otherwise, incremental state - which is still taken outside the snapshot - is being calculated on some newer data LSN,
	// so cursor's max value goes beyond data, visible inside snapshot. This leads to potential data LOSS.
	//
	// Timeline of potential problem before this fix:
	// - [X:00:00]: making snapshot on LSN=Y, current max(id) = Z
	// - [X:00:01]: getting incremental state (max(id)), but as time passed, current LSN = Y+1, max(id)=Z+1
	// - [X:00:02]: loading data within snapshot on LSN=Y, using predicate 'where id > last_max_id and id <= Z+1', but id=Z+1 is never present
	// - [X:00:03]: saving new cursor value last_max_id=Z+1
	// - next time will start loading data AFTER Z+1, using predicate 'where id > Z+1 and id <= new_max_id'
	// Record with id=Z+1 will be lost forever

	logger.Log.Info("Will begin snapshot now")
	if err := l.beginSnapshot(ctx, tables); err != nil {
		return nil, nil, errors.CategorizedErrorf(categories.Internal, "unable to begin snapshot: %w", err)
	}
	return tables, nextIncrementalState, nil
}

func (l *SnapshotLoader) waitForSlot(ctx context.Context, cancelUpload context.CancelFunc) error {
	monitor := l.slotKillerErrorChannel
	for {
		select {
		case <-ctx.Done():
			return nil
		case err, ok := <-monitor:
			if !ok {
				monitor = nil
				continue
			}
			if err == nil {
				continue
			}
			cancelUpload()
			logger.Log.Info("slot monitor detected an error", log.Error(err))
			if killErr := l.slotKiller.KillSlot(); killErr != nil {
				logger.Log.Warn("failed to kill slot", log.Error(killErr))
			}
			return errors.CategorizedErrorf(categories.Source, "slot monitor detected an error: %w", err)
		}
	}
}

func (l *SnapshotLoader) tableSchema(ctx context.Context, table abstract.TableDescription, storage abstract.Storage) (*abstract.TableSchema, error) {
	l.schemaLock.Lock()
	defer l.schemaLock.Unlock()
	id := table.ID()
	if schema, ok := l.schemaCache[id]; ok {
		return schema, nil
	}
	schema, err := storage.TableSchema(ctx, table)
	if err != nil {
		return nil, xerrors.Errorf("unable to resolve schema for %s: %w", table.Fqtn(), err)
	}
	l.schemaCache[id] = schema
	return schema, nil
}

func (l *SnapshotLoader) sendTableControlEvent(
	ctx context.Context,
	sourceStorage abstract.Storage,
	kind abstract.Kind,
	tables []abstract.TableDescription,
) error {
	if kind != abstract.InitShardedTableLoad && kind != abstract.DoneShardedTableLoad {
		return xerrors.Errorf("Unsupported event type '%v'", kind)
	}

	pusher, closeSink, err := l.createServicePusher()
	if err != nil {
		return errors.CategorizedErrorf(categories.Target, "failed to create pusher: %w", err)
	}
	defer closeSink.Do()

	for _, table := range tables {
		fqtn := table.Fqtn()
		// These events describe the whole table. Tables() may supply its first part,
		// whose payload belongs only to the assigned worker and snapshot.
		schema, err := l.tableSchema(ctx, abstract.TableDescriptionFromID(table.ID()), sourceStorage)
		if err != nil {
			return xerrors.Errorf("unable to get schema for table %s: %w", fqtn, err)
		}

		err = pusher([]abstract.ChangeItem{
			{
				Kind:        kind,
				Schema:      table.Schema,
				Table:       table.Name,
				TableSchema: schema,
			},
		})
		if err != nil {
			return xerrors.Errorf("unable to push '%v' for table '%v': %w", kind, fqtn, err)
		}

		l.lgr.Info(
			fmt.Sprintf("Sent control event '%v' for table '%v' on worker %v", kind, fqtn, l.workerIndex),
			log.String("kind", string(kind)),
			log.String("table", fqtn),
		)
	}
	return nil
}

func (l *SnapshotLoader) sendTablePartControlEvent(
	partLogger log.Logger,
	event []abstract.ChangeItem,
	pusher abstract.Pusher,
	part *abstract.OperationTablePart,
) error {
	if len(event) != 1 {
		return xerrors.Errorf("Logic error, wrong control events count, must be 1, but get %v", len(event))
	}

	kind := event[0].Kind

	if err := pusher(event); err != nil {
		return xerrors.Errorf("unable to sent '%v' for table '%v': %w", kind, part, err)
	}

	partLogger.Info(
		fmt.Sprintf("Sent control event '%v' for table '%v' on worker %v", kind, part, l.workerIndex),
		log.String("kind", string(kind)),
	)

	return nil
}

func (l *SnapshotLoader) DoUploadTables(
	ctx context.Context,
	source abstract.Storage,
	tppGetter table_part_provider.AbstractTablePartProviderGetter,
) error {
	ctx = util.ContextWithTimestamp(ctx, time.Now())
	group, uploadCtx := errgroup.WithContext(ctx)

	progressTracker := progress_tracker.NewTableTracker(tppGetter.SharedMemory(), l.operation.OperationID, &l.progressUpdateMutex, ctxlog.ContextFields(ctx))
	defer progressTracker.Close()

	parts := newTablePartIterator(tppGetter)

	for range l.parallelismParams.ProcessCount {
		group.Go(func() error {
			for {
				part, err := parts.Next(uploadCtx)
				if err != nil {
					l.lgr.Error("Unable to get next table to upload", log.Error(err))
					return errors.CategorizedErrorf(categories.Internal, "unable to get next table to upload: %w", err)
				}
				if part == nil {
					return nil // No more tables to transfer
				}

				partLogger := log.With(l.lgr, log.Any("table_part", part))
				partLogger.Infof("Assigned table part '%v' to worker %v", part, l.workerIndex)
				if err := l.uploadTablePartWithRetry(uploadCtx, partLogger, source, part, progressTracker); err != nil {
					return err
				}
			}
		})
	}

	if err := group.Wait(); err != nil {
		// Ignore errors matching the caller's cancellation or deadline. uploadCtx is also
		// canceled by worker failures, so its cancellation alone must not hide errors.
		if ctx.Err() != nil && xerrors.Is(err, ctx.Err()) {
			return nil
		}
		return errors.CategorizedErrorf(categories.Internal, "Upload error: %w", err)
	}
	return nil
}

func (l *SnapshotLoader) uploadTablePartWithRetry(
	ctx context.Context,
	partLogger log.Logger,
	source abstract.Storage,
	part *abstract.OperationTablePart,
	progressTracker *progress_tracker.TableTracker,
) error {
	notify := func(err error, dur time.Duration) {
		partLogger.Error(
			fmt.Sprintf("Upload table '%v' on worker %v failed, will retry after %s", part, l.workerIndex, dur),
			log.Error(err),
		)
	}
	policy := backoffutil.WithContext(backoffutil.WithMaxRetries(backoffutil.NewExponentialBackOff(), 3), ctx)
	err := backoffutil.RetryNotify(func() error {
		return l.uploadTablePart(ctx, partLogger, source, part, progressTracker)
	}, policy, notify)
	if err != nil && ctx.Err() != nil {
		return nil
	}
	if err != nil {
		partLogger.Error(
			fmt.Sprintf("Upload table '%v' on worker %v failed", part, l.workerIndex),
			log.Error(err),
		)
	}
	return err
}

func (l *SnapshotLoader) uploadTablePart(
	ctx context.Context,
	partLogger log.Logger,
	source abstract.Storage,
	part *abstract.OperationTablePart,
	progressTracker *progress_tracker.TableTracker,
) error {
	if ctx.Err() != nil {
		partLogger.Warn(
			fmt.Sprintf("Context is canceled while upload table '%v'", part),
			log.Error(ctx.Err()),
		)
		return nil
	}

	partLogger.Infof("Start load table '%v' on worker %v", part, l.workerIndex)

	progressTracker.Start(part)

	progress := NewLoadProgress(l.workerIndex, part, &l.progressUpdateMutex)
	currSink, err := sink_factory.MakeAsyncSink(
		l.transfer,
		l.operation,
		l.lgr,
		l.registry,
		l.cp,
		middlewares.MakeConfig(middlewares.WithEnableRetries),
		progress.SinkOption(),
	)
	if err != nil {
		partLogger.Error(
			fmt.Sprintf("Failed to create currSink for load table '%v' on worker %v", part, l.workerIndex),
			log.Error(err),
		)
		return errors.CategorizedErrorf(categories.Target, "failed to create currSink: %w", err)
	}
	closeSink := func() {
		if err := currSink.Close(); err != nil {
			partLogger.Warn(
				fmt.Sprintf("Failed to close currSink after load table '%v' on worker %v", part, l.workerIndex),
				log.Error(err),
			)
		}
	}
	defer closeSink()

	state := newAsynchronousSnapshotState(currSink)
	pusher := state.SnapshotPusher()
	timestampTz := util.GetTimestampFromContextOrNow(ctx)
	table := *part.ToTableDescription()
	schema, err := l.tableSchema(ctx, table, source)
	if err != nil {
		return xerrors.Errorf("unable to load schema of table %s: %w", part.String(), err)
	}

	var logPosition abstract.LogPosition
	if positional, ok := source.(abstract.PositionalStorage); ok {
		pos, err := positional.Position(ctx)
		if err != nil {
			return xerrors.Errorf("unable to read LSN: %w", err)
		}
		logPosition = *pos
	}

	initTableLoad := abstract.MakeInitTableLoad(logPosition, table, timestampTz, schema)
	if err := l.sendTablePartControlEvent(partLogger, initTableLoad, pusher, part); err != nil {
		return errors.CategorizedErrorf(categories.Target, "unable to start loading table: %w", err)
	}

	if err := source.LoadTable(ctx, table, pusher); err != nil {
		partLogger.Error(
			fmt.Sprintf("Failed to load table '%v' on worker %v", part, l.workerIndex),
			log.Error(err),
		)
		return errors.CategorizedErrorf(categories.Source, "failed to load table '%s': %w", part, err)
	}

	doneTableLoad := abstract.MakeDoneTableLoad(logPosition, table, timestampTz, schema)
	if err := l.sendTablePartControlEvent(partLogger, doneTableLoad, pusher, part); err != nil {
		return errors.CategorizedErrorf(categories.Target, "unable to finish table loading: %w", err)
	}

	if err := state.Close(); err != nil {
		partLogger.Error(
			fmt.Sprintf("Failed to deliver items to destination while loading table '%v' on worker %v", part, l.workerIndex),
			log.Error(err),
		)
		return errors.CategorizedErrorf(categories.Target, "failed to deliver items to destination while loading table '%v': %w", part, err)
	}

	progressTracker.Complete(part)
	err = progressTracker.Flush(true)
	if err != nil {
		return errors.CategorizedErrorf(categories.Internal, "failed to flush progressTracker: %w", err)
	}

	partLogger.Infof(
		"Finish load table '%v' on worker %v, progress %v / %v (%.2f%%)",
		part, l.workerIndex, part.CompletedRows, part.ETARows, part.CompletedPercent(),
	)

	return nil
}

func (l *SnapshotLoader) BuildTPP(
	ctx context.Context,
	lgr log.Logger,
	inStorage abstract.Storage,
	tables []abstract.TableDescription,
	workerType abstract.WorkerType,
) (table_part_provider.AbstractTablePartProviderGetter, table_part_provider.AbstractTablePartProviderSetter, error) {
	var sharedMemory abstract.SharedMemory
	if sharedMemoryBuilder, ok := inStorage.(abstract.SharedMemoryBuilder); ok {
		var err error
		sharedMemory, err = sharedMemoryBuilder.BuildSharedMemory(ctx, l.transfer, workerType, l.cp)
		if err != nil {
			return nil, nil, xerrors.Errorf("failed to build custom shared memory, err: %w", err)
		}
	} else {
		if workerType == abstract.WorkerTypeSingleWorker {
			lgr.Infof("BuildTPP - factory calls shared_memory_for_async_tpp.NewLocal")
			sharedMemory = shared_memory.NewLocal(l.operation.OperationID)
		} else {
			lgr.Infof("BuildTPP - factory calls shared_memory_for_async_tpp.NewRemote")
			sharedMemory = shared_memory.NewRemote(l.cp, l.operation.OperationID, l.workerIndex)
		}
	}

	tablePartProviderGetter := table_part_provider.NewTPPGetter(
		ctx,
		lgr,
		inStorage,
		l.transfer.ID,
		l.operation.OperationID,
		l.workerIndex,
		sharedMemory,
	)
	var tablePartProviderSetter table_part_provider.AbstractTablePartProviderSetter
	if workerType == abstract.WorkerTypeSingleWorker || workerType == abstract.WorkerTypeMain {
		var err error
		tablePartProviderSetter, err = table_part_provider.NewTPPSetter(
			ctx,
			lgr,
			inStorage,
			l.transfer.Dst,
			tables,
			l.operation.OperationID,
			sharedMemory,
		)
		if err != nil {
			return nil, nil, xerrors.Errorf("failed to build TPPSetter, err: %w", err)
		}
	}

	return tablePartProviderGetter, tablePartProviderSetter, nil
}
