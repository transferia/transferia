package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/dustin/go-humanize"
	"github.com/jackc/pgconn"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgproto3/v2"
	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/library/go/core/xerrors/multierr"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/changeitem"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/errors/coded"
	error_codes "github.com/transferia/transferia/pkg/errors/codes"
	"github.com/transferia/transferia/pkg/format"
	"github.com/transferia/transferia/pkg/parsequeue"
	"github.com/transferia/transferia/pkg/providers/postgres/pgerrors"
	postgres_sequencer "github.com/transferia/transferia/pkg/providers/postgres/sequencer"
	"github.com/transferia/transferia/pkg/stats"
	sourcecheck "github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
	"github.com/transferia/transferia/pkg/util"
	backoffutil "github.com/transferia/transferia/pkg/util/backoff"
	"go.ytsaurus.tech/library/go/core/log"
)

type replication struct {
	logger          log.Logger
	conn            *pgxpool.Pool
	replConn        *mutexedPgConn
	metrics         stats.RegisteredSourceStats
	wal2jsonParser  *Wal2JsonParser
	error           chan error
	once            sync.Once
	config          *PgSource
	transferID      string
	schema          abstract.DBSchema
	altNames        map[abstract.TableID]abstract.TableID
	wg              sync.WaitGroup
	slotMonitor     *SlotMonitor
	stopCh          chan struct{}
	mutex           *sync.Mutex
	maxLsn          uint64
	slot            AbstractSlot
	pgVersion       PgVersion
	lastKeeperTime  time.Time
	includeCache    map[abstract.TableID]bool
	cp              coordinator.Coordinator
	sharedCtx       context.Context
	sharedCtxCancel context.CancelFunc
	changeProcessor *changeProcessor
	objects         *model.DataObjects
	sequencer       *postgres_sequencer.Sequencer
	objectsFilter   abstract.Includeable

	skippedTables map[abstract.TableID]bool

	sourceCheckMetrics *sourcecheck.Check
}

var pgFatalCode = map[string]bool{
	string(pgerrors.ErrcInternalError): true, // TM-1332
	string(pgerrors.ErrcUndefinedFile): true, // TM-2082
	// ErrcObjectNotInPrerequisiteState (55000) is handled separately with PostgresReplicationSlotInvalidated coded error
}

const BufferLimit = 16 * humanize.MiByte

func (p *replication) Run(sink abstract.AsyncSink) error {
	// level of parallelism combined with hardcoded buffer size in receiver(16mb) prevent OOM in parsequeue
	parseQ := parsequeue.NewWaitable(p.logger, 10, sink, p.WithIncludeFilter, p.ack)

	runErr := p.run(parseQ)

	parseQ.Close()
	queueErr := parseQ.Error()
	if runErr != nil && queueErr == nil {
		// Closing the queue can cancel the wait for a sink acknowledgment.
		if _, pending := p.sequencer.MinPendingLSN(); pending {
			// Leave the error unspecified so a source reply alone cannot clear a possible write failure.
			return xerrors.Errorf("WAL stream stopped with unconfirmed writes: %w", runErr)
		}
	}
	return walResult(runErr, queueErr)
}

func walResult(runErr, queueErr error) error {
	// A source reply cannot prove recovery if the queue also failed.
	if queueErr == nil && isReadConnectionLoss(runErr) {
		return coded.Errorf(error_codes.NetworkUnreachable, "PostgreSQL replication connection lost: %w", runErr)
	}
	return multierr.Combine(runErr, queueErr)
}

func (p *replication) run(parseQ parsequeue.WaitableQueue[[]abstract.ChangeItem]) error {
	p.wg.Add(1)
	go p.standbyStatus()

	var err error
	if err = p.reloadSchema(); err != nil {
		return xerrors.Errorf("failed to load schema: %w", err)
	}

	includedObjects := p.objects.GetIncludeObjects()
	if len(includedObjects) > 0 {
		includedObjects = append(includedObjects, p.config.AuxTables()...)
	}

	if p.objectsFilter, err = abstract.BuildIncludeableFromObjects(includedObjects, ProviderType); err != nil {
		return xerrors.Errorf("unable to build transfer data-objects: %w", err)
	}

	slotTroubleCh := p.slotMonitor.StartSlotMonitoring(p.config.SlotByteLagLimit)

	p.wg.Add(1)
	go p.receiver(parseQ, slotTroubleCh)
	select {
	case err := <-p.error:
		return err
	case <-p.stopCh:
		return nil
	}
}

func (p *replication) Stop() {
	p.once.Do(func() {
		close(p.stopCh)
		p.sharedCtxCancel()
		p.metrics.Close()
		p.sourceCheckMetrics.Close()
		if err := p.replConn.Close(context.Background()); err != nil {
			p.logger.Error("Cannot close replication connection", log.Error(err))
		}
		p.wg.Wait()
		p.slotMonitor.Close()
		p.wal2jsonParser.Close()
		p.conn.Close()
	})
}

func (p *replication) sendError(err error) {
	select {
	case p.error <- err:
		p.logger.Error("error, stop replication", log.Error(err))
	case <-p.stopCh:
		if err != nil {
			p.logger.Warn("error after replication stopped", log.Error(err))
		}
	}
}

func (p *replication) startProcessing(items []abstract.ChangeItem) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	if err := p.sequencer.StartProcessing(items); err != nil {
		return err
	}
	// Logical decoding can deliver transactions with decreasing LSNs.
	var maxLSNForMetrics uint64
	for _, item := range items {
		maxLSNForMetrics = max(maxLSNForMetrics, item.LSN)
	}
	if len(items) != 0 {
		p.metrics.StartWaitingForPositionConfirmation(stats.OrderedPosition(nil, maxLSNForMetrics))
	}
	return nil
}

// Called with p.mutex held. The last transaction can be fully delivered long
// before the next transaction makes its LSN safe to report to PostgreSQL.
func (p *replication) recordDelivery(committedLsn uint64) {
	p.maxLsn = committedLsn
	// When nothing remains, clear all ranges, including older, higher LSNs.
	confirmedForMetrics := uint64(math.MaxUint64)
	if pendingLSN, hasPending := p.sequencer.MinPendingLSN(); hasPending {
		if pendingLSN == 0 {
			return
		}
		confirmedForMetrics = pendingLSN - 1
	}
	p.metrics.ConfirmPosition(stats.OrderedPosition(nil, confirmedForMetrics))
}

func (p *replication) ack(data []abstract.ChangeItem, pushSt time.Time) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	if !util.IsOpen(p.stopCh) {
		return nil
	}

	if committedLsn, err := p.sequencer.Pushed(data); err != nil {
		logger.Log.Error("sequence of processed changeItems is incorrect", log.Error(err))
		return err
	} else {
		p.recordDelivery(committedLsn)
	}

	p.metrics.PushTime.RecordDuration(time.Since(pushSt))

	return nil
}

func (p *replication) WithIncludeFilter(items []abstract.ChangeItem) ([]abstract.ChangeItem, error) {
	var changes []abstract.ChangeItem
	inlcludeable := abstract.NewIntersectionIncludeable(p.objectsFilter, p.config)
	for _, change := range items {
		tableID := change.TableID()
		if _, ok := p.includeCache[tableID]; !ok {
			p.includeCache[tableID] = isTableOrParentIncluded(p.altNames, tableID, inlcludeable, p.config.collapseInheritTablesEnabled())
		}
		if p.includeCache[change.TableID()] {
			changes = append(changes, change)
		}
	}
	return changes, nil
}

func countPublisherMetrics(items []abstract.ChangeItem) (changeItems int64, parsedRows int64) {
	for _, item := range items {
		if item.IsSystemTable() {
			continue
		}
		changeItems++
		if item.IsRowEvent() {
			parsedRows++
		}
	}
	return changeItems, parsedRows
}

// isTableOrParentIncluded checks if table or its parent is explicitly included in source configuration
// or is a child of an included parent when CollapseInheritTables is enabled.
func isTableOrParentIncluded(altNames map[abstract.TableID]abstract.TableID, tableID abstract.TableID, includeable abstract.Includeable, collapseInheritTables bool) bool {
	if includeable.Include(tableID) {
		return true
	}
	if collapseInheritTables && altNames != nil {
		if parentID, ok := altNames[tableID]; ok {
			return includeable.Include(parentID)
		}
	}
	return false
}

func (p *replication) reloadSchema() error {
	p.logger.Info("Reloading schema")
	storage, err := NewStorage(p.config.ToStorageParams(nil)) // source includes all data transfer system tables
	if err != nil {
		return xerrors.Errorf("failed to create PostgreSQL storage object at source endpoint: %w", err)
	}
	defer storage.Close()
	storage.DisableViewsExtraction = true // exclude VIEWs. This is a nasty solution which should be replaced when an Accessor is introduced instead of the jack of all trades Storage

	tableMap, err := storage.TableListWithoutSkips(nil) // to collect 'child' tables, when CollapseInheritTables=true
	if err != nil {
		return xerrors.Errorf("failed to list tables (with schema) at source endpoint: %w", err)
	}

	dbSchema := tableMapToDBSchemaForTables(tableMap)
	p.schema = dbSchema

	dbSchemaToCheck, err := abstract.SchemaFilterByObjects(dbSchema, p.objects.GetIncludeObjects(), ProviderType)
	if err != nil {
		return xerrors.Errorf("failed to filter table list extracted from source by objects set in transfer: %w", err)
	}

	if p.config.collapseInheritTablesEnabled() {
		childParentMap, err := MakeChildParentMap(p.sharedCtx, p.conn)
		if err != nil {
			return xerrors.Errorf("failed while reading pg_inherits: %w", err)
		}
		p.altNames = childParentMap
	}

	if err := dbSchemaToCheck.CheckPrimaryKeys(p.config); err != nil {
		p.metrics.Fatal.Inc()
		return xerrors.Errorf("primary key check failed: %w", abstract.NewFatalError(err))
	}
	if err := coordinator.ReportFakePKey(p.cp, p.transferID, coordinator.FakePKeyStatusMessageCategory, dbSchemaToCheck.FakePkeyTables(p.config)); err != nil {
		return xerrors.Errorf("Cannot report transfer warning: %w", err)
	}

	conn, err := storage.Conn.Acquire(p.sharedCtx)
	if err != nil {
		return xerrors.Errorf("failed to acquire a connection from connection pool: %w", err)
	}
	defer conn.Release()

	changeProcessor, err := newChangeProcessor(conn.Conn(), p.schema, storage.sExTime, p.config, p.altNames)
	if err != nil {
		return xerrors.Errorf("unable to initialize change processor: %w", err)
	}

	p.changeProcessor = changeProcessor
	return nil
}

const FakeParentPKeyStatusMessageCategory string = "fake_primary_key_parent"

// tableMapToDBSchemaForTables converts one type of schema to another ONLY for tables (dropping VIEWs)
func tableMapToDBSchemaForTables(tableMap abstract.TableMap) abstract.DBSchema {
	result := make(abstract.DBSchema)
	for id, info := range tableMap {
		if info.IsView {
			continue
		}
		result[id] = info.Schema
	}
	return result
}

func (p *replication) standbyStatus() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	defer p.wg.Done()

	var lastLsn uint64

	for range ticker.C {
		select {
		case <-p.stopCh:
			return
		default:
		}
		p.mutex.Lock()
		copiedMaxLsn := p.maxLsn
		p.mutex.Unlock()

		if lastLsn != copiedMaxLsn {
			lastLsn = copiedMaxLsn
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute*5)
		statusUpdate := pglogrepl.StandbyStatusUpdate{
			WALWritePosition: pglogrepl.LSN(copiedMaxLsn),
			ReplyRequested:   p.sourceCheckMetrics.ReserveProbe(time.Now()),
		}
		if err := p.replConn.SendStandbyStatusUpdate(ctx, statusUpdate); err != nil {
			logger.Log.Warn("Unable to send standby status", log.Error(err))
		} else {
			p.logger.Infof("Heartbeat send %v", copiedMaxLsn)
		}
		if tracker, ok := p.slot.(*LsnTrackedSlot); ok && copiedMaxLsn > 0 {
			var restartLsn string
			if err := p.conn.QueryRow(ctx, SelectLsnForSlot, tracker.slotID).Scan(&restartLsn); err != nil {
				logger.Log.Warn("Unable to get restart lsn", log.Error(err))
			} else if err := tracker.Move(restartLsn); err != nil {
				logger.Log.Warn("Unable to move lsn", log.Error(err))
			}
		}
		cancel()
	}
}

func (p *replication) receiver(parseQ parsequeue.WaitableQueue[[]abstract.ChangeItem], slotTroubleCh <-chan error) {
	defer p.wg.Done()
	defer logger.Log.Info("Receiver stopped")
	var lastLsn uint64
	var cTime time.Time
	parsed := true
	var lastMessageTime time.Time
	var messageCounter int
	var data []*pglogrepl.XLogData
	bufferSize := model.BytesSize(0)
	for {
		select {
		case <-p.stopCh:
			logger.Log.Warn("Force stop")
			return
		case err := <-slotTroubleCh:
			p.logger.Error("Replication slotID error", log.Error(err))
			p.metrics.Fatal.Inc()
			p.sendError(err)
			return
		default:
		}
		p.metrics.Master.Set(1)

		backendMessage, err := p.replConn.ReceiveMessage(p.sharedCtx, p.slotMonitor, p.sourceCheckMetrics != nil)
		if err != nil {
			if xerrors.Is(err, context.Canceled) {
				return
			}
			var pgErr *pgconn.PgError
			if xerrors.As(err, &pgErr) && pgErr.Code == string(pgerrors.ErrcObjectNotInPrerequisiteState) {
				p.logger.Error("Replication slot invalidated", log.Error(err))
				p.metrics.Fatal.Inc()
				p.sendError(abstract.NewFatalError(coded.Errorf(error_codes.PostgresReplicationSlotInvalidated, "replication slot invalidated: %w", err)))
				return
			}
			if xerrors.As(err, &pgErr) && pgFatalCode[pgErr.Code] {
				p.logger.Error("Pg fatal error", log.Error(err))
				p.metrics.Fatal.Inc()
				p.sendError(abstract.NewFatalError(err))
				return
			}
			if pgerrors.IsPgError(err, pgerrors.ErrcAdminShutdown) {
				err = coded.Errorf(error_codes.PostgresSessionDurationTimeout, "Replication stopped due to session timeout/admin shutdown: %w", err)
			}
			p.logger.Warn("Connection dropped", log.Error(err))
			p.sendError(err)
			return
		}

		message, ok := backendMessage.(*pgproto3.CopyData)
		if !ok {
			// Happens when PostgreSQL sends an information message, like a warning
			continue
		}

		switch message.Data[0] {
		case pglogrepl.XLogDataByteID:
			xld, err := pglogrepl.ParseXLogData(message.Data[1:])
			if err != nil {
				p.sendError(xerrors.Errorf("unknown pg message: %w", err))
				return
			}
			messageCounter++
			p.metrics.Size.Add(int64(len(xld.WALData)))
			p.metrics.Count.Inc()
			p.metrics.DelayTime.RecordDuration(time.Since(xld.ServerTime))

			transactionComplete := string(xld.WALData) == "]}"
			shouldFlush := (bufferSize > BufferLimit) || transactionComplete

			if !parsed && bufferSize > BufferLimit {
				for !parsed {
					time.Sleep(time.Second)
					p.logger.Infof("buffer size too large while data inflight, throttle read: %v", format.SizeInt(int(bufferSize)))
				}
			}

			data = append(data, &xld)
			if shouldFlush && parsed {
				parsed = false
				go func(data []*pglogrepl.XLogData, messageCounter int) {
					defer func() {
						parsed = true
					}()
					var res []abstract.ChangeItem
					for _, d := range data {
						changeItems, err := p.parseWal2JsonChanges(d)
						if err != nil {
							p.sendError(xerrors.Errorf("Cannot parse logical replication message: %w", err))
							return
						}
						res = append(res, changeItems...)
					}
					if len(res) == 0 {
						return
					}
					if time.Since(lastMessageTime) > 5*time.Second {
						xldString := fmt.Sprintf("Wal: %s Time: %s Lag: %d", xld.WALStart, xld.ServerTime, uint64(xld.ServerWALEnd-xld.WALStart))
						p.logger.Infof(
							"Read rows %v %v (oldest %v newest %v count %d)",
							xldString,
							humanize.Bytes(uint64(len(xld.WALData))),
							time.Unix(0, int64(res[0].CommitTime)),
							time.Unix(0, int64(res[len(res)-1].CommitTime)),
							messageCounter,
						)
						lastMessageTime = time.Now()
					}
					// count publisher metrics for included items only. count it here to not rely
					// on the parsequeue
					included, err := p.WithIncludeFilter(res)
					if err != nil {
						p.sendError(xerrors.Errorf("unable to apply include filter: %w", err))
						return
					}

					changeItems, parsedRows := countPublisherMetrics(included)
					if changeItems > 0 {
						p.metrics.ChangeItems.Add(changeItems)
					}
					if parsedRows > 0 {
						p.metrics.Parsed.Add(parsedRows)
					}

					if err = p.startProcessing(res); err != nil {
						p.sendError(xerrors.Errorf("unable to start processing: %w", err))
						return
					}
					if err = parseQ.Add(res); err != nil {
						p.sendError(xerrors.Errorf("unable to add to pusher q: %w", err))
						return
					}
					cTime = time.Unix(0, int64(res[0].CommitTime))
				}(data, messageCounter)
				data = []*pglogrepl.XLogData{}
				bufferSize = 0
				messageCounter = 0
			} else {
				bufferSize += model.BytesSize(len(xld.WALData))
			}
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			p.mutex.Lock()
			copiedMaxLsn := p.maxLsn
			p.mutex.Unlock()

			if lastLsn != copiedMaxLsn {
				p.logger.Infof("Heartbeat %v at %v", copiedMaxLsn, cTime)
				lastLsn = copiedMaxLsn
			}
		}
	}
}

func (p *replication) parseWal2JsonChanges(xld *pglogrepl.XLogData) ([]abstract.ChangeItem, error) {
	st := time.Now()
	items, err := p.wal2jsonParser.Parse(xld.WALData)
	if err != nil {
		logger.Log.Error("Cannot parse wal2json message", log.Error(err), log.String("data", walDataSample(xld.WALData)))
		return nil, coded.Errorf(error_codes.PostgresWal2JSONParseFailed, "Cannot parse wal2json message: %w", err)
	}
	includeableFilter := abstract.NewIntersectionIncludeable(p.objectsFilter, p.config)
	if err := validateChangeItemsPtrs(items); err != nil {
		p.logger.Error(err.Error())
		//nolint:descriptiveerrors
		return nil, err
	}
	changes := make([]abstract.ChangeItem, 0, 1)
	for i, item := range items {
		if item.Kind == abstract.PgLogicalMessageKind {
			p.logger.Info("skipping message emmited with pg_logical_emit_message", log.Any("message", item))
			continue
		}

		changeItem := item.toChangeItem()
		tableID := changeItem.TableID()
		if err := abstract.ValidateChangeItem(&changeItem); err != nil {
			logger.Log.Error(err.Error())
		}
		if p.skippedTables[tableID] {
			p.logger.Debug("skipping WAL change for a table on the skip list", log.String("table", tableID.String()))
			continue
		}
		if !p.changeProcessor.hasSchemaForTable(tableID) {
			if p.config.collapseInheritTablesEnabled() {
				parentID, err := p.changeProcessor.resolveParentTable(p.sharedCtx, p.conn, tableID)
				if xerrors.Is(err, pgx.ErrNoRows) {
					p.skippedTables[tableID] = true
					p.logger.Warn(
						"unable to load table information, skipping WAL changes for this table",
						log.String("table", tableID.String()),
						log.Error(err),
					)
					continue
				}
				if err != nil {
					return nil, xerrors.Errorf("unable to resolve parent for table %s: %w", tableID.Fqtn(), err)
				}
				if !isTableOrParentIncluded(p.altNames, parentID, includeableFilter, p.config.collapseInheritTablesEnabled()) {
					p.skippedTables[tableID] = true // to prevent next time resolve for parent
					p.logger.Warn(
						"skipping changes for a table, since itself or its parent is not included",
						log.String("table", tableID.String()),
						log.String("parent_table", parentID.String()),
					)
					continue
				}
				// set schema like parent table
				changeItem.SetTableSchema(p.changeProcessor.schemasToEmit[parentID])
				changeItem.SetTableID(parentID)
			}
			if len(p.changeProcessor.resolvedParents) != 0 {
				if _, ok := p.changeProcessor.resolvedParents[tableID]; !ok {
					if err := p.reloadSchema(); err != nil {
						return nil, xerrors.Errorf("failed to reload schema: %w", abstract.NewFatalError(err))
					}
				}
			}
			if !p.changeProcessor.hasSchemaForTable(changeItem.TableID()) {
				if !p.config.IgnoreUnknownTables {
					return nil, coded.Errorf(error_codes.PostgresTableSchemaUnavailable, "failed to load schema for a table %s added after replication had started", tableID.String())
				}
				p.logger.Warn("failed to get a schema for a table added after replication started, skipping changes for this table", log.String("table", tableID.String()))
				p.skippedTables[tableID] = true
				continue
			}
		}
		lsn, counter := xld.WALStart, i
		if p.wal2jsonParser.includeTransactionPosition {
			if item.LSN == 0 {
				return nil, xerrors.Errorf("missing PostgreSQL transaction position for %s at WAL LSN %d", tableID.Fqtn(), xld.WALStart)
			}
			// Only needed when resuming a transfer that never wrote a transaction checkpoint.
			changeItem.QueueMessageMeta.SourcePositionV2 = &changeitem.QueuePosition{Offset: uint64(lsn), Index: counter}
			lsn, counter = pglogrepl.LSN(item.LSN), item.Counter
		}
		if err := p.changeProcessor.fixupChange(&changeItem, item.ColumnTypeOIDs, item.OldKeys.KeyTypeOids, counter, lsn); err != nil {
			//nolint:descriptiveerrors
			return nil, err
		}
		p.metrics.StartWaitingForPositionConfirmation(stats.OrderedPosition(nil, changeItem.LSN))

		if err := abstract.ValidateChangeItem(&changeItem); err != nil {
			logger.Log.Error(err.Error())
		}
		changes = append(changes, changeItem)
	}
	if p.pgVersion.Is9x {
		p.lastKeeperTime = assignKeeperLag(items, p.config.SlotID, p.lastKeeperTime)
	}

	p.metrics.DecodeTime.RecordDuration(time.Since(st))
	return changes, nil
}

func newReplicationPublisher(
	version PgVersion,
	connConfig *pgx.ConnConfig,
	slot AbstractSlot,
	wal2jsonArgs wal2jsonArguments,
	stats *stats.SourceStats,
	source *PgSource,
	transferID string,
	lgr log.Logger,
	cp coordinator.Coordinator,
	objects *model.DataObjects,
	includeTransactionPosition bool,
) (abstract.Source, error) {
	var rb util.Rollbacks
	defer rb.Do()
	sourceCheckMetrics := stats.SourceChecks().RegisterSource()
	rb.Add(sourceCheckMetrics.Close)

	connPool, err := NewPgConnPool(connConfig, lgr)
	if err != nil {
		return nil, xerrors.Errorf("unable to create conn pool: %w", err)
	}
	rb.Add(connPool.Close)

	replConn, err := startReplication(connConfig, version, source.SlotID, wal2jsonArgs, lgr, sourceCheckMetrics)
	if trackedSlot, ok := slot.(*LsnTrackedSlot); ok && pgerrors.IsPgError(err, pgerrors.ErrcObjectNotInPrerequisiteState) {
		// Check invalidation on the primary resolved for START_REPLICATION.
		restored, restoreErr := trackedSlot.restoreRowsRemovedSlot(context.Background(), connPool)
		if restoreErr != nil {
			return nil, xerrors.Errorf("failed to recover replication slot %q: %w", source.SlotID, errors.Join(errReplicationSlotRecovery, restoreErr, err))
		}
		if restored {
			replConn, err = startReplication(connConfig, version, source.SlotID, wal2jsonArgs, lgr, sourceCheckMetrics)
			if err != nil {
				return nil, xerrors.Errorf("failed to start replication after restoring slot %q: %w", source.SlotID, errors.Join(errReplicationSlotRecovery, err))
			}
			lgr.Info("Started replication after rows_removed slot recovery",
				log.String("slot", source.SlotID), log.String("invalidation_reason", "rows_removed"),
				log.String("pg_host", connConfig.Host))
		}
	}
	if err != nil {
		return nil, xerrors.Errorf("unable to start replication: %w", err)
	}
	rb.Add(func() {
		if err := replConn.Close(context.Background()); err != nil {
			lgr.Error("Cannot close replication connection", log.Error(err))
		}
	})
	rb.Cancel()
	ctx, cancel := context.WithCancel(context.Background())
	return &replication{
		logger:          lgr,
		conn:            connPool,
		replConn:        replConn,
		metrics:         stats.BuildRegisteredSourceStats(),
		wal2jsonParser:  newWal2JSONParser(includeTransactionPosition),
		error:           make(chan error, 1),
		once:            sync.Once{},
		config:          source,
		transferID:      transferID,
		schema:          nil,
		altNames:        nil,
		wg:              sync.WaitGroup{},
		slotMonitor:     NewSlotMonitor(connPool, source.SlotID, source.Database, stats, lgr),
		stopCh:          make(chan struct{}),
		mutex:           new(sync.Mutex),
		maxLsn:          0,
		slot:            slot,
		pgVersion:       version,
		lastKeeperTime:  time.Now(),
		includeCache:    map[abstract.TableID]bool{},
		cp:              cp,
		changeProcessor: nil,
		sharedCtx:       ctx,
		sharedCtxCancel: cancel,
		objects:         objects,
		sequencer:       postgres_sequencer.NewSequencer(),
		objectsFilter:   nil,

		skippedTables: make(map[abstract.TableID]bool),

		sourceCheckMetrics: sourceCheckMetrics,
	}, nil
}

func startReplication(
	connConfig *pgx.ConnConfig,
	version PgVersion,
	slotName string,
	wal2jsonArgs wal2jsonArguments,
	lgr log.Logger,
	sourceCheckMetrics *sourcecheck.Check,
) (*mutexedPgConn, error) {
	curTry, maxTries := 0, 5
	operation := func() (*mutexedPgConn, error) {
		curTry++
		var rb util.Rollbacks
		defer rb.Do()
		rConnConfig := makeReplicationConnConfig(connConfig.Config, version)
		startWALReadMetrics := prepareWALReadMetrics(rConnConfig, sourceCheckMetrics)
		rConn, err := newReplicationConnection(rConnConfig, lgr)
		if err != nil {
			// Protocol violation, means that database do not accept replication protocol. Do not retry this case.
			if strings.Contains(err.Error(), string(pgerrors.ErrcProtocolViolation)) {
				//nolint:descriptiveerrors
				return nil, backoff.Permanent(err)
			}
			// Too many connections (SQLSTATE 53300)
			var pgErr *pgconn.PgError
			if xerrors.As(err, &pgErr) && pgErr.Code == string(pgerrors.ErrcTooManyConnections) {
				return nil, coded.Errorf(error_codes.PostgresTooManyConnections, "error establishing replication connection: %w", err)
			}
			// SSL handshake failures often come wrapped without PgError during replication handshake
			if util.ContainsAnySubstrings(err.Error(), "certificate verify failed", "SSL error: certificate verify failed") {
				return nil, coded.Errorf(error_codes.PostgresSSLVerifyFailed, "error establishing replication connection: %w", err)
			}
			// classify a common case when replication is not allowed by server config/pg_hba
			// NOTE: pgx often returns this as a non-PgError during connection handshake,
			// so there is no reliable SQLSTATE to match here; textual match is used intentionally.
			if strings.Contains(err.Error(), "no pg_hba.conf entry for replication connection") || strings.Contains(err.Error(), "replication connection") {
				return nil, coded.Errorf(error_codes.PostgresReplicationConnectionNotAllowed, "error establishing replication connection: %w", err)
			}
			return nil, xerrors.Errorf("error establishing replication connection: %w", pgerrors.Wrap(err))
		}
		rb.Add(func() {
			if err := rConn.Close(context.Background()); err != nil {
				lgr.Error("Cannot close replication connection", log.Error(err))
			}
		})

		lgr.Infof("Start replication process with args: %v", wal2jsonArgs)
		err = rConn.StartReplication(context.Background(), slotName, 0, pglogrepl.StartReplicationOptions{
			Timeline:   -1,
			Mode:       pglogrepl.LogicalReplication,
			PluginArgs: wal2jsonArgs.toReplicationFormat(),
		})
		if err != nil {
			defer lgr.Warn("Cannot start replication via replication connection", log.Error(err))
			// usually that means slot has been invalidated by some condition (e.g. max_slot_wal_keep_size setting or smth)
			if strings.Contains(err.Error(), "SQLSTATE 55000") {
				//nolint:descriptiveerrors
				return nil, backoff.Permanent(abstract.NewFatalError(
					coded.Errorf(error_codes.PostgresReplicationSlotInvalidated, "cannot start replication via replication connection: %w", err)))
			}
			// wal2json is not in output_plugin_libraries (SQLSTATE 42501), retrying is pointless
			if strings.Contains(err.Error(), "may not be used as an output plugin") {
				//nolint:descriptiveerrors
				return nil, backoff.Permanent(abstract.NewFatalError(
					coded.Errorf(error_codes.PostgresOutputPluginNotAllowed, "cannot start replication via replication connection: %w", err)))
			}
			// object_in_use code means some other process is reading the slot
			// nobody is expected to read transfer slot so most common case of this error is stale transfer process
			if strings.Contains(err.Error(), "SQLSTATE 55006") {
				// map to coded error for UI/linking
				err = coded.Errorf(error_codes.PostgresObjectInUse, "Replication slot is in use: %w", err)
				if curTry == maxTries {
					lgr.Warn("Last retry but slot still occupied, terminating reader")
					tryKillSlotReader(rConn, slotName, lgr)
				} else {
					lgr.Infof("Slot occupied on try %d of %d, waiting...", curTry, maxTries)
				}
			}
			//nolint:descriptiveerrors
			return nil, err
		}
		startWALReadMetrics()
		rb.Cancel()
		return rConn, nil
	}
	return backoff.RetryNotifyWithData(
		operation,
		backoff.WithMaxRetries(backoff.NewConstantBackOff(15*time.Second), uint64(maxTries)),
		backoffutil.LogWarnWithLogger(context.Background(), lgr, "cannot start replication"),
	)
}

func prepareWALReadMetrics(config *pgconn.Config, check *sourcecheck.Check) func() {
	if check == nil {
		return func() {}
	}
	type walReader struct{ io.Reader }
	var _ io.Reader = (*walReader)(nil)
	var readerForMetrics *walReader
	buildFrontend := config.BuildFrontend
	config.BuildFrontend = func(reader io.Reader, writer io.Writer) pgconn.Frontend {
		readerForMetrics = &walReader{reader}
		return buildFrontend(readerForMetrics, writer)
	}
	return func() {
		// START_REPLICATION has returned CopyBothResponse. The connection is still
		// owned by the startup goroutine, so the frontend's reader can switch here.
		readerForMetrics.Reader = check.ObserveReads(readerForMetrics.Reader)
		check.RecordResponse()
	}
}

func makeReplicationConnConfig(srcConfig pgconn.Config, version PgVersion) *pgconn.Config {
	// It's important to copy config before mutating RuntimeParams
	// otherwise those params may accidentaly be shared among different connection (pools)
	rConnConfig := srcConfig.Copy()
	if rConnConfig.RuntimeParams == nil {
		rConnConfig.RuntimeParams = make(map[string]string)
	}
	if !version.Is9x && !version.Is10x && !version.Is11x {
		rConnConfig.RuntimeParams["options"] = "-c wal_sender_timeout=3600000"
	}
	rConnConfig.RuntimeParams["replication"] = "database"
	return rConnConfig
}

func tryLogConnTcpSettings(conn *pgconn.PgConn, lgr log.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rr := conn.Exec(ctx, `SELECT
		current_setting('tcp_keepalives_idle'),
		current_setting('tcp_keepalives_interval'),
		current_setting('tcp_keepalives_count'),
		current_setting('tcp_user_timeout')`)
	results, err := rr.ReadAll()
	if err != nil {
		lgr.Warn("Unable to select TCP connection settings", log.Error(err))
		return
	}
	if len(results) != 1 || len(results[0].Rows) != 1 || len(results[0].Rows[0]) != 4 {
		lgr.Warn("Got not expected TCP settings", log.Any("results", results))
		return
	}
	row := results[0].Rows[0]
	lgr.Info("Got TCP connection settings",
		log.String("tcp_keepalives_idle", string(row[0])),
		log.String("tcp_keepalives_interval", string(row[1])),
		log.String("tcp_keepalives_count", string(row[2])),
		log.String("tcp_user_timeout", string(row[3])),
	)
}

func newReplicationConnection(rConnConfig *pgconn.Config, lgr log.Logger) (*mutexedPgConn, error) {
	rConnRaw, err := pgconn.ConnectConfig(context.TODO(), rConnConfig)
	if err != nil {
		return nil, err
	}
	tryLogConnTcpSettings(rConnRaw, lgr)
	return newMutexedPgConn(rConnRaw), nil
}

func tryKillSlotReader(conn *mutexedPgConn, slotName string, lgr log.Logger) {
	sql := fmt.Sprintf(`SELECT PG_TERMINATE_BACKEND(active_pid) FROM pg_replication_slots
WHERE slot_name = '%v' AND active_pid IS NOT NULL;`, slotName)
	reader := conn.Exec(context.Background(), sql)
	if _, readerErr := reader.ReadAll(); readerErr != nil {
		lgr.Warn(fmt.Sprintf("Unable to terminate reader for slot %s", slotName), log.Error(readerErr))
	} else {
		lgr.Infof("Reader for slot %s has been terminated", slotName)
	}
}
