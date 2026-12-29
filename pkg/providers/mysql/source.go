package mysql

import (
	"context"
	"crypto/tls"
	"fmt"
	"hash/fnv"
	"strings"
	"sync"
	"time"

	mysql_driver "github.com/go-mysql-org/go-mysql/mysql"
	mysql_replication "github.com/go-mysql-org/go-mysql/replication"
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/library/go/core/xerrors/multierr"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/changeitem"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	mysql_unmarshaller_replication "github.com/transferia/transferia/pkg/providers/mysql/unmarshaller/replication"
	"github.com/transferia/transferia/pkg/stats"
	"github.com/transferia/transferia/pkg/util"
	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/library/go/core/log/compat/golog"
)

func init() {
	golog.SetLevel(log.FatalLevel)
}

type binlogHandler struct {
	decodeValue      UnmarshallerF
	queue            binlogQueue
	delivery         binlogDelivery
	logger           log.Logger
	metrics          stats.RegisteredSourceStats
	bufferLimit      uint32
	config           *MysqlSource
	connectionParams *ConnectionParams
	tracker          *Tracker
	hasSystemDDL     bool
	expressions      map[string]string
	requiredCols     map[string]map[string]bool
	canal            *Canal
}

func (h *binlogHandler) Close() error {
	h.metrics.Close()
	return h.tracker.Close()
}

func (h *binlogHandler) OnRotate(rotateEvent *mysql_replication.RotateEvent) error {
	h.logger.Info("rotate", log.Any("event", rotateEvent))
	return nil
}

func (h *binlogHandler) OnTableChanged(schema string, table string) error {
	h.logger.Warnf("DDL detected on %v.%v", schema, table)
	return nil
}

func (h *binlogHandler) OnGTID(gtid mysql_driver.GTIDSet) error {
	return nil
}

func (h *binlogHandler) OnPosSynced(pos mysql_driver.Position, set mysql_driver.GTIDSet, force bool) error {
	h.logger.Debug("OnPosSynced", log.Any("event", set), log.Any("position", pos), log.Any("force", force))
	h.queue.syncPosition(pos, set)
	return nil
}

func (h *binlogHandler) OnDDL(nextPos mysql_driver.Position, queryEvent *mysql_replication.QueryEvent) error {
	return h.onRoutedDDL(nextPos, queryEvent, nil)
}

func (h *binlogHandler) onRoutedDDL(nextPos mysql_driver.Position, queryEvent *mysql_replication.QueryEvent, tables []abstract.TableID) error {
	if strings.Contains(string(queryEvent.Query), "create table if not exists __tm_keeper (") ||
		strings.Contains(string(queryEvent.Query), "create table if not exists __tm_gtid_keeper (") {

		if h.hasSystemDDL {
			return nil
		}
		h.hasSystemDDL = true
	}
	h.metrics.StartWaitingForPositionConfirmation(
		stats.OrderedPosition(nil, CalculateLSN(nextPos.Name, uint64(nextPos.Pos))),
	)
	h.logger.Warn("DDL Query", log.Any("query", string(queryEvent.Query)), log.Any("position", nextPos))
	execTS := time.Now()
	txSequence := nextPos.Pos
	gtidID := ""
	if gtid := h.canal.SyncedGTIDSet(); gtid != nil {
		hash := fnv.New32()
		_, _ = hash.Write([]byte(gtid.String()))
		txSequence = hash.Sum32()
		gtidID = gtid.String()
		h.logger.Infof("on ddl for TX:%v (%v): %v", gtid.String(), txSequence, string(queryEvent.Query))
	}
	ddl := abstract.ChangeItem{
		ID:               txSequence,
		LSN:              0,
		CommitTime:       uint64(execTS.UnixNano()),
		Counter:          0,
		Kind:             abstract.DDLKind,
		Schema:           "",
		Table:            "",
		PartID:           "",
		ColumnNames:      []string{"query"},
		ColumnValues:     []interface{}{string(queryEvent.Query)},
		TableSchema:      abstract.NewTableSchema([]abstract.ColSchema{{}}),
		OldKeys:          abstract.EmptyOldKeys(),
		Size:             abstract.RawEventSize(uint64(len(queryEvent.Query))),
		TxID:             gtidID,
		Query:            "",
		QueueMessageMeta: changeitem.QueueMessageMeta{TopicName: "", PartitionNum: 0, Offset: 0, Index: 0, SourcePositionV2: nil},
	}
	h.metrics.ChangeItems.Inc()
	return h.delivery.DeliverDDL(ddl, string(queryEvent.Schema), tables)
}

func (h *binlogHandler) OnXID(nextPos mysql_driver.Position) error {
	h.logger.Debug("OnXID", log.Any("position", nextPos))
	return nil
}

func (h *binlogHandler) OnRow(event *RowsEvent) error {
	h.metrics.StartWaitingForPositionConfirmation(
		stats.OrderedPosition(nil, CalculateLSN(h.canal.SyncedPosition().Name, uint64(event.Header.LogPos))),
	)
	if err := h.queue.waitForCapacity(h.canal.Ctx(), h.bufferLimit, h.logger); err != nil {
		return xerrors.Errorf("failed to buffer binlog event: %w", err)
	}
	h.logger.Debugf("input row %v", event.Header)
	h.metrics.Size.Add(int64(event.Header.EventSize))
	h.metrics.Count.Inc()
	start := time.Now()
	if err := CastRowsToDT(event, h.connectionParams.Location, h.decodeValue); err != nil {
		return xerrors.Errorf("failed to cast mysql binlog event: %w", err)
	}

	reqCols, err := h.getRequiredCols(event.Table.Schema, event.Table.Name)
	if err != nil {
		return xerrors.Errorf("failed to get required columns: %w", err)
	}
	schEvent := newSchematizedRowsEvent(event, h.expressions, reqCols)

	lsn := CalculateLSN(h.canal.SyncedPosition().Name, uint64(event.Header.LogPos))
	txSequence := event.Header.Timestamp
	gtidStr := ""
	if gtid := h.canal.SyncedGTIDSet(); gtid != nil {
		hash := fnv.New32()
		_, _ = hash.Write([]byte(gtid.String()))
		gtidStr = gtid.String()
		txSequence = hash.Sum32()
		h.logger.Debugf("on row for TX:%v (%v) with %v changes", gtid.String(), txSequence, len(event.Data.Rows))
	}

	res, err := schEvent.changes(txSequence, lsn, gtidStr)
	if err != nil {
		h.metrics.Unparsed.Add(int64(len(event.Data.Rows)))
		return err
	}

	if err := abstract.ValidateChangeItems(res); err != nil {
		h.logger.Error("failed to validate ChangeItems", log.Error(err))
		return xerrors.Errorf("failed to validate ChangeItems: %w", err)
	}
	h.metrics.DecodeTime.RecordDuration(time.Since(start))
	h.metrics.ChangeItems.Add(int64(len(res)))
	for _, ci := range res {
		if ci.IsRowEvent() {
			h.metrics.Parsed.Inc()
		}
	}
	h.logger.Debugf("add commit %v from %v", event.Header.EventType, time.Unix(int64(event.Header.Timestamp), 0))
	h.queue.enqueue(res, event.Header.EventSize)
	return nil
}

func (h *binlogHandler) String() string {
	return fmt.Sprintf("%v_%v", h.connectionParams.ClusterID, h.config.ServerID)
}

func (h *binlogHandler) getRequiredCols(schema, table string) (map[string]bool, error) {
	name := fmt.Sprintf("`%s`.`%s`", schema, table)
	if sc, ok := h.requiredCols[name]; ok {
		return sc, nil
	}
	r, err := h.canal.Execute(fmt.Sprintf("show full columns from `%s`.`%s`", schema, table))
	if err != nil {
		return nil, xerrors.Errorf("failed to execute column list SQL query: %w", err)
	}

	s := map[string]bool{}
	for i := 0; i < r.RowNumber(); i++ {
		col, _ := r.GetString(i, 0)
		req, _ := r.GetString(i, 3)
		s[col] = req == "NO"
	}
	h.requiredCols[name] = s

	return s, nil
}

type publisher struct {
	logger          log.Logger
	metrics         core_metrics.Registry
	deliveryCtx     context.Context
	cancelDelivery  context.CancelFunc
	once            sync.Once
	canal           *Canal
	handler         *binlogHandler
	tracker         *Tracker
	config          *MysqlSource
	transferID      string
	gtidReplication bool
	cp              coordinator.Coordinator
	objects         *model.DataObjects
	storage         *Storage
}

func (p *publisher) Run(sink abstract.AsyncSink) error {
	tables := excludeReservedTables(p.config, reservedBinlogTables)
	return p.run(context.Background(), tables, &standardDelivery{
		sink:            sink,
		queue:           &p.handler.queue,
		ctx:             p.deliveryCtx,
		interval:        p.config.ReplicationFlushInterval,
		logger:          p.logger,
		metrics:         p.handler.metrics,
		gtidReplication: p.gtidReplication,
	})
}

func (p *publisher) run(ctx context.Context, tables abstract.Includeable, delivery binlogDelivery) error {
	defer p.Stop()
	if p.stopped() {
		return nil
	}
	sch, err := loadSchemaWithKeys(ctx, p.storage.DB, p.storage.keys, false, p.storage.database)
	if err != nil {
		return xerrors.Errorf("failed to load schema: %w", err)
	}
	sch, err = abstract.SchemaFilterByObjects(sch, p.objects.GetIncludeObjects(), ProviderType)
	if err != nil {
		return xerrors.Errorf("schema filter failed: %w", err)
	}
	if err := sch.CheckPrimaryKeys(tables); err != nil {
		p.handler.metrics.Fatal.Inc()
		return abstract.NewFatalError(err)
	}
	if err := coordinator.ReportFakePKey(p.cp, p.transferID, coordinator.FakePKeyStatusMessageCategory, sch.FakePkeyTables(tables)); err != nil {
		return xerrors.Errorf("failed to report transfer warning: %w", err)
	}

	p.handler.expressions = map[string]string{}
	for _, table := range sch {
		for _, column := range table.Columns() {
			if column.Expression != "" {
				p.handler.expressions[fmt.Sprintf("%v.%v", column.TableName, column.ColumnName)] = column.Expression
			}
		}
	}
	p.handler.delivery = delivery
	finished := p.startFlusher()
	streamErr := p.stream()
	return p.finish(streamErr, finished)
}

func (p *publisher) startFlusher() <-chan flushResult {
	finished := make(chan flushResult, 1)
	go func() {
		finished <- p.flusher()
		// Interrupt an active reader, but don't turn a read error into
		// an explicit stop while stream is returning it.
		if p.canal.Ctx().Err() == nil {
			// A CDC reader may be waiting in DeliverDDL for a queue we no longer drain.
			p.cancelDelivery()
			p.canal.cancel()
		}
	}()
	return finished
}

func (p *publisher) finish(streamErr error, finished <-chan flushResult) error {
	// Also wake an idle flusher if reading the initial checkpoint failed
	// before Canal.run could cancel its context.
	p.canal.cancel()
	deliveryErr := p.handler.delivery.Finish(finished)
	if deliveryErr != nil {
		deliveryErr = xerrors.Errorf("flusher error: %w", deliveryErr)
	}
	// Either failure can be fatal and must prevent an automatic restart.
	return multierr.Combine(streamErr, deliveryErr)
}

func (p *publisher) stream() error {
	checkpoint := checkpointFor(p.tracker, p.canal.cfg.Flavor, p.gtidReplication)
	start, err := checkpoint.readStart()
	if err != nil {
		return err
	}
	if err := start(p.canal); err != nil {
		var mErr *mysql_driver.MyError
		if xerrors.As(util.Unwrap(err), &mErr) && mErr.Code == mysql_driver.ER_MASTER_FATAL_ERROR_READING_BINLOG {
			p.logger.Error("fatal canal error", log.Error(mErr))
			wrapped := wrapReplicationError(err)
			if !abstract.IsFatal(wrapped) {
				wrapped = abstract.NewFatalError(wrapped)
			}
			return xerrors.Errorf("fatal canal error (binlog): %w", wrapped)
		}
		if p.handler.delivery.IsStopError(err) {
			p.logger.Info("publisher was stopped, exiting...")
			return nil
		}
		p.logger.Error("canal run failed", log.Error(err))
		return xerrors.Errorf("failed to run canal: %w", wrapReplicationError(err))
	}
	return nil
}

func (p *publisher) stopped() bool {
	return p.deliveryCtx.Err() != nil
}

func (p *publisher) Stop() {
	p.once.Do(func() {
		p.cancelDelivery()
		if err := p.handler.Close(); err != nil {
			p.logger.Error("failed to close binlog handler", log.Error(err))
		}
		p.canal.Close()
		p.storage.Close()
	})
}

func NewSource(src *MysqlSource, transferID string, objects *model.DataObjects, logger log.Logger, registry core_metrics.Registry, cp coordinator.Coordinator, failOnDecimal bool, sourceStats *stats.SourceStats) (abstract.Source, error) {
	return newSourceWithLocation(src, transferID, objects, logger, registry, cp, failOnDecimal, sourceStats, nil)
}

// An override applies only to this binlog reader. SQL filters keep the source time zone.
func newSourceWithLocation(
	src *MysqlSource,
	transferID string,
	objects *model.DataObjects,
	logger log.Logger,
	registry core_metrics.Registry,
	cp coordinator.Coordinator,
	failOnDecimal bool,
	sourceStats *stats.SourceStats,
	location *time.Location,
) (abstract.Source, error) {
	options := newPublisherOptions(standardTableKeys{useFake: src.UseFakePrimaryKey}, location)
	p, err := newPublisher(context.Background(), src, transferID, objects, logger, registry, cp, failOnDecimal, sourceStats, options)
	if err != nil {
		return nil, err
	}
	return p, nil
}

func newPublisher(
	ctx context.Context,
	src *MysqlSource,
	transferID string,
	objects *model.DataObjects,
	logger log.Logger,
	registry core_metrics.Registry,
	cp coordinator.Coordinator,
	failOnDecimal bool,
	sourceStats *stats.SourceStats,
	options publisherOptions,
) (*publisher, error) {
	var rollbacks util.Rollbacks
	defer rollbacks.Do()

	connectionParams, err := NewConnectionParams(src.ToStorageParams())
	if err != nil {
		return nil, xerrors.Errorf("failed to create connection params: %w", err)
	}

	if options.location != nil {
		connectionParams.Location = options.location
	}

	storage, err := newStorageWithKeys(ctx, src.ToStorageParams(), registry, options.keys)
	if err != nil {
		return nil, xerrors.Errorf("failed to create storage: %w", err)
	}
	rollbacks.Add(storage.Close)

	flavor, _, err := CheckMySQLVersion(storage)
	if err != nil {
		return nil, xerrors.Errorf("unable to check MySQL version: %w", err)
	}

	config := new(Config)

	// default settings
	config.Charset = "utf8"
	config.Flavor = flavor
	config.HeartbeatPeriod = 200 * time.Millisecond
	config.ReadTimeout = 3 * time.Second
	config.UseDecimal = true // Avoid losing precision when transferring MySQL decimal values: TM-1197
	config.MaxReconnectAttempts = 5

	// user settings
	config.Addr = fmt.Sprintf("%v:%v", decorateIPv6HostWithBraces(connectionParams.Host), connectionParams.Port)
	config.User = connectionParams.User
	config.Password = connectionParams.Password
	config.TimestampStringLocation = connectionParams.Location
	config.ServerID = src.ServerID
	config.FailOnDecimal = failOnDecimal
	includeObjects, err := abstract.BuildIncludeMap(objects.GetIncludeObjects(), ProviderType)
	if err != nil {
		return nil, abstract.NewFatalError(xerrors.Errorf("to build exclude map: %w", err))
	}
	classify := options.classifier(src, includeObjects)

	if connectionParams.TLS {
		certPool, err := CreateCertPool(connectionParams.CertPEMFile, connectionParams.RootCAFiles)
		if err != nil {
			return nil, xerrors.Errorf("failed to configure TLS: %w", err)
		}
		tlsConfig := new(tls.Config)
		tlsConfig.InsecureSkipVerify = true
		tlsConfig.RootCAs = certPool
		config.TLSConfig = tlsConfig
	}

	canal, err := newCanal(config, sourceStats.SourceChecks(), classify)
	if err != nil {
		return nil, xerrors.Errorf("failed to create canal: %w", err)
	}
	canal.keys = storage.keys
	rollbacks.Add(func() { canal.Close() })

	tr, err := NewTracker(src, transferID, cp)
	if err != nil {
		return nil, xerrors.Errorf("failed to create tracker: %w", err)
	}
	decodeValue := mysql_unmarshaller_replication.UnmarshalHetero
	if src.IsHomo {
		decodeValue = mysql_unmarshaller_replication.UnmarshalHomo
	}
	handler := &binlogHandler{
		decodeValue: decodeValue,
		queue: binlogQueue{
			mu:       sync.Mutex{},
			items:    nil,
			size:     0,
			position: mysql_driver.Position{Name: "", Pos: 0},
			gtid:     nil,
		},
		delivery:         nil,
		logger:           logger,
		metrics:          sourceStats.BuildRegisteredSourceStats(),
		bufferLimit:      src.BufferLimit,
		config:           src,
		connectionParams: connectionParams,
		tracker:          tr,
		hasSystemDDL:     false,
		expressions:      nil,
		requiredCols:     map[string]map[string]bool{},
		canal:            canal,
	}
	rollbacks.Add(func() {
		if err := handler.Close(); err != nil {
			logger.Error("failed to close binlog handler", log.Error(err))
		}
	})

	gtidReplication, err := IsGtidModeEnabled(storage, flavor)
	if err != nil {
		return nil, xerrors.Errorf("Unable to check gtid mode: %w", err)
	}

	if check := options.check; check != nil {
		if err := canal.checkReaderSettings(gtidReplication, check); err != nil {
			return nil, xerrors.Errorf("check binlog reader settings: %w", err)
		}
	}
	canal.SetEventHandler(handler)
	// A read failure ends intake, but the last push and its checkpoint
	// still belong to this attempt until Stop is called.
	deliveryCtx, cancelDelivery := context.WithCancel(context.WithoutCancel(canal.Ctx()))
	p := publisher{
		logger:          logger,
		metrics:         registry,
		deliveryCtx:     deliveryCtx,
		cancelDelivery:  cancelDelivery,
		once:            sync.Once{},
		canal:           canal,
		handler:         handler,
		tracker:         tr,
		config:          src,
		transferID:      transferID,
		gtidReplication: gtidReplication,
		cp:              cp,
		objects:         objects,
		storage:         storage,
	}

	rollbacks.Cancel()
	return &p, nil
}
