package mysql

import (
	"strings"

	"github.com/transferia/transferia/internal/logger"
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/library/go/core/xerrors/multierr"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/errors/coded"
	error_codes "github.com/transferia/transferia/pkg/errors/codes"
	"github.com/transferia/transferia/pkg/middlewares"
	"github.com/transferia/transferia/pkg/sink_factory"
)

func CheckMySQLBinlogRowImageFormat(source *MysqlSource, registry core_metrics.Registry) error {
	storage, err := NewStorage(source.ToStorageParams(), registry)
	if err != nil {
		return xerrors.Errorf("Cannot connect to the source database: %w", err)
	}
	defer func() { _ = storage.DB.Close() }()

	rows, err := storage.DB.Query("SELECT @@GLOBAL.binlog_row_image;")
	if err != nil {
		return xerrors.Errorf("Unable to check 'binlog_row_image': %w", err)
	}
	defer rows.Close()

	if !rows.Next() {
		return xerrors.Errorf("Unable to check 'binlog_row_image': %w", err)
	}

	var binlogRowImageFormat string
	if err := rows.Scan(&binlogRowImageFormat); err != nil {
		return xerrors.Errorf("Unable to parse 'binlog_row_image': %w", err)
	}
	if strings.ToLower(binlogRowImageFormat) == "minimal" {
		return xerrors.Errorf("Unsupported 'binlog_row_image': '%v', preferred value is 'full'", binlogRowImageFormat)
	}

	return nil
}

func RemoveTracker(src *MysqlSource, id string, cp coordinator.Coordinator, registry core_metrics.Registry) error {
	tracker, err := NewTracker(src, id, cp)
	if err != nil {
		return err
	}

	storage, err := NewStorage(src.ToStorageParams(), registry)
	if err != nil {
		return xerrors.Errorf("failed to connect to the source database: %w", err)
	}
	defer func() { _ = storage.DB.Close() }()

	flavor, _, err := CheckMySQLVersion(storage)
	if err != nil {
		return xerrors.Errorf("unable to check MySQL version: %w", err)
	}

	enabled, err := IsGtidModeEnabled(storage, flavor)
	if err != nil {
		return xerrors.Errorf("Unable to check gtid mode: %w", err)
	}
	if enabled {
		gtid, _ := tracker.GetGtidset()
		logger.Log.Infof("Last gtid: %v", gtid)
		if err := tracker.RemoveGtidset(); err != nil {
			return xerrors.Errorf("unable to remove gtidset tracker: %w", err)
		}
	} else {
		file, pos, _ := tracker.Get()
		logger.Log.Infof("Last binlog position: %v:%v", file, pos)
		if err := tracker.Remove(); err != nil {
			return xerrors.Errorf("unable to remove binlog tracker: %w", err)
		}
	}
	return nil
}

// MysqlSchemaPhase identifies a transfer lifecycle point at which schema objects are applied.
type MysqlSchemaPhase string

const (
	MysqlSchemaPhasePre  MysqlSchemaPhase = "pre"
	MysqlSchemaPhasePost MysqlSchemaPhase = "post"
)

type mysqlSchemaLoadRequest struct {
	phase       MysqlSchemaPhase
	steps       *MysqlDumpSteps
	tableFilter schemaTableFilter
}

func LoadMysqlSchema(transfer *model.Transfer, task *model.TransferOperation, registry core_metrics.Registry, phase MysqlSchemaPhase) error {
	mysqlSource, ok := transfer.Src.(*MysqlSource)
	if !ok {
		return nil
	}
	if transfer.SrcType() != transfer.DstType() {
		return nil
	}
	mysqlSource.WithMysqlDumpDefaults()

	var steps *MysqlDumpSteps
	switch phase {
	case MysqlSchemaPhasePre:
		steps = mysqlSource.PreSteps
	case MysqlSchemaPhasePost:
		steps = mysqlSource.PostSteps
	default:
		return xerrors.Errorf("unknown MySQL schema phase %q", phase)
	}
	if !steps.AnyStepIsTrue() {
		return nil
	}
	return loadMysqlSchema(transfer, task, registry, mysqlSchemaLoadRequest{
		phase:       phase,
		steps:       steps,
		tableFilter: nil,
	})
}

func loadMysqlSchemaForUpdate(
	transfer *model.Transfer,
	task *model.TransferOperation,
	registry core_metrics.Registry,
	addedTables []abstract.TableDescription,
) error {
	request, ok := mysqlSchemaLoadRequestForUpdate(transfer, addedTables)
	if !ok {
		return nil
	}
	return loadMysqlSchema(transfer, task, registry, request)
}

func mysqlSchemaLoadRequestForUpdate(
	transfer *model.Transfer,
	addedTables []abstract.TableDescription,
) (mysqlSchemaLoadRequest, bool) {
	if len(addedTables) == 0 {
		return mysqlSchemaLoadRequest{phase: "", steps: nil, tableFilter: nil}, false
	}
	mysqlSource, ok := transfer.Src.(*MysqlSource)
	if !ok || transfer.SrcType() != transfer.DstType() {
		return mysqlSchemaLoadRequest{phase: "", steps: nil, tableFilter: nil}, false
	}
	mysqlSource.WithMysqlDumpDefaults()

	return mysqlSchemaLoadRequest{
		phase:       MysqlSchemaPhasePre,
		steps:       mysqlSource.PreSteps,
		tableFilter: newSchemaTableFilter(addedTables),
	}, true
}

func loadMysqlSchema(
	transfer *model.Transfer,
	task *model.TransferOperation,
	registry core_metrics.Registry,
	request mysqlSchemaLoadRequest,
) (resultErr error) {
	mysqlSource, ok := transfer.Src.(*MysqlSource)
	if !ok {
		return nil
	}
	if transfer.SrcType() != transfer.DstType() || !request.steps.AnyStepIsTrue() {
		return nil
	}
	logger.Log.Infof(
		"Applying MySQL schema %s phase (all tables: %t, selected tables: %d)",
		request.phase,
		request.tableFilter == nil,
		len(request.tableFilter),
	)

	schemaTransfer, err := mysqlSchemaTransfer(transfer)
	if err != nil {
		return xerrors.Errorf("unable to prepare MySQL schema transfer: %w", err)
	}

	sinkCount := 1
	if request.steps.IndexesAndForeignKeysEnabled() {
		sinkCount = indexBuildConcurrency
	}
	sinks, pushers, err := makeMysqlSchemaSinks(schemaTransfer, task, registry, request.phase, sinkCount)
	if err != nil {
		return xerrors.Errorf("unable to create MySQL schema sinks: %w", err)
	}
	defer func() {
		resultErr = multierr.Combine(resultErr, closeMysqlSchemaSinks(sinks))
	}()

	objectFilter := abstract.NewIntersectionIncludeable(mysqlSource, transfer)
	if err = copySchema(mysqlSource, request.steps, pushers, objectFilter, request.tableFilter, registry); err != nil {
		return xerrors.Errorf("unable to copy MySQL schema during %s phase: %w", request.phase, err)
	}
	return nil
}

func mysqlSchemaTransfer(transfer *model.Transfer) (*model.Transfer, error) {
	destination, ok := transfer.Dst.(*MysqlDestination)
	if !ok {
		return nil, xerrors.Errorf("unexpected MySQL schema destination type: %T", transfer.Dst)
	}

	transferCopy := *transfer
	destinationCopy := *destination
	// Schema DDL is pushed one statement at a time. Disabling transaction batching here
	// keeps retry handling local to schema copy without altering replication DDL semantics.
	destinationCopy.PerTransactionPush = false
	transferCopy.Dst = &destinationCopy
	return &transferCopy, nil
}

func makeMysqlSchemaSinks(
	transfer *model.Transfer,
	task *model.TransferOperation,
	registry core_metrics.Registry,
	phase MysqlSchemaPhase,
	count int,
) ([]abstract.AsyncSink, []abstract.Pusher, error) {
	if count < 1 {
		return nil, nil, xerrors.Errorf("invalid MySQL schema sink count: %d", count)
	}
	sinks := make([]abstract.AsyncSink, 0, count)
	pushers := make([]abstract.Pusher, 0, count)
	for len(sinks) < count {
		sink, err := sink_factory.MakeAsyncSink(transfer, task, logger.Log, registry, coordinator.NewFakeClient(), middlewares.MakeConfig(middlewares.WithNoData))
		if err != nil {
			makeErr := xerrors.Errorf("unable to make sink %d of %d for MySQL schema %s phase: %w", len(sinks)+1, count, phase, err)
			return nil, nil, multierr.Combine(makeErr, closeMysqlSchemaSinks(sinks))
		}
		sinks = append(sinks, sink)
		pushers = append(pushers, abstract.PusherFromAsyncSink(sink))
	}
	return sinks, pushers, nil
}

func closeMysqlSchemaSinks(sinks []abstract.AsyncSink) error {
	var result error
	for i := len(sinks) - 1; i >= 0; i-- {
		if err := sinks[i].Close(); err != nil {
			result = multierr.Append(result, xerrors.Errorf("unable to close MySQL schema sink %d: %w", i+1, err))
		}
	}
	return result
}

func isFailOnDecimal(transfer *model.Transfer) bool {
	if transfer.SrcType() != ProviderType {
		return false // Only MySQL sources affected by the decimal bug
	}
	if transfer.DstType() == ProviderType {
		return false // Only heterogeneous transfers from MySQL are affected by the decimal bug
	}
	if _, ok := transfer.Dst.(model.Serializable); ok {
		return false // Destinations, which serializes events - doesn't suffer from this problem
	}
	if transfer.Src.(*MysqlSource).AllowDecimalAsFloat {
		return false
	}
	return true
}

// See TM-4581
func checkRestrictedColumnTypes(transfer *model.Transfer, tables abstract.TableMap) error {
	if !isFailOnDecimal(transfer) {
		return nil
	}
	for tableID, table := range tables {
		for _, column := range table.Schema.Columns() {
			if strings.HasPrefix(strings.ToLower(column.OriginalType), "mysql:decimal") {
				return coded.Errorf(error_codes.MySQLDecimalNotAllowed, "table %s contains column %q of type %s. Columns of decimal types currently are not supported. Please exclude the table from the transfer", tableID.Fqtn(), column.ColumnName, column.OriginalType)
			}
		}
	}
	return nil
}
