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
	"github.com/transferia/transferia/pkg/providers/mysql/schemacopy"
	"github.com/transferia/transferia/pkg/sink_factory"
)

func RemoveTracker(src *MysqlSource, id string, cp coordinator.Coordinator, registry core_metrics.Registry) error {
	tracker, err := NewTracker(src, id, cp)
	if err != nil {
		return xerrors.Errorf("failed to create MySQL binlog tracker: %w", err)
	}

	storage, err := NewStorage(src.ToStorageParams(), registry)
	if err != nil {
		return xerrors.Errorf("failed to connect to the source database: %w", err)
	}
	defer func() { _ = storage.DB.Close() }()

	checkpoint, err := detectCheckpoint(storage, tracker)
	if err != nil {
		return xerrors.Errorf("failed to detect binlog checkpoint type: %w", err)
	}
	return checkpoint.remove()
}

type mysqlSchemaLoadRequest struct {
	phase          MysqlSchemaPhase
	steps          *MysqlDumpSteps
	tableFilter    schemaTableFilter
	capturedTables *schemacopy.TableDDL
}

func LoadMysqlSchema(transfer *model.Transfer, task *model.TransferOperation, registry core_metrics.Registry, phase MysqlSchemaPhase) error {
	return loadMysqlSchemaPhase(transfer, task, registry, phase, nil)
}

// LoadMysqlSchemaWithTableDDL applies the definitions DBLog captured before cleanup.
// A second SHOW CREATE after releasing metadata locks could see a newer schema
// than the saved binlog position. Other objects keep their usual phase order.
func LoadMysqlSchemaWithTableDDL(
	transfer *model.Transfer,
	task *model.TransferOperation,
	registry core_metrics.Registry,
	phase MysqlSchemaPhase,
	tables *schemacopy.TableDDL,
) error {
	if tables == nil {
		return xerrors.New("captured MySQL table DDL is nil")
	}
	return loadMysqlSchemaPhase(transfer, task, registry, phase, tables)
}

func loadMysqlSchemaPhase(
	transfer *model.Transfer,
	task *model.TransferOperation,
	registry core_metrics.Registry,
	phase MysqlSchemaPhase,
	tables *schemacopy.TableDDL,
) error {
	mysqlSource, ok := transfer.Src.(*MysqlSource)
	if !ok {
		return nil
	}
	if transfer.SrcType() != transfer.DstType() {
		return nil
	}
	steps, err := mysqlSource.SchemaCopySteps(phase)
	if err != nil {
		return xerrors.Errorf("prepare MySQL schema copy: %w", err)
	}
	if !steps.AnyStepIsTrue() {
		return nil
	}
	return loadMysqlSchema(transfer, task, registry, mysqlSchemaLoadRequest{
		phase:          phase,
		steps:          steps,
		tableFilter:    nil,
		capturedTables: tables,
	})
}

// AFTER_SNAPSHOT must only create indexes and foreign keys for loaded tables.
// An empty selection stays empty, unlike the unrestricted POST phase.
func loadAfterSnapshotSchema(
	transfer *model.Transfer,
	task *model.TransferOperation,
	registry core_metrics.Registry,
	tables abstract.TableMap,
) error {
	src, ok := transfer.Src.(*MysqlSource)
	if !ok {
		return xerrors.Errorf("unexpected source type: %T", transfer.Src)
	}
	steps, err := src.SchemaCopySteps(MysqlSchemaPhaseAfterSnapshot)
	if err != nil {
		return xerrors.Errorf("prepare MySQL after-snapshot schema copy: %w", err)
	}
	if !steps.AnyStepIsTrue() {
		return nil
	}
	if err := loadMysqlSchema(transfer, task, registry, mysqlSchemaLoadRequest{
		phase:          MysqlSchemaPhaseAfterSnapshot,
		steps:          steps,
		tableFilter:    newSchemaTableFilter(tables.ConvertToTableDescriptions()),
		capturedTables: nil,
	}); err != nil {
		return xerrors.Errorf("finalize snapshot schema: %w", err)
	}
	return nil
}

func loadMysqlSchemaForUpdate(
	transfer *model.Transfer,
	task *model.TransferOperation,
	registry core_metrics.Registry,
	addedTables []abstract.TableDescription,
) error {
	request, ok, err := mysqlSchemaLoadRequestForUpdate(transfer, addedTables)
	if err != nil {
		return xerrors.Errorf("prepare MySQL schema update: %w", err)
	}
	if !ok {
		return nil
	}
	return loadMysqlSchema(transfer, task, registry, request)
}

func mysqlSchemaLoadRequestForUpdate(
	transfer *model.Transfer,
	addedTables []abstract.TableDescription,
) (mysqlSchemaLoadRequest, bool, error) {
	var empty mysqlSchemaLoadRequest
	if len(addedTables) == 0 {
		return empty, false, nil
	}
	mysqlSource, ok := transfer.Src.(*MysqlSource)
	if !ok || transfer.SrcType() != transfer.DstType() {
		return empty, false, nil
	}
	steps, err := mysqlSource.SchemaCopySteps(MysqlSchemaPhasePre)
	if err != nil {
		return empty, false, xerrors.Errorf("prepare added tables: %w", err)
	}

	return mysqlSchemaLoadRequest{
		phase:          MysqlSchemaPhasePre,
		steps:          steps,
		tableFilter:    newSchemaTableFilter(addedTables),
		capturedTables: nil,
	}, true, nil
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
	if request.capturedTables != nil {
		logger.Log.Infof("Applying MySQL schema %s phase with captured table DDL", request.phase)
	} else {
		logger.Log.Infof(
			"Applying MySQL schema %s phase (all tables: %t, selected tables: %d)",
			request.phase,
			request.tableFilter == nil,
			len(request.tableFilter),
		)
	}

	sinks, pushers, err := openSchemaSinks(transfer, task, registry, request)
	if err != nil {
		return err
	}
	defer func() {
		resultErr = multierr.Combine(resultErr, closeMysqlSchemaSinks(sinks))
	}()

	objectFilter := abstract.NewIntersectionIncludeable(mysqlSource, transfer)
	if err = copySchema(mysqlSource, request, pushers, objectFilter, registry); err != nil {
		return xerrors.Errorf("unable to copy MySQL schema during %s phase: %w", request.phase, err)
	}
	return nil
}

func openSchemaSinks(
	transfer *model.Transfer,
	task *model.TransferOperation,
	registry core_metrics.Registry,
	request mysqlSchemaLoadRequest,
) ([]abstract.AsyncSink, []abstract.Pusher, error) {
	schemaTransfer, err := mysqlSchemaTransfer(transfer)
	if err != nil {
		return nil, nil, xerrors.Errorf("unable to prepare MySQL schema transfer: %w", err)
	}
	count := 1
	if request.steps.IndexesAndForeignKeys {
		count = indexBuildConcurrency
	}
	sinks, pushers, err := makeMysqlSchemaSinks(schemaTransfer, task, registry, request.phase, count)
	if err != nil {
		return nil, nil, xerrors.Errorf("unable to create MySQL schema sinks: %w", err)
	}
	return sinks, pushers, nil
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
