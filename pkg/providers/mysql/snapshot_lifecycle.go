package mysql

import (
	"context"

	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/providers"
)

// Each operation can run on a newly constructed provider.
type snapshotLifecycle interface {
	Activate(context.Context, *model.TransferOperation, abstract.TableMap, providers.ActivateCallbacks, *MysqlDumpSteps) error
	Deactivate(context.Context, *model.TransferOperation) error
	CleanupSuitable(abstract.TransferType) bool
	CleanupSource(context.Context) error
}

type standardSnapshot struct {
	transfer *model.Transfer
	registry core_metrics.Registry
	cp       coordinator.Coordinator
}

func newStandardSnapshot(transfer *model.Transfer, registry core_metrics.Registry, cp coordinator.Coordinator) *standardSnapshot {
	return &standardSnapshot{
		transfer: transfer,
		registry: registry,
		cp:       cp,
	}
}

var _ snapshotLifecycle = (*standardSnapshot)(nil)

func (p *standardSnapshot) Activate(
	_ context.Context,
	task *model.TransferOperation,
	tables abstract.TableMap,
	callbacks providers.ActivateCallbacks,
	preSteps *MysqlDumpSteps,
) error {
	src := p.transfer.Src.(*MysqlSource) // Checked by Provider.Activate.
	if !p.transfer.SnapshotOnly() {
		if err := p.prepareReplication(src); err != nil {
			return err
		}
	}
	if p.transfer.IncrementOnly() {
		return nil
	}

	registry := solomon.NewRegistry(solomon.NewRegistryOpts())
	if err := callbacks.Cleanup(tables); err != nil {
		return xerrors.Errorf("Sinker cleanup failed: %w", err)
	}
	if err := loadMysqlSchema(p.transfer, task, registry, mysqlSchemaLoadRequest{
		phase:          MysqlSchemaPhasePre,
		steps:          preSteps,
		tableFilter:    nil,
		capturedTables: nil,
	}); err != nil {
		return xerrors.Errorf("Cannot load schema from source database: %w", err)
	}
	if err := callbacks.CheckIncludes(tables); err != nil {
		return xerrors.Errorf("Failed in accordance with configuration: %w", err)
	}
	if err := callbacks.Upload(tables); err != nil {
		return xerrors.Errorf("Snapshot loading failed: %w", err)
	}
	afterSnapshotSteps, err := src.SchemaCopySteps(MysqlSchemaPhaseAfterSnapshot)
	if err != nil {
		return xerrors.Errorf("prepare MySQL after-snapshot schema copy: %w", err)
	}
	if afterSnapshotSteps.AnyStepIsTrue() {
		if err := loadMysqlSchema(p.transfer, task, registry, mysqlSchemaLoadRequest{
			phase:          MysqlSchemaPhaseAfterSnapshot,
			steps:          afterSnapshotSteps,
			tableFilter:    newSchemaTableFilter(tables.ConvertToTableDescriptions()),
			capturedTables: nil,
		}); err != nil {
			return xerrors.Errorf("finalize snapshot schema: %w", err)
		}
	}
	if p.transfer.SnapshotOnly() {
		if err := LoadMysqlSchema(p.transfer, task, registry, MysqlSchemaPhasePost); err != nil {
			return xerrors.Errorf("Cannot load schema from source database: %w", err)
		}
	}
	return nil
}

func (p *standardSnapshot) prepareReplication(src *MysqlSource) error {
	if src.IsHomo {
		if err := CheckMySQLBinlogRowImageFormat(src, p.registry); err != nil {
			return err
		}
	}
	src.InitServerID(p.transfer.ID)
	if err := SyncBinlogPosition(src, p.transfer.ID, p.cp, p.registry); err != nil {
		return xerrors.Errorf("Cannot synchronize binlog position: %w", err)
	}
	return nil
}

func (p *standardSnapshot) Deactivate(ctx context.Context, task *model.TransferOperation) error {
	if p.transfer.SnapshotOnly() {
		return nil
	}
	if err := p.CleanupSource(ctx); err != nil {
		return xerrors.Errorf("Unable to remove tracker: %w", err)
	}
	if p.transfer.IncrementOnly() {
		return nil
	}
	if err := LoadMysqlSchema(p.transfer, task, solomon.NewRegistry(solomon.NewRegistryOpts()), MysqlSchemaPhasePost); err != nil {
		return xerrors.Errorf("Cannot load schema from source database: %w", err)
	}
	return nil
}

func (p *standardSnapshot) CleanupSuitable(transferType abstract.TransferType) bool {
	return transferType != abstract.TransferTypeSnapshotOnly
}

func (p *standardSnapshot) CleanupSource(ctx context.Context) error {
	src, ok := p.transfer.Src.(*MysqlSource)
	if !ok {
		return xerrors.Errorf("unexpected source type: %T", p.transfer.Src)
	}
	return RemoveTracker(src, p.transfer.ID, p.cp, p.registry)
}
