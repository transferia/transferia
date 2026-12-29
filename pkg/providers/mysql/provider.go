package mysql

import (
	"context"

	"github.com/cenkalti/backoff/v4"
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/middlewares"
	"github.com/transferia/transferia/pkg/providers"
	"github.com/transferia/transferia/pkg/stats"
	"github.com/transferia/transferia/pkg/util/gobwrapper"
	"go.ytsaurus.tech/library/go/core/log"
)

func init() {
	gobwrapper.RegisterName("*server.MysqlSource", new(MysqlSource))
	gobwrapper.RegisterName("*server.MysqlDestination", new(MysqlDestination))
	model.RegisterDestination(ProviderType, func() model.LoggableDestination {
		return new(MysqlDestination)
	})
	model.RegisterSource(ProviderType, func() model.LoggableSource {
		return new(MysqlSource)
	})

	abstract.RegisterProviderName(ProviderType, "MySQL")
	providers.Register(ProviderType, New)

	abstract.RegisterSystemTables(systemTables...)
}

const ProviderType = abstract.ProviderType("mysql")

// To verify providers contract implementation
var (
	_ providers.Snapshot     = (*Provider)(nil)
	_ providers.TableLister  = (*Provider)(nil)
	_ providers.Replication  = (*Provider)(nil)
	_ providers.Sinker       = (*Provider)(nil)
	_ providers.Checksumable = (*Provider)(nil)

	_ providers.Activator    = (*Provider)(nil)
	_ providers.Deactivator  = (*Provider)(nil)
	_ providers.SrcCleanuper = (*Provider)(nil)
	_ providers.Updater      = (*Provider)(nil)
)

type Provider struct {
	snapshotLifecycle snapshotLifecycle
	logger            log.Logger
	registry          core_metrics.Registry
	cp                coordinator.Coordinator
	transfer          *model.Transfer
}

func (p *Provider) SourceChecksumableStorage() (abstract.ChecksumableStorage, []abstract.TableDescription, error) {
	src, ok := p.transfer.Src.(*MysqlSource)
	if !ok {
		return nil, nil, xerrors.Errorf("unexpected src type: %T", p.transfer.Src)
	}
	srcStorage, err := NewStorage(src.ToStorageParams(), p.registry)
	if err != nil {
		return nil, nil, xerrors.Errorf(`unable to create mysql storage: %w`, err)
	}
	if _, ok := p.transfer.Dst.(*MysqlDestination); ok {
		// Need to toggle is homo to prevent rows to YT types conversions
		srcStorage.IsHomo = true
	}
	all, err := srcStorage.TableList(nil)
	if err != nil {
		return nil, nil, xerrors.Errorf(`unable to get table map from source storage: %w`, err)
	}
	var tables []abstract.TableDescription
	for tID, tInfo := range all {
		if isSystemTable(tID.Name) {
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
	dst, ok := p.transfer.Dst.(*MysqlDestination)
	if !ok {
		return nil, xerrors.Errorf("unexpected src type: %T", p.transfer.Src)
	}
	dstStorage, err := NewStorage(dst.ToStorageParams(), p.registry)
	if err != nil {
		return nil, xerrors.Errorf(`unable to create mysql storage: %w`, err)
	}
	if _, ok := p.transfer.Src.(*MysqlSource); ok {
		// Need to toggle is homo to prevent rows to YT types conversions
		dstStorage.IsHomo = true
	}
	return dstStorage, nil
}

func (p *Provider) Storage() (abstract.Storage, error) {
	return p.storage(context.Background())
}

func (p *Provider) storage(ctx context.Context) (*Storage, error) {
	src, err := p.prepareReadSource()
	if err != nil {
		return nil, err
	}
	keys, err := p.snapshotLifecycle.tableKeys(src)
	if err != nil {
		return nil, xerrors.Errorf("select MySQL table key policy: %w", err)
	}
	res, err := newStorageWithKeys(ctx, src.ToStorageParams(), p.registry, keys)
	if err != nil {
		return nil, xerrors.Errorf("unable to construct storage: %w", err)
	}
	res.IsHomo = src.IsHomo
	return res, nil
}

func (p *Provider) ListTables(ctx context.Context) (abstract.TableMap, error) {
	storage, err := p.storage(ctx)
	if err != nil {
		return nil, xerrors.Errorf("unable to create storage: %w", err)
	}
	defer storage.Close()
	return storage.tableList(ctx, nil)
}

var _ providers.ReplicationTableLister = (*Provider)(nil)

func (p *Provider) NewReplicationTableLister() (providers.TableListFunc, error) {
	src, ok := p.transfer.Src.(*MysqlSource)
	if !ok {
		return nil, xerrors.Errorf("unexpected source type: %T", p.transfer.Src)
	}
	filter, err := abstract.BuildIncludeableFromObjects(p.transfer.DataObjects.GetIncludeObjects(), ProviderType)
	if err != nil {
		return nil, xerrors.Errorf("invalid MySQL table filter: %w", err)
	}
	cfg := *src
	return func(ctx context.Context) (abstract.TableMap, error) {
		params, err := NewConnectionParams(cfg.ToStorageParams())
		if err != nil {
			return nil, xerrors.Errorf("unable to get MySQL connection params: %w", err)
		}
		db, err := ConnectContext(ctx, params, nil)
		if err != nil {
			return nil, xerrors.Errorf("unable to connect to MySQL: %w", err)
		}
		defer db.Close()

		schemas, err := LoadSchema(ctx, db, cfg.UseFakePrimaryKey, false, cfg.Database)
		if err != nil {
			return nil, xerrors.Errorf("unable to load MySQL schemas: %w", err)
		}
		tables := make(abstract.TableMap)
		for id, schema := range schemas {
			if !isSystemTable(id.Name) && filter.Include(id) && cfg.Include(id) {
				tables[id] = abstract.TableInfo{Schema: schema, EtaRow: 0, IsView: false}
			}
		}
		return tables, nil
	}, nil
}

func (p *Provider) Source(attemptMetrics *stats.ReplicationAttemptMetrics) (abstract.Source, error) {
	var res abstract.Source
	src, err := p.prepareReadSource()
	if err != nil {
		return nil, err
	}
	src.InitServerID(p.transfer.ID)
	// See TM-4581
	failOnDecimal := isFailOnDecimal(p.transfer)
	if err := backoff.Retry(func() error {
		sourceStats := attemptMetrics.BuildSourceStats(p.registry)
		if source, err := NewSource(src, p.transfer.ID, p.transfer.DataObjects, p.logger, p.registry, p.cp, failOnDecimal, sourceStats); err != nil {
			return err
		} else {
			res = source
		}
		return nil
	}, backoff.WithMaxRetries(backoff.NewExponentialBackOff(), 3)); err != nil {
		return nil, xerrors.Errorf("unable to create new mysql source: %w", err)
	}
	return res, nil
}

func (p *Provider) Sink(config middlewares.Config) (abstract.Sinker, error) {
	dst, ok := p.transfer.Dst.(*MysqlDestination)
	if !ok {
		return nil, xerrors.Errorf("unexpected target type: %T", p.transfer.Dst)
	}
	return newSinker(p.logger, dst, p.registry, dst.writeSession(config))
}

func (p *Provider) Activate(ctx context.Context, task *model.TransferOperation, tables abstract.TableMap, callbacks providers.ActivateCallbacks) error {
	src, ok := p.transfer.Src.(*MysqlSource)
	if !ok {
		return xerrors.Errorf("unexpected source type: %T", p.transfer.Src)
	}
	preSteps, err := src.SchemaCopySteps(MysqlSchemaPhasePre)
	if err != nil {
		return xerrors.Errorf("prepare MySQL schema copy: %w", err)
	}
	if err := checkRestrictedColumnTypes(p.transfer, tables); err != nil {
		return xerrors.Errorf("Column of the restricted type found: %w", err)
	}
	if p.transfer.SrcType() == p.transfer.DstType() {
		// mysql treat views as metadata, so no need to transfer them separately
		model.ExcludeViews(tables)
	}
	return p.snapshotLifecycle.Activate(ctx, task, tables, callbacks, preSteps)
}

func (p *Provider) Deactivate(ctx context.Context, task *model.TransferOperation) error {
	return p.snapshotLifecycle.Deactivate(ctx, task)
}

func (p *Provider) CleanupSuitable(transferType abstract.TransferType) bool {
	return p.snapshotLifecycle.CleanupSuitable(transferType)
}

func (p *Provider) CleanupSource(ctx context.Context) error {
	return p.snapshotLifecycle.CleanupSource(ctx)
}

func (p *Provider) Update(ctx context.Context, addedTables []abstract.TableDescription) error {
	return loadMysqlSchemaForUpdate(p.transfer, new(model.TransferOperation), p.registry, addedTables)
}

func (p *Provider) Type() abstract.ProviderType {
	return ProviderType
}

func New(lgr log.Logger, registry core_metrics.Registry, cp coordinator.Coordinator, transfer *model.Transfer, _ *model.TransferOperation) providers.Provider {
	return &Provider{
		snapshotLifecycle: newStandardSnapshot(transfer, registry, cp),
		logger:            lgr,
		registry:          registry,
		cp:                cp,
		transfer:          transfer,
	}
}
