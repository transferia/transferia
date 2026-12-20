package ydb

import (
	"context"
	"strings"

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
	gobwrapper.RegisterName("*server.YdbDestination", new(YdbDestination))
	gobwrapper.RegisterName("*server.YdbSource", new(YdbSource))
	model.RegisterDestination(ProviderType, func() model.LoggableDestination {
		return new(YdbDestination)
	})
	model.RegisterSource(ProviderType, func() model.LoggableSource {
		return new(YdbSource)
	})

	abstract.RegisterProviderName(ProviderType, "YDB")
	abstract.RegisterTableIDParser(ProviderType, abstract.NewFullPathTableID)
	providers.Register(ProviderType, New)
}

const ProviderType = abstract.ProviderType("ydb")

// To verify providers contract implementation
var (
	_ providers.Snapshot    = (*Provider)(nil)
	_ providers.Replication = (*Provider)(nil)
	_ providers.Sinker      = (*Provider)(nil)

	_ providers.Activator    = (*Provider)(nil)
	_ providers.Deactivator  = (*Provider)(nil)
	_ providers.SrcCleanuper = (*Provider)(nil)
)

type Provider struct {
	logger   log.Logger
	registry core_metrics.Registry
	cp       coordinator.Coordinator
	transfer *model.Transfer
}

func (p *Provider) Storage() (abstract.Storage, error) {
	src, ok := p.transfer.Src.(*YdbSource)
	if !ok {
		return nil, xerrors.Errorf("unexpected target type: %T", p.transfer.Dst)
	}
	p.fillIncludedTables(src)
	return NewStorage(src.ToStorageParams(), p.registry)
}

var _ providers.ReplicationTableLister = (*Provider)(nil)

func (p *Provider) NewReplicationTableLister() (providers.TableListFunc, error) {
	src, ok := p.transfer.Src.(*YdbSource)
	if !ok {
		return nil, xerrors.Errorf("unexpected source type: %T", p.transfer.Src)
	}
	cfg := *src
	p.fillIncludedTables(&cfg)
	return func(ctx context.Context) (abstract.TableMap, error) {
		if len(cfg.Tables) == 0 {
			return nil, nil
		}
		db, err := newYDBSourceDriver(ctx, &cfg)
		if err != nil {
			return nil, xerrors.Errorf("unable to create YDB client: %w", err)
		}
		defer func() { _ = db.Close(context.Background()) }()

		tables := make(abstract.TableMap, len(cfg.Tables))
		for _, name := range cfg.Tables {
			id := abstract.TableID{Namespace: "", Name: strings.TrimLeft(name, "/")}
			schema, err := tableSchema(ctx, db, cfg.Database, id)
			if err != nil {
				return nil, xerrors.Errorf("unable to get schema for %s: %w", name, err)
			}
			tables[id] = abstract.TableInfo{Schema: schema, EtaRow: 0, IsView: false}
		}
		return tables, nil
	}, nil
}

func (p *Provider) fillIncludedTables(src *YdbSource) {
	include := p.transfer.DataObjects.GetIncludeObjects()
	if len(include) == 0 {
		return
	}

	result := make([]string, 0)
	for _, table := range include {
		tid := abstract.TableID{Namespace: "", Name: table}
		if src.Include(tid) {
			result = append(result, table)
		}
	}
	src.Tables = result
}

func (p *Provider) Source(attemptMetrics *stats.ReplicationAttemptMetrics) (abstract.Source, error) {
	src, ok := p.transfer.Src.(*YdbSource)
	if !ok {
		return nil, xerrors.Errorf("Unknown source type: %T", p.transfer.Src)
	}
	p.fillIncludedTables(src)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ydbClient, err := newYDBSourceDriver(ctx, src)
	if err != nil {
		return nil, xerrors.Errorf("unable to create ydb client: %w", err)
	}
	defer func() {
		_ = ydbClient.Close(context.Background())
	}()

	if err := CreateChangeFeedIfNotExists(ctx, src, p.transfer.ID, ydbClient); err != nil {
		return nil, xerrors.Errorf("unable to upsert changeFeed, err: %w", err)
	}
	sourceStats := attemptMetrics.BuildSourceStats(p.registry)
	return NewSource(p.transfer.ID, src, p.logger, sourceStats)
}

func (p *Provider) Activate(ctx context.Context, _ *model.TransferOperation, tables abstract.TableMap, callbacks providers.ActivateCallbacks) error {
	src, ok := p.transfer.Src.(*YdbSource)
	if !ok {
		return xerrors.Errorf("unexpected src type: %T", p.transfer.Src)
	}
	p.fillIncludedTables(src)

	ydbClient, err := newYDBSourceDriver(ctx, src)
	if err != nil {
		return xerrors.Errorf("unable to create ydb client: %w", err)
	}
	defer func() {
		_ = ydbClient.Close(context.Background())
	}()

	if !p.transfer.SnapshotOnly() {
		if len(src.Tables) == 0 {
			return xerrors.Errorf("unable to replicate all tables in the database")
		}

		if err := DropChangeFeed(ctx, src, p.transfer.ID, ydbClient); err != nil {
			return xerrors.Errorf("unable to drop changeFeed, err: %w", err)
		}

		if err := CreateChangeFeed(ctx, src, p.transfer.ID, ydbClient); err != nil {
			return xerrors.Errorf("unable to create changeFeed, err: %w", err)
		}
	}

	if p.transfer.SnapshotAndIncrement() {
		if err := CommittedEndOffsetsForCustomFeed(ctx, src, ydbClient); err != nil {
			return xerrors.Errorf("unable to commit end offsets, err: %w", err)
		}
	}

	if !p.transfer.IncrementOnly() {
		if err := callbacks.Cleanup(ConvertTableMapToYDBRelPath(src.ToStorageParams(), tables)); err != nil {
			return xerrors.Errorf("Sinker cleanup failed: %w", err)
		}
		if err := callbacks.CheckIncludes(tables); err != nil {
			return xerrors.Errorf("Failed in accordance with configuration: %w", err)
		}
		if err := callbacks.Upload(tables); err != nil {
			return xerrors.Errorf("Snapshot loading failed: %w", err)
		}
	}
	return nil
}

func (p *Provider) Deactivate(ctx context.Context, _ *model.TransferOperation) error {
	src, ok := p.transfer.Src.(*YdbSource)
	if !ok {
		return xerrors.Errorf("unexpected src type: %T", p.transfer.Src)
	}
	p.fillIncludedTables(src)

	if !p.transfer.SnapshotOnly() {
		ydbClient, err := newYDBSourceDriver(ctx, src)
		if err != nil {
			return xerrors.Errorf("unable to create ydb client: %w", err)
		}
		defer func() {
			_ = ydbClient.Close(context.Background())
		}()

		if err := DropChangeFeed(ctx, src, p.transfer.ID, ydbClient); err != nil {
			return xerrors.Errorf("drop changefeed error occurred: %w", err)
		}
	}
	return nil
}

func (p *Provider) CleanupSuitable(transferType abstract.TransferType) bool {
	if transferType == abstract.TransferTypeSnapshotOnly {
		src, ok := p.transfer.Src.(*YdbSource)
		return ok && src.IsSnapshotSharded
	}
	return true
}

func (p *Provider) CleanupSource(ctx context.Context) error {
	src, ok := p.transfer.Src.(*YdbSource)
	if !ok {
		return xerrors.Errorf("unexpected src type: %T", p.transfer.Src)
	}
	p.fillIncludedTables(src)

	if p.transfer.SnapshotOnly() {
		if src, ok := p.transfer.Src.(*YdbSource); !ok || !src.IsSnapshotSharded {
			return xerrors.Errorf("unexpected call of CleanupSource to %T, snapshot is not sharded", p.transfer.Src)
		}
		storage, err := NewStorage(src.ToStorageParams(), p.registry)
		if err != nil {
			return xerrors.Errorf("unable to create storage for snapshot cleanup: %w", err)
		}
		if err := storage.EndSnapshot(ctx); err != nil {
			return xerrors.Errorf("snapshot cleanup failed: %w", err)
		}
		return nil
	}

	ydbClient, err := newYDBSourceDriver(ctx, src)
	if err != nil {
		return xerrors.Errorf("unable to create ydb client: %w", err)
	}
	defer func() {
		_ = ydbClient.Close(context.Background())
	}()

	if err := DropChangeFeed(ctx, src, p.transfer.ID, ydbClient); err != nil {
		return xerrors.Errorf("drop changefeed failed: %w", err)
	}
	return nil
}

func (p *Provider) Type() abstract.ProviderType {
	return ProviderType
}

func (p *Provider) Sink(middlewares.Config) (abstract.Sinker, error) {
	dst, ok := p.transfer.Dst.(*YdbDestination)
	if !ok {
		return nil, xerrors.Errorf("unexpected target type: %T", p.transfer.Dst)
	}
	return NewSinker(p.logger, dst, p.registry)
}

func New(lgr log.Logger, registry core_metrics.Registry, cp coordinator.Coordinator, transfer *model.Transfer, _ *model.TransferOperation) providers.Provider {
	return &Provider{
		logger:   lgr,
		registry: registry,
		cp:       cp,
		transfer: transfer,
	}
}
