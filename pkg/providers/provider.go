package providers

import (
	"context"

	"github.com/transferia/transferia/internal/logger"
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/abstract2"
	"github.com/transferia/transferia/pkg/middlewares"
	"github.com/transferia/transferia/pkg/stats"
	"go.ytsaurus.tech/library/go/core/log"
)

// Provider is a bare minimal implementation of provider that can do anything except existing.
type Provider interface {
	Type() abstract.ProviderType
}

// Snapshot add to provider `abstract.Storage` factory to provider.
// this means that provider can read historycal snapshots of data
type Snapshot interface {
	Provider
	Storage() (abstract.Storage, error)
}

// TableLister add to provider listing of the source tables, the queries to the database are bound to ctx.
type TableLister interface {
	Provider
	ListTables(ctx context.Context) (abstract.TableMap, error)
}

type TableListFunc func(context.Context) (abstract.TableMap, error)

// ReplicationTableLister captures the source settings before the reader starts.
// The returned function can run concurrently with replication.
type ReplicationTableLister interface {
	Provider
	NewReplicationTableLister() (TableListFunc, error)
}

// Replication add to provider `abstract.Source` factory to provider.
// this means that provider can do data replication
type Replication interface {
	Provider
	Source(attemptMetrics *stats.ReplicationAttemptMetrics) (abstract.Source, error)
}

// PartitionableSource add to provider `abstract.QueueToS3Source` factory to provider
// it means that provider can do data replication for specified partition.
type PartitionableSource interface {
	Provider
	PartitionSource(partition abstract.Partition, attemptMetrics *stats.ReplicationAttemptMetrics) (abstract.QueueToS3Source, error)
}

// PartitionListerProvider add partition lister factory to provider.
type PartitionListerProvider interface {
	Provider
	PartitionLister() (abstract.PartitionLister, error)
}

// Abstract2Provider add `abstract2.DataProvider` factory to provider.
// this means that provider can do abstract2 data provider
type Abstract2Provider interface {
	Provider
	DataProvider() (abstract2.DataProvider, error)
}

// Abstract2Sinker add abstract2 writer factory to provider
type Abstract2Sinker interface {
	Provider
	Target(...abstract.SinkOption) (abstract2.EventTarget, error)
}

// Sinker add generic writer factory to provider
type Sinker interface {
	Provider
	Sink(config middlewares.Config) (abstract.Sinker, error)
}

type QueueToS3Sink interface {
	Provider
	AsyncV2Sink(config middlewares.Config, partition abstract.Partition, attemptMetrics *stats.ReplicationAttemptMetrics) (abstract.QueueToS3Sink, error)
}

// AsyncSinkCoordinator runs destination work shared by all partition writers on worker 0.
// RunSinkCoordinator returns nil on cancellation and reports failures to the strategy.
type AsyncSinkCoordinator interface {
	Provider
	RunSinkCoordinator(ctx context.Context) error
}

// SnapshotSinker optional separate writer for snapshots. Will always called for snapshots with all control events
type SnapshotSinker interface {
	Provider
	SnapshotSink(config middlewares.Config) (abstract.Sinker, error)
}

// SnapshotOperationCloser releases in-memory resources shared by an operation's
// snapshot sinks. The owning loader calls it after its upload goroutines finish,
// on both success and failure. It must be safe to call more than once.
type SnapshotOperationCloser interface {
	Provider
	CloseSnapshotOperation()
}

// AsyncSinker add ability to setup async-sink instead of sync-sink for provider
type AsyncSinker interface {
	Provider
	AsyncSink(middleware abstract.Middleware) (abstract.AsyncSink, error)
}

// Checksumable add ability to run `Checksum` to provider.
type Checksumable interface {
	Provider
	SourceChecksumableStorage() (abstract.ChecksumableStorage, []abstract.TableDescription, error)
	DestinationChecksumableStorage() (abstract.ChecksumableStorage, error)
}

type ProviderFactory func(lgr log.Logger, registry core_metrics.Registry, cp coordinator.Coordinator, transfer *model.Transfer, operation *model.TransferOperation) Provider

var knownProviders = map[abstract.ProviderType]ProviderFactory{}

// Register add new provider factory to known providers registry.
func Register(providerType abstract.ProviderType, fac ProviderFactory) {
	knownProviders[providerType] = fac
}

// Source resolve a specific provider interface from registry by `transfer.SrcType()` provider type.
func Source[T Provider](lgr log.Logger, registry core_metrics.Registry, cp coordinator.Coordinator, transfer *model.Transfer) (T, bool) {
	return SourceForOperation[T](lgr, registry, cp, transfer, nil)
}

// SourceForOperation resolves a source provider bound to the given operation.
func SourceForOperation[T Provider](lgr log.Logger, registry core_metrics.Registry, cp coordinator.Coordinator, transfer *model.Transfer, operation *model.TransferOperation) (T, bool) {
	var defRes T
	f, ok := knownProviders[transfer.SrcType()]
	if !ok {
		return defRes, false
	}
	res := f(lgr, registry, cp, transfer, operation)
	typedRes, ok := res.(T)
	return typedRes, ok
}

// Source implements a specific provider interface from registry
func SourceIs[T Provider](transfer *model.Transfer) bool {
	return ProviderIs[T](transfer.SrcType())
}

// SourceAs checks if source implements provided interface and returns its object if so.
func SourceAs[T Provider](transfer *model.Transfer) (T, bool) {
	return ProviderAs[T](transfer.SrcType())
}

// Destination implements a specific provider interface from registry
func DestinationIs[T Provider](transfer *model.Transfer) bool {
	return ProviderIs[T](transfer.DstType())
}

// DestinationAs checks if destination implements provided interface and returns its object if so.
func DestinationAs[T Provider](transfer *model.Transfer) (T, bool) {
	return ProviderAs[T](transfer.DstType())
}

func ProviderIs[T Provider](provider abstract.ProviderType) bool {
	f, ok := knownProviders[provider]
	if !ok {
		return false
	}
	res := f(logger.Log, nil, coordinator.NewFakeClient(), new(model.Transfer), nil)
	_, ok = res.(T)
	return ok
}

func ProviderAs[T Provider](provider abstract.ProviderType) (T, bool) {
	f, ok := knownProviders[provider]
	if !ok {
		var t T
		return t, false
	}
	res := f(logger.Log, nil, coordinator.NewFakeClient(), new(model.Transfer), nil)
	typed, ok := res.(T)
	return typed, ok
}

// Destination resolve a specific provider interface from registry by `transfer.DstType()` provider type.
func Destination[T Provider](lgr log.Logger, registry core_metrics.Registry, cp coordinator.Coordinator, transfer *model.Transfer, operation *model.TransferOperation) (T, bool) {
	var defRes T
	f, ok := knownProviders[transfer.DstType()]
	if !ok {
		return defRes, false
	}
	res := f(lgr, registry, cp, transfer, operation)
	typedRes, ok := res.(T)
	return typedRes, ok
}
