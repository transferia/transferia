package sink_factory

import (
	"context"
	"time"

	"github.com/dustin/go-humanize"
	"github.com/transferia/transferia/internal/logger"
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/config/env"
	"github.com/transferia/transferia/pkg/errors"
	"github.com/transferia/transferia/pkg/errors/categories"
	"github.com/transferia/transferia/pkg/middlewares"
	"github.com/transferia/transferia/pkg/middlewares/memthrottle"
	"github.com/transferia/transferia/pkg/middlewares/offsetdedup"
	"github.com/transferia/transferia/pkg/middlewares/synchronizer"
	"github.com/transferia/transferia/pkg/middlewares/synchronizer/bufferer"
	"github.com/transferia/transferia/pkg/providers"
	"github.com/transferia/transferia/pkg/stats"
	"go.ytsaurus.tech/library/go/core/log"
)

// NoAsyncSinkErr error which indicate that we should try to create sinker from SyncSink
var NoAsyncSinkErr = xerrors.NewSentinel("no applicable AsyncSink for this transfer")

// MakeAsyncSink creates a ready-to-use complete sink pipeline, topped with an asynchronous sink wrapper.
// The pipeline may include multiple middlewares and transformations. Their concrete set depends on transfer settings, its source and destination.
func MakeAsyncSink(
	transfer *model.Transfer,
	task *model.TransferOperation,
	lgr log.Logger,
	mtrcs core_metrics.Registry,
	cp coordinator.Coordinator,
	config middlewares.Config,
	opts ...abstract.SinkOption,
) (abstract.AsyncSink, error) {
	return MakeAsyncSinkWithAttemptMetrics(transfer, task, lgr, mtrcs, cp, config, nil, opts...)
}

func MakeAsyncSinkWithAttemptMetrics(
	transfer *model.Transfer,
	task *model.TransferOperation,
	lgr log.Logger,
	mtrcs core_metrics.Registry,
	cp coordinator.Coordinator,
	config middlewares.Config,
	attemptMetrics *stats.ReplicationAttemptMetrics,
	opts ...abstract.SinkOption,
) (abstract.AsyncSink, error) {
	makeStart := time.Now()
	lgr.Debugf("MakeAsyncSink START src=%s dst=%s", transfer.SrcType(), transfer.DstType())
	var pipelineAsync abstract.AsyncSink = nil
	runtime := buildTransformationRuntimeOpts(transfer, config.ReplicationStage)
	middleware, err := syncMiddleware(transfer, lgr, mtrcs, cp, attemptMetrics, runtime, opts...)
	if err != nil {
		lgr.Debugf("MakeAsyncSink FAILED (syncMiddleware) err=%v elapsed=%v", err, time.Since(makeStart))
		return nil, xerrors.Errorf("error building sync middleware pipeline: %w", err)
	}

	pipelineAsync, err = constructBaseAsyncSink(transfer, task, lgr, mtrcs, cp, middleware)
	if err != nil {
		if !xerrors.Is(err, NoAsyncSinkErr) {
			lgr.Debugf("MakeAsyncSink FAILED (constructBaseAsyncSink) err=%v elapsed=%v", err, time.Since(makeStart))
			return nil, errors.CategorizedErrorf(categories.Target, "failed to construct async sink: %w", err)
		}
		lgr.Debugf("MakeAsyncSink: no native async sink, constructing sync sink... elapsed=%v", time.Since(makeStart))
		sink, err := ConstructBaseSink(transfer, task, lgr, mtrcs, cp, config)
		if err != nil {
			lgr.Debugf("MakeAsyncSink FAILED (ConstructBaseSink) err=%v elapsed=%v", err, time.Since(makeStart))
			return nil, errors.CategorizedErrorf(categories.Target, "failed to construct sink: %w", err)
		}
		lgr.Debugf("MakeAsyncSink: wrapping sink into async pipeline... elapsed=%v", time.Since(makeStart))
		pipelineAsync = wrapSinkIntoAsyncPipeline(sink, transfer, lgr, mtrcs, middleware, config)
	} else {
		lgr.Debugf("MakeAsyncSink: native async sink created elapsed=%v", time.Since(makeStart))
	}
	pipelineAsync = synchronizer.Measurer(lgr)(pipelineAsync)
	lgr.Debugf("MakeAsyncSink DONE elapsed=%v", time.Since(makeStart))
	return pipelineAsync, nil
}

type transformationRuntimeOptsBuilder interface {
	BuildTransformationRuntimeOpts(replicationStage bool) abstract.TransformationRuntimeOpts
}

func buildTransformationRuntimeOpts(transfer *model.Transfer, replicationStage bool) abstract.TransformationRuntimeOpts {
	var runtime abstract.TransformationRuntimeOpts
	if builder, ok := transfer.Dst.(transformationRuntimeOptsBuilder); ok {
		runtime = builder.BuildTransformationRuntimeOpts(replicationStage)
	}
	runtime.JobIndex = transfer.CurrentJobIndex()
	return runtime
}

func MakeAsyncReplicationSink(
	transfer *model.Transfer,
	task *model.TransferOperation,
	lgr log.Logger,
	mtrcs core_metrics.Registry,
	cp coordinator.Coordinator,
	config middlewares.Config,
	partition abstract.Partition,
	attemptMetrics *stats.ReplicationAttemptMetrics,
	opts ...abstract.SinkOption,
) (abstract.QueueToS3Sink, error) {
	if err := model.ValidateQueueCDCReplication(
		transfer.Type,
		transfer.Src,
		transfer.Dst,
		transfer.Transformation,
		transfer.DataObjects,
	); err != nil {
		return nil, xerrors.Errorf("invalid async replication configuration: %w", err)
	}
	if mockDst, ok := transfer.Dst.(*model.QueueToS3MockDestination); ok {
		return mockDst.AsyncV2Factory(), nil
	}

	// Construct base async sink
	factory, ok := providers.Destination[providers.QueueToS3Sink](lgr, mtrcs, cp, transfer, task)
	if !ok {
		return nil, xerrors.Errorf("async v2 sink: %s: %T not supported", transfer.DstType(), transfer.Dst)
	}
	asyncSink, err := factory.AsyncV2Sink(config, partition, attemptMetrics)
	if err != nil {
		return nil, errors.CategorizedErrorf(categories.Target, "failed to construct async v2 sink: %w", err)
	}

	// Exactly-once across restarts: source redelivers un-acked offsets; OffsetDedup
	// skips up to the watermark from the destination-specific OffsetStore.
	if offsetStoreBuilder, ok := asyncSink.(offsetdedup.OffsetStoreBuilder); ok {
		offsetStore := offsetStoreBuilder.BuildOffsetStore()
		return offsetdedup.NewOffsetDedup(asyncSink, offsetStore, partition, lgr), nil
	}
	return asyncSink, nil
}

func syncMiddleware(transfer *model.Transfer, lgr log.Logger, mtrcs core_metrics.Registry, cp coordinator.Coordinator, attemptMetrics *stats.ReplicationAttemptMetrics, runtime abstract.TransformationRuntimeOpts, opts ...abstract.SinkOption) (abstract.Middleware, error) {
	transformer, err := middlewares.TransformationWithRuntimeOptions(transfer, lgr, mtrcs, runtime)
	if err != nil {
		return nil, xerrors.Errorf("unable to set transformation middleware: %w", err)
	}
	return func(pipeline abstract.Sinker) abstract.Sinker {
		fallbackStats := stats.NewFallbackStatsCombination(mtrcs)
		pipeline = middlewares.TargetFallbacks(transfer.TypeSystemVersion, transfer.Dst, lgr, fallbackStats.Target)(pipeline)
		pipeline = middlewares.SourceFallbacks(transfer.TypeSystemVersion, transfer.Src, lgr, fallbackStats.Source)(pipeline)

		pipeline = middlewares.OutputDataMetering()(pipeline)

		wrapperStats := attemptMetrics.BuildSinkStats(mtrcs)
		pipeline = middlewares.Statistician(lgr, wrapperStats)(pipeline)
		if dst, ok := transfer.Dst.(model.SystemTablesDependantDestination); !ok || !dst.ReliesOnSystemTablesTransferring() {
			pipeline = middlewares.Filter(mtrcs, middlewares.ExcludeSystemTables)(pipeline)
		}

		// TODO: apply this middleware for selected sinkers only
		pipeline = middlewares.NonRowSeparator()(pipeline)

		if transfer.Src.GetProviderType() != transfer.Dst.GetProviderType() && env.IsTest() {
			// only check type strictness in heterogenous transfers
			pipeline = middlewares.TypeStrictnessTracker(lgr, stats.NewTypeStrictnessStats(mtrcs))(pipeline)
		}

		pipeline = middlewares.PluggableTransformersChain(transfer, mtrcs, cp, runtime)(pipeline)
		pipeline = transformer(pipeline)

		for i := range opts {
			pipeline = opts[i](pipeline)
		}

		pipeline = middlewares.InputDataMetering()(pipeline)
		return pipeline
	}, nil
}

// ConstructBaseSink creates a sink of proper type
func ConstructBaseSink(transfer *model.Transfer, task *model.TransferOperation, lgr log.Logger, mtrcs core_metrics.Registry, cp coordinator.Coordinator, config middlewares.Config) (abstract.Sinker, error) {
	constructStart := time.Now()
	lgr.Debugf("ConstructBaseSink START dst=%s", transfer.DstType())
	switch dst := transfer.Dst.(type) {
	case *model.MockDestination:
		lgr.Debugf("ConstructBaseSink: MockDestination DONE elapsed=%v", time.Since(constructStart))
		return dst.SinkerFactory(), nil
	default:
		if !config.ReplicationStage {
			factory, ok := providers.Destination[providers.SnapshotSinker](lgr, mtrcs, cp, transfer, task)
			if ok {
				lgr.Debugf("ConstructBaseSink: SnapshotSink START elapsed=%v", time.Since(constructStart))
				res, err := factory.SnapshotSink(config)
				if err != nil {
					lgr.Debugf("ConstructBaseSink: SnapshotSink FAILED err=%v elapsed=%v", err, time.Since(constructStart))
					return nil, xerrors.Errorf("unable to create %T: %w", transfer.Src, err)
				}
				lgr.Debugf("ConstructBaseSink: SnapshotSink DONE elapsed=%v", time.Since(constructStart))
				return res, nil
			}
		}
		factory, ok := providers.Destination[providers.Sinker](lgr, mtrcs, cp, transfer, task)
		if !ok {
			lgr.Debugf("ConstructBaseSink FAILED: no factory for %s elapsed=%v", transfer.DstType(), time.Since(constructStart))
			return nil, xerrors.Errorf("sink: %s: %T not supported", transfer.DstType(), transfer.Dst)
		}
		lgr.Debugf("ConstructBaseSink: factory.Sink START elapsed=%v", time.Since(constructStart))
		res, err := factory.Sink(config)
		if err != nil {
			lgr.Debugf("ConstructBaseSink: factory.Sink FAILED err=%v elapsed=%v", err, time.Since(constructStart))
			return nil, xerrors.Errorf("unable to create %T: %w", transfer.Dst, err)
		}
		lgr.Debugf("ConstructBaseSink DONE elapsed=%v", time.Since(constructStart))
		return res, nil
	}
}

func constructBaseAsyncSink(transfer *model.Transfer, operation *model.TransferOperation, lgr log.Logger, mtrcs core_metrics.Registry, cp coordinator.Coordinator, middleware abstract.Middleware) (abstract.AsyncSink, error) {
	if asyncF, ok := providers.Destination[providers.AsyncSinker](lgr, mtrcs, cp, transfer, operation); ok {
		return asyncF.AsyncSink(middleware)
	}
	return nil, NoAsyncSinkErr
}

func wrapSinkIntoAsyncPipeline(sink abstract.Sinker, transfer *model.Transfer, lgr log.Logger, mtrcs core_metrics.Registry, middleware abstract.Middleware, config middlewares.Config) abstract.AsyncSink {
	sink = middlewares.ErrorTracker(mtrcs)(sink)
	if config.EnableRetries {
		sink = middlewares.Retrier(lgr, context.Background())(sink)
	}
	sink = middleware(sink)

	var pipelineAsync abstract.AsyncSink
	if bConfig := calculateBuffererConfig(transfer, config, lgr); bConfig != nil {
		pipelineAsync = bufferer.Bufferer(lgr, *bConfig, mtrcs)(sink)
		if memLimit, isEnabled := getMemoryThrottlerSettings(transfer); isEnabled {
			lgr.Info("memory throttler is enabled", log.String("limit", humanize.Bytes(memLimit)))
			pipelineAsync = memthrottle.MemoryThrottler(memthrottle.DefaultConfig(memLimit), lgr)(pipelineAsync)
		}
	} else {
		pipelineAsync = synchronizer.Synchronizer(lgr)(sink)
	}
	return pipelineAsync
}

func calculateBuffererConfig(transfer *model.Transfer, middlewaresConfig middlewares.Config, lgr log.Logger) *bufferer.BuffererConfig {
	if middlewaresConfig.NoData {
		return nil
	}

	bufferableDst, ok := transfer.Dst.(bufferer.Bufferable)
	if !ok {
		return nil
	}

	result := bufferableDst.BuffererConfig()
	if result == nil {
		logger.Log.Infof("Dst (type %T) is bufferable but decided not to use bufferer", transfer.Dst)
		return nil
	}

	if middlewaresConfig.ReplicationStage {
		if result.TriggingInterval == 0 {
			result.TriggingInterval = 333 * time.Millisecond
		}
	}

	// XXX: drop when https://st.yandex-team.ru/TM-4545 is resolved
	if result.TriggingInterval == 0 {
		result.TriggingInterval = 1 * time.Second
	}

	lgr.Info("bufferer config was calculated", log.Int("trigging_count", result.TriggingCount),
		log.UInt64("trigging_size", result.TriggingSize), log.Float64("trigging_interval_seconds", result.TriggingInterval.Seconds()))
	return result
}

func getMemoryThrottlerSettings(transfer *model.Transfer) (uint64, bool) {
	if val, err := transfer.FeatureLabel(model.FeatureLabelMemThrottle); err == nil && val == "on" {
		if rt, ok := transfer.Runtime.(abstract.LimitedResourceRuntime); ok {
			return rt.RAMGuarantee(), rt.RAMGuarantee() != 0
		}
	}
	return 0, false
}
