package middlewares

import (
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/transformer"
	"go.ytsaurus.tech/library/go/core/log"
)

func Transformation(transfer *model.Transfer, logger log.Logger, metrics core_metrics.Registry) (func(abstract.Sinker) abstract.Sinker, error) {
	return TransformationWithRuntimeOptions(transfer, logger, metrics, abstract.TransformationRuntimeOpts{
		JobIndex:            transfer.CurrentJobIndex(),
		ExactlyOnceSnapshot: false,
	})
}

func TransformationWithRuntimeOptions(transfer *model.Transfer, logger log.Logger, metrics core_metrics.Registry, runtime abstract.TransformationRuntimeOpts) (func(abstract.Sinker) abstract.Sinker, error) {
	if transfer.HasTransformation() {
		var transformChain []abstract.Transformer
		for index, cfg := range transfer.TransformationConfigs() {
			if runtime.ExactlyOnceSnapshot {
				if err := cfg.Validate(); err != nil {
					return nil, abstract.NewFatalError(xerrors.Errorf("invalid transformation at index %d: %w", index, err))
				}
			}
			tr, err := transformer.New(cfg.Type(), cfg.Config(), logger, runtime)
			if err != nil {
				return nil, xerrors.Errorf("unable to init: %s: %w", cfg.Type(), err)
			}
			transformChain = append(transformChain, tr)
		}
		transformChain = append(transformChain, transfer.Transformation.ExtraTransformers...)
		if runtime.ExactlyOnceSnapshot {
			for _, tr := range transformChain {
				preserver, ok := tr.(abstract.SnapshotPartPreserver)
				if !ok || !preserver.PreservesSnapshotParts() {
					return nil, abstract.NewFatalError(xerrors.Errorf("transformation %q does not support exactly-once snapshots", tr.Type()))
				}
			}
		}
		return transformer.Sinker(
			nil,
			runtime,
			transformChain,
			logger,
			metrics,
		), nil
	}
	return func(s abstract.Sinker) abstract.Sinker {
		return s
	}, nil
}
