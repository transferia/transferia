package batchsplitter

import (
	"github.com/transferia/transferia/internal/logger"
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/middlewares"
	"github.com/transferia/transferia/pkg/transformer"
	"github.com/transferia/transferia/pkg/util"
)

func PluggableBatchSplitterTransformer(transfer *model.Transfer, _ core_metrics.Registry, _ coordinator.Coordinator, runtime abstract.TransformationRuntimeOpts) func(abstract.Sinker) abstract.Sinker {
	if transfer.Transformation == nil || transfer.Transformation.Transformers == nil {
		return IdentityMiddleware
	}

	config := transferNeedDetector(transfer.Transformation.Transformers, runtime.ExactlyOnceSnapshot)
	if config == nil {
		return IdentityMiddleware
	}

	return func(s abstract.Sinker) abstract.Sinker {
		return newPluggableTransformer(s, *config)
	}
}

var IdentityMiddleware = func(s abstract.Sinker) abstract.Sinker { return s }

func transferNeedDetector(transformers *transformer.Transformers, exactlyOnceSnapshot bool) *Config {
	for _, t := range transformers.Transformers {
		value, ok := t[Type]
		if exactlyOnceSnapshot && t.Type() == Type {
			value, ok = t.Config(), true
		}
		if !ok {
			continue
		}
		var cfg Config
		if err := util.MapFromJSON(value, &cfg); err != nil {
			logger.Log.Errorf("unable to map batch splitter config: %v", err)
			return nil
		}
		return &cfg
	}
	return nil
}

type pluggableTransformer struct {
	sink   abstract.Sinker
	config Config
}

func newPluggableTransformer(s abstract.Sinker, cfg Config) abstract.Sinker {
	return &pluggableTransformer{s, cfg}
}

func (d *pluggableTransformer) Close() error {
	return d.sink.Close()
}

func (d *pluggableTransformer) Push(items []abstract.ChangeItem) error {
	logger.Log.Debugf("Batch splitter got %d items, making %d-length batches", len(items), d.config.MaxItemsPerBatch)
	for start := 0; start < len(items); start += d.config.MaxItemsPerBatch {
		end := min(start+d.config.MaxItemsPerBatch, len(items))
		err := d.sink.Push(items[start:end])
		if err != nil {
			return err
		}
	}
	return nil
}

func init() {
	middlewares.PlugTransformer(PluggableBatchSplitterTransformer)
}
