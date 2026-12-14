package batchsplitter

import (
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/transformer"
	"go.ytsaurus.tech/library/go/core/log"
)

const Type = abstract.TransformerType("batch_splitter")

func init() {
	transformer.Register[Config](
		Type,
		func(cfg Config, lgr log.Logger, _ abstract.TransformationRuntimeOpts) (abstract.Transformer, error) {
			return &BatchSplitterTransformer{
				config: cfg,
				logger: lgr,
			}, nil
		},
	)
}

type Config struct {
	MaxItemsPerBatch int `json:"max_items_per_batch"`
}

type BatchSplitterTransformer struct {
	config Config
	logger log.Logger
}

var _ abstract.SnapshotPartPreserver = (*BatchSplitterTransformer)(nil)

func (t *BatchSplitterTransformer) PreservesSnapshotParts() bool {
	return t.config.MaxItemsPerBatch > 0
}

func (t *BatchSplitterTransformer) Type() abstract.TransformerType {
	return Type
}

func (t *BatchSplitterTransformer) Apply(input []abstract.ChangeItem) abstract.TransformerResult {
	return abstract.TransformerResult{
		Transformed: input,
		Errors:      nil,
	}
}

func (t *BatchSplitterTransformer) Suitable(abstract.TableID, *abstract.TableSchema) bool {
	return true
}

func (t *BatchSplitterTransformer) ResultSchema(original *abstract.TableSchema) (*abstract.TableSchema, error) {
	return original, nil
}

func (t *BatchSplitterTransformer) Description() string {
	return "Split one batch into many, useful when changes are heavy or when target throughput is less than source"
}
