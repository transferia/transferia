package abstract

import (
	"sync"

	"github.com/transferia/transferia/library/go/core/xerrors"
)

var (
	transformersLock sync.Mutex
	transformers     = make(map[string]SinkOption)
)

func AddTransformer(transformerName string, transformer SinkOption) error {
	transformersLock.Lock()
	defer transformersLock.Unlock()

	if _, ok := transformers[transformerName]; ok {
		return xerrors.Errorf("transformer added more than once: %s", transformerName)
	}

	transformers[transformerName] = transformer
	return nil
}

// SnapshotPartPreserver keeps the Init/Done events around each part and routes
// them and all output rows to the same (table ID, PartID) on every attempt.
type SnapshotPartPreserver interface {
	PreservesSnapshotParts() bool
}

type TransformationRuntimeOpts struct {
	JobIndex            int
	ExactlyOnceSnapshot bool
}

type TransformerType string

type Transformer interface {
	Type() TransformerType
	Description() string
	Suitable(table TableID, schema *TableSchema) bool
	ResultSchema(original *TableSchema) (*TableSchema, error)
	Apply(input []ChangeItem) TransformerResult
}

type TransformerResult struct {
	Transformed []ChangeItem
	Errors      []TransformerError
}

type TransformerError struct {
	Input ChangeItem
	Error error
}
