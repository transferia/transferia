package storage_factory

import (
	"github.com/transferia/transferia/internal/logger"
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/providers"
)

var UnsupportedSourceErr = xerrors.New("Unsupported storage")

func NewStorage(transfer *model.Transfer, cp coordinator.Coordinator, registry core_metrics.Registry) (abstract.Storage, error) {
	return NewStorageForOperation(transfer, cp, registry, nil)
}

// TODO: remove NewStorageForOperation and add operation to NewStorage
func NewStorageForOperation(transfer *model.Transfer, cp coordinator.Coordinator, registry core_metrics.Registry, operation *model.TransferOperation) (abstract.Storage, error) {
	switch src := transfer.Src.(type) {
	case *model.MockSource:
		return src.StorageFactory(), nil
	default:
		snapshoter, ok := providers.SourceForOperation[providers.Snapshot](logger.Log, registry, cp, transfer, operation)
		if !ok {
			return nil, xerrors.Errorf("%w: %s: %T", UnsupportedSourceErr, transfer.SrcType(), transfer.Src)
		}
		res, err := snapshoter.Storage()
		if err != nil {
			return nil, xerrors.Errorf("unable to create %T: %w", transfer.Src, err)
		}
		return res, nil
	}
}
