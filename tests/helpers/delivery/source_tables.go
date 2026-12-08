package delivery

import (
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/storage_factory"
	"github.com/transferia/transferia/pkg/worker/tasks"
)

// ObtainAllSrcTables lists source tables using a temporary storage.
func ObtainAllSrcTables(transfer *model.Transfer, registry core_metrics.Registry) (abstract.TableMap, error) {
	srcStorage, err := storage_factory.NewStorage(transfer, coordinator.NewFakeClient(), registry)
	if err != nil {
		return nil, xerrors.Errorf("failed to resolve storage: %w", err)
	}
	defer srcStorage.Close()
	return tasks.ListSourceTables(srcStorage, transfer)
}
