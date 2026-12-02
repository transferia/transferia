package tasks

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	mockstorage "github.com/transferia/transferia/tests/helpers/mock_storage"
)

type activationStatusRecorder struct {
	*coordinator.CoordinatorNoOp
	statuses []model.TransferStatus
}

func (c *activationStatusRecorder) SetStatus(_ string, status model.TransferStatus) error {
	c.statuses = append(c.statuses, status)
	return nil
}

func TestActivateDeliveryFailureStatus(test *testing.T) {
	for _, scenario := range []struct {
		name         string
		transferType abstract.TransferType
		async        bool
	}{
		{name: "sync snapshot", transferType: abstract.TransferTypeSnapshotOnly, async: false},
		{name: "sync replication", transferType: abstract.TransferTypeIncrementOnly, async: false},
		{name: "sync snapshot and replication", transferType: abstract.TransferTypeSnapshotAndIncrement, async: false},
		{name: "async snapshot and replication", transferType: abstract.TransferTypeSnapshotAndIncrement, async: true},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			sourceErr := errors.New("list source tables")
			storage := mockstorage.NewMockStorage()
			storage.TableListF = func(abstract.IncludeTableList) (abstract.TableMap, error) {
				return nil, sourceErr
			}
			transfer := new(model.Transfer)
			transfer.Type = scenario.transferType
			transfer.AsyncOperations = scenario.async
			source := new(model.MockSource)
			source.StorageFactory = func() abstract.Storage { return storage }
			transfer.Src = source
			cp := &activationStatusRecorder{CoordinatorNoOp: coordinator.NewFakeClient(), statuses: nil}

			err := ActivateDelivery(context.Background(), new(model.TransferOperation), cp, *transfer, solomon.NewRegistry(nil))
			require.ErrorIs(test, err, sourceErr)
			require.Empty(test, cp.statuses)
		})
	}
}
