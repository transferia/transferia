package dblog

import (
	"context"

	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/util"
	"go.ytsaurus.tech/library/go/core/log"
)

const snapshotStateKey = "postgres_dblog_snapshot"

type SnapshotState struct {
	// OperationID identifies the operation that planned the parts, even when a later operation schedules them.
	OperationID string
	Completed   bool
	// CompletedByOperationID identifies the activation that set Completed.
	CompletedByOperationID string `json:",omitempty"`
}

func ReadSnapshotState(cp coordinator.Coordinator, transferID string) (SnapshotState, error) {
	var state SnapshotState
	values, err := cp.GetTransferStateByKeys(transferID, []string{snapshotStateKey})
	if err != nil {
		return state, xerrors.Errorf("read DBLog snapshot state: %w", err)
	}
	if value := values[snapshotStateKey]; value != nil {
		if value.Generic == nil {
			return state, xerrors.Errorf("empty DBLog snapshot state")
		}
		if err := util.MapFromJSON(value.Generic, &state); err != nil {
			return state, xerrors.Errorf("decode DBLog snapshot state: %w", err)
		}
		if state.OperationID == "" {
			return state, xerrors.Errorf("DBLog snapshot state has no operation ID")
		}
	}
	return state, nil
}

func WriteSnapshotState(cp coordinator.Coordinator, transferID string, state SnapshotState) error {
	return cp.SetTransferState(transferID, map[string]*coordinator.TransferStateData{
		snapshotStateKey: {Generic: state},
	})
}

func CleanupSnapshot(ctx context.Context, cp coordinator.Coordinator, conn *pgxpool.Pool, transferID, keeperSchema, operationID string, logger log.Logger, dropSlot func(string) error) error {
	if err := DeleteWatermarks(ctx, conn, keeperSchema, transferID); err != nil {
		return xerrors.Errorf("delete legacy DBLog signals: %w", err)
	}
	if operationID == "" {
		return nil
	}
	tasks, err := cp.GetOperationTablesParts(operationID)
	if err != nil {
		return xerrors.Errorf("read DBLog tasks for cleanup: %w", err)
	}
	for _, task := range tasks {
		part, err := DecodePart(*task.ToTableDescription())
		if err != nil {
			return xerrors.Errorf("decode DBLog part for cleanup: %w", err)
		}
		slot := PartSlotName(part)
		if err := dropSlot(slot); err != nil {
			return xerrors.Errorf("drop DBLog part slot: %w", err)
		}
		removePartKeeperRow(ctx, conn, keeperSchema, slot, logger)
		if err := DeleteWatermarks(ctx, conn, keeperSchema, transferID+"/"+part.ID); err != nil {
			return xerrors.Errorf("delete DBLog part signals: %w", err)
		}
	}
	if err := DeleteWatermarks(ctx, conn, keeperSchema, transferID+"/"+operationID); err != nil {
		return xerrors.Errorf("delete final DBLog signal: %w", err)
	}
	return cp.RemoveTransferState(transferID, []string{snapshotStateKey})
}
