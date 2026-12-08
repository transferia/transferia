package tasks

import (
	"context"

	"github.com/transferia/transferia/internal/logger"
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/util"
	"go.ytsaurus.tech/library/go/core/log"
)

type UploadSpec struct {
	Tables []abstract.TableDescription
}

func missingTables(present abstract.TableMap, requested []abstract.TableDescription) []string {
	var missing []string
	for _, table := range requested {
		if _, ok := present[table.ID()]; !ok {
			missing = append(missing, table.String())
		}
	}
	return missing
}

func inaccessibleTables(requested []abstract.TableDescription, srcStorage abstract.Storage) []string {
	accessCheckable, ok := srcStorage.(abstract.AccessCheckable)
	if !ok {
		return nil
	}

	result := make([]string, 0)
	for _, rTD := range requested {
		if !accessCheckable.TableAccessible(rTD) {
			result = append(result, rTD.String())
		}
	}

	return result
}

func Upload(ctx context.Context, cp coordinator.Coordinator, transfer model.Transfer, task *model.TransferOperation, spec UploadSpec, registry core_metrics.Registry) error {
	if task == nil {
		task = new(model.TransferOperation)
	}
	rollbacks := util.Rollbacks{}
	defer rollbacks.Do()

	snapshotLoader := NewSnapshotLoader(cp, task, &transfer, registry)
	defer snapshotLoader.Close()
	if !transfer.IsMain() {
		if err := snapshotLoader.UploadTables(ctx, nil, false); err != nil {
			return xerrors.Errorf("Snapshot loading failed: %w", err)
		}
		return nil
	}

	if !transfer.AsyncOperations {
		rollbacks.Add(func() {
			if err := cp.SetStatus(transfer.ID, model.Failed); err != nil {
				logger.Log.Error("Unable to change status", log.Any("id", transfer.ID), log.Any("task_id", task.OperationID))
			}
		})
		if err := StopJob(cp, transfer); err != nil {
			return xerrors.Errorf("stop job: %w", err)
		}
		if err := cp.SetStatus(transfer.ID, model.Scheduled); err != nil {
			return xerrors.Errorf("unable to set controlplane status: %w", err)
		}
	}

	if transfer.IsAbstract2() {
		if err := snapshotLoader.UploadV2(context.Background(), nil, spec.Tables); err != nil {
			return xerrors.Errorf("upload (v2) failed: %w", err)
		}
	} else {
		present, err := snapshotLoader.obtainSnapshotTables()
		if err != nil {
			return xerrors.Errorf("Failed to check tables' presence in source (%v): %w", transfer.ID, err)
		}
		if missing := missingTables(present, spec.Tables); len(missing) > 0 {
			return xerrors.Errorf("Missing tables in source (%v): %v", transfer.SrcType(), missing)
		}

		if inaccessible := inaccessibleTables(spec.Tables, snapshotLoader.sourceStorage); len(inaccessible) > 0 {
			return xerrors.Errorf("Inaccessible tables (for which data transfer is lacking read privilege) in source (%v): %v", transfer.SrcType(), inaccessible)
		}

		cleanupTableMap := map[abstract.TableID]abstract.TableInfo{}
		for _, t := range spec.Tables {
			if t.Filter == "" && t.Offset == 0 {
				cleanupTableMap[t.ID()] = abstract.TableInfo{EtaRow: t.EtaRow, IsView: false, Schema: nil}
			}
		}
		if err := snapshotLoader.CleanupSinker(cleanupTableMap); err != nil {
			return xerrors.Errorf("Failed to clean up pusher: %w", err)
		}
		if err := snapshotLoader.UploadTables(ctx, spec.Tables, false); err != nil {
			return xerrors.Errorf("Failed to UploadTables (%v): %w", transfer.ID, err)
		}
	}

	if !transfer.AsyncOperations {
		if err := StartJob(ctx, cp, transfer, task); err != nil {
			return xerrors.Errorf("unable to start job: %w", err)
		}
	}

	rollbacks.Cancel()
	return nil
}
