package dblog

import (
	"encoding/json"
	"testing"

	"github.com/jackc/pgtype"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
)

func TestSnapshotReusesRegisteredParts(t *testing.T) {
	const operationID = "activation"
	cp := coordinator.NewStatefulFakeClient()
	transfer := &model.Transfer{ID: "transfer"}
	require.NoError(t, WriteSnapshotState(cp, transfer.ID, SnapshotState{OperationID: operationID}))

	table := abstract.TableDescription{Schema: "public", Name: "events"}
	cut := []BoundValue{{TypeOID: pgtype.Int4OID, Value: "1:10"}}
	var plan []abstract.TableDescription
	for i, part := range []Part{{Upper: cut}, {Lower: cut}} {
		part.OperationID = operationID
		part.Table = table.ID()
		part.ID = partID(operationID, table, uint64(i))
		part.Mode = TableModeRanges
		part.PrimaryKey = []KeyColumn{{TypeOID: pgtype.Int4OID, Schema: abstract.ColSchema{ColumnName: "id", PrimaryKey: true}}}
		predicate, err := part.Predicate()
		require.NoError(t, err)
		payload, err := json.Marshal(part)
		require.NoError(t, err)
		description := table
		description.Filter = abstract.WhereStatement(parentOnlyFilterPrefix+table.Fqtn()+"|") + predicate
		description.SetPayload(payload)
		plan = append(plan, description)
	}
	parts := abstract.NewOperationTablePartFromDescriptionArr(operationID, plan...)
	require.NoError(t, cp.CreateOperationTablesParts(operationID, []*abstract.OperationTablePart{parts[1], parts[0]}))
	assigned, err := cp.AssignOperationTablePart(operationID, 2)
	require.NoError(t, err)
	require.Equal(t, parts[1].PartIndex, assigned.PartIndex)
	assigned.CompletedRows, assigned.ReadBytes = 3, 80
	parts[0].Completed = true
	require.NoError(t, cp.UpdateOperationTablesParts(operationID, []*abstract.OperationTablePart{assigned, parts[0]}))
	saved, err := cp.GetOperationTablesParts(operationID)
	require.NoError(t, err)

	snapshot := NewSnapshot(nil, nil, "", operationID, transfer, cp, logger.Log)
	extra := abstract.TableDescription{Schema: "public", Name: "new_table"}
	require.Error(t, snapshot.BeginSnapshot(t.Context(), extra))
	require.Error(t, snapshot.BeginSnapshot(t.Context(), table, extra))
	require.NoError(t, snapshot.BeginSnapshot(t.Context(), table))
	memory, err := snapshot.BuildSharedMemory(t.Context(), transfer, abstract.WorkerTypeMain, cp)
	require.NoError(t, err)
	restored, err := snapshot.ShardTable(t.Context(), table)
	require.NoError(t, err)
	require.Equal(t, plan, restored)
	require.NoError(t, memory.Store(abstract.NewOperationTablePartFromDescriptionArr(operationID, restored...)))
	after, err := cp.GetOperationTablesParts(operationID)
	require.NoError(t, err)
	require.Equal(t, saved, after)
}
