package dblog

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgtype"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/dblog"
	"github.com/transferia/transferia/pkg/dblog/tablequery"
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

type chunkQueryFunc func(context.Context, tablequery.TableQuery, abstract.Pusher) error

func (f chunkQueryFunc) LoadQueryTable(ctx context.Context, query tablequery.TableQuery, push abstract.Pusher) error {
	return f(ctx, query, push)
}

func TestPartQueryStorageCursorReplacesLowerBound(t *testing.T) {
	part := Part{
		Mode: TableModeRanges,
		PrimaryKey: []KeyColumn{
			{TypeOID: pgtype.Int4OID, Schema: abstract.ColSchema{ColumnName: "a", OriginalType: "pg:integer"}},
			{TypeOID: pgtype.Int4OID, Schema: abstract.ColSchema{ColumnName: "b", OriginalType: "pg:integer"}},
		},
		Lower: []BoundValue{{TypeOID: pgtype.Int4OID, Value: "1:10"}, {TypeOID: pgtype.Int4OID, Value: "1:0"}},
		Upper: []BoundValue{{TypeOID: pgtype.Int4OID, Value: "1:90"}, {TypeOID: pgtype.Int4OID, Value: "1:0"}},
	}
	const (
		lower = abstract.WhereStatement(`ROW("a", "b") >= ROW(E'10'::integer, E'0'::integer)`)
		upper = abstract.WhereStatement(`ROW("a", "b") < ROW(E'90'::integer, E'0'::integer)`)
	)
	base := abstract.FiltersIntersection(upper, "active")
	keys := []string{"a", "b"}
	var filters []abstract.WhereStatement
	reader := chunkQueryFunc(func(_ context.Context, query tablequery.TableQuery, push abstract.Pusher) error {
		filters = append(filters, query.Filter)
		if len(filters) != 1 {
			return nil
		}
		return push([]abstract.ChangeItem{{
			Kind: abstract.InsertKind, ColumnNames: keys, ColumnValues: []any{"20", "3"},
			TableSchema: abstract.NewTableSchema([]abstract.ColSchema{{ColumnName: "a", PrimaryKey: true}, {ColumnName: "b", PrimaryKey: true}}),
		}})
	})
	storage, err := newPartQueryStorage(reader, part, "active")
	require.NoError(t, err)
	newIterator := func(cursor []string) *dblog.IncrementalIterator {
		query := tablequery.NewTableQuery(abstract.TableID{Name: "items"}, true, abstract.NoFilter, 0, 1)
		query.QuotedPrimaryKey = []string{`"a"`, `"b"`}
		represent := func(value any, _ abstract.ColSchema) (string, error) { return value.(string), nil }
		iter, err := dblog.NewIncrementalIterator(logger.Log, storage, query, dblog.NewMockSignalTable(), represent, keys, cursor, 1)
		require.NoError(t, err)
		iter.IsPartScan = true
		return iter
	}

	iter := newIterator(nil)
	_, err = iter.Next(t.Context())
	require.NoError(t, err)
	_, err = iter.Next(t.Context())
	require.NoError(t, err)
	_, err = newIterator([]string{"50", "7"}).Next(t.Context())
	require.NoError(t, err)
	require.Equal(t, []abstract.WhereStatement{
		abstract.FiltersIntersection(base, lower),
		abstract.FiltersIntersection(base, `("a","b") > (20,3)`),
		abstract.FiltersIntersection(base, `("a","b") > (50,7)`),
	}, filters)
}

// Only the watermark path may be used for a reader that supports it.
type partReaderProbe struct {
	chunkQueryFunc
	low    uuid.UUID
	filter abstract.WhereStatement
}

func (r *partReaderProbe) LoadChunkAfterWatermark(_ context.Context, query tablequery.TableQuery, low uuid.UUID, _ abstract.Pusher) error {
	r.low, r.filter = low, query.Filter
	return nil
}

func TestPartQueryStorageForwardsLowWatermark(t *testing.T) {
	reader := &partReaderProbe{chunkQueryFunc: func(context.Context, tablequery.TableQuery, abstract.Pusher) error {
		t.Fatal("shard bypassed watermark reader")
		return nil
	}}
	storage := partQueryStorage{TableQueryable: reader, lower: "id >= 10", baseFilter: "id < 20"}
	signal := dblog.NewMockSignalTable()
	signal.CreateWatermarkF = func(context.Context, abstract.TableID, dblog.WatermarkType, []string) (uuid.UUID, error) {
		return uuid.New(), nil
	}
	query := tablequery.NewTableQuery(abstract.TableID{Name: "items"}, true, abstract.NoFilter, 0, 10)
	iter, err := dblog.NewIncrementalIterator(logger.Log, storage, query, signal, nil, []string{"id"}, nil, 10)
	require.NoError(t, err)
	iter.IsPartScan = true
	_, err = iter.Next(t.Context())
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, reader.low)
	require.Equal(t, iter.LowWatermarkUUID, reader.low)
	require.Equal(t, abstract.FiltersIntersection("id < 20", "id >= 10"), reader.filter)
}
