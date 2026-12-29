package dblog

import (
	"math"
	"testing"

	"github.com/jackc/pgtype"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
)

func TestWALKeyIdentity(t *testing.T) {
	for _, tc := range []struct {
		name        string
		oid         uint32
		left, right any
		equal       bool
	}{
		{"numeric_scale", pgtype.NumericOID, "1.00", "1e0", true},
		{"numeric_infinity", pgtype.NumericOID, "Infinity", "-Infinity", false},
		{"sampled_infinity", pgtype.NumericOID, &pgtype.Numeric{Status: pgtype.Present, InfinityModifier: pgtype.Infinity}, "Infinity", true},
		{"bpchar_padding", pgtype.BPCharOID, &pgtype.BPChar{String: "a ", Status: pgtype.Present}, "a", true},
		{"nan_payload", pgtype.Float8OID, math.NaN(), math.Float64frombits(0x7ff8000000000042), true},
		{"signed_zero", pgtype.Float8OID, &pgtype.Float8{Float: math.Copysign(0, -1), Status: pgtype.Present}, float64(0), true},
		{"bit_length", pgtype.VarbitOID, "1", "10", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			order, err := NewLocalKeyOrder([]KeyColumn{{TypeOID: tc.oid, CollationOID: 950, CollationName: "C", CollationProvider: "c"}})
			require.NoError(t, err)
			left, right := []any{tc.left}, []any{tc.right}
			sign, err := order.Compare(left, right)
			require.NoError(t, err)
			leftID, err := order.KeyID(left)
			require.NoError(t, err)
			rightID, err := order.KeyID(right)
			require.NoError(t, err)
			require.Equal(t, tc.equal, sign == 0)
			require.Equal(t, tc.equal, leftID == rightID)
		})
	}
	_, err := localValue(pgtype.OIDOID, (*pgtype.OID)(nil))
	require.Error(t, err)
	_, err = localValue(pgtype.Int4OID, (*pgtype.Int4)(nil))
	require.Error(t, err)
}

func TestWALFilterRejectsUnexpectedSnapshotEvents(t *testing.T) {
	var filter WALFilter
	_, err := filter.Normalize(t.Context(), []abstract.ChangeItem{{Kind: abstract.InitShardedTableLoad, Schema: "public", Table: "test"}})
	require.ErrorContains(t, err, "unexpected event in snapshot WAL")
}

func TestWALFilterDoesNotRouteSystemTableRows(t *testing.T) {
	var filter WALFilter
	table := abstract.TableID{Namespace: "public", Name: SignalTableName}
	rows, err := filter.Normalize(t.Context(), []abstract.ChangeItem{{Kind: abstract.InsertKind, Schema: table.Namespace, Table: table.Name}})
	require.NoError(t, err)
	require.Empty(t, rows)

	part := Part{
		ID: "system", Table: table, Mode: TableModeUnsharded,
		PrimaryKey: []KeyColumn{{Schema: abstract.ColSchema{ColumnName: "id", PrimaryKey: true}, TypeOID: pgtype.Int4OID}},
	}
	require.ErrorContains(t, filter.AddPart(part), "system table")
}

func TestWALUpdateOwners(t *testing.T) {
	table := abstract.TableID{Namespace: "public", Name: "test"}
	column := abstract.ColSchema{ColumnName: "id", PrimaryKey: true}
	low := Part{ID: "low", Table: table, Mode: TableModeRanges, PrimaryKey: []KeyColumn{{Schema: column, TypeOID: pgtype.Int4OID}}}
	high := low
	high.ID = "high"
	cut := []BoundValue{{TypeOID: pgtype.Int4OID, Value: "1:10"}}
	low.Upper, high.Lower = cut, cut
	update := abstract.ChangeItem{
		Kind: abstract.UpdateKind, Schema: table.Namespace, Table: table.Name,
		TableSchema: abstract.NewTableSchema([]abstract.ColSchema{column}),
		ColumnNames: []string{"id"}, ColumnValues: []any{int32(10)},
		OldKeys: abstract.OldKeysType{KeyNames: []string{"id"}, KeyValues: []any{int32(9)}},
	}
	var filter WALFilter
	result, err := filter.Normalize(t.Context(), []abstract.ChangeItem{update})
	require.NoError(t, err)
	require.Empty(t, result)
	require.NoError(t, filter.AddPart(low))
	duplicate := low
	duplicate.Table.Name = "another_table"
	require.ErrorContains(t, filter.AddPart(duplicate), "duplicate part")
	fallback := high
	fallback.Mode = TableModeUnsharded
	require.ErrorContains(t, filter.AddPart(fallback), "multiple owners")
	require.NoError(t, filter.AddPart(high))
	result, err = filter.Normalize(t.Context(), []abstract.ChangeItem{update})
	require.NoError(t, err)
	require.Len(t, result, 2)
	require.Equal(t, low.ID, result[0].PartID)
	require.Equal(t, high.ID, result[1].PartID)

	for _, tc := range []struct {
		name  string
		parts []Part
		kinds []abstract.Kind
	}{
		{"both", []Part{high, low}, []abstract.Kind{abstract.DeleteKind, abstract.InsertKind}},
		{"leaving", []Part{low}, []abstract.Kind{abstract.DeleteKind}},
		{"entering", []Part{high}, []abstract.Kind{abstract.InsertKind}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filter, err := NewWALFilter(tc.parts)
			require.NoError(t, err)
			result, err := filter.Normalize(t.Context(), []abstract.ChangeItem{update})
			require.NoError(t, err)
			require.Len(t, result, len(tc.kinds))
			for i, kind := range tc.kinds {
				require.Equal(t, kind, result[i].Kind)
				if kind == abstract.DeleteKind {
					require.Equal(t, low.ID, result[i].PartID)
				} else {
					require.Equal(t, high.ID, result[i].PartID)
				}
			}
		})
	}

	// An omitted TOAST column is immaterial to a delete and required for an upsert.
	update.TableSchema = abstract.NewTableSchema([]abstract.ColSchema{column, {ColumnName: "payload"}})
	leaving, err := NewWALFilter([]Part{low})
	require.NoError(t, err)
	deletions, err := leaving.Normalize(t.Context(), []abstract.ChangeItem{update})
	require.NoError(t, err)
	require.Len(t, deletions, 1)
	require.Equal(t, abstract.DeleteKind, deletions[0].Kind)
	require.Equal(t, []any{int32(9)}, deletions[0].OldKeys.KeyValues)
	entering, err := NewWALFilter([]Part{high})
	require.NoError(t, err)
	_, err = entering.Normalize(t.Context(), []abstract.ChangeItem{update})
	require.True(t, abstract.IsFatal(err))
	require.ErrorContains(t, err, "missing writable column")
	require.ErrorContains(t, err, "REPLICA IDENTITY FULL")

	// A subsequent in-place update must not turn an omitted value into NULL.
	inPlace := update
	inPlace.OldKeys = abstract.OldKeysType{KeyNames: []string{"id"}, KeyValues: []any{int32(10)}}
	changes, err := entering.Normalize(t.Context(), []abstract.ChangeItem{inPlace})
	require.NoError(t, err)
	require.Len(t, changes, 1)
	require.Equal(t, abstract.UpdateKind, changes[0].Kind)
	require.Equal(t, high.ID, changes[0].PartID)
	require.Equal(t, inPlace.OldKeys, changes[0].OldKeys)
	require.Equal(t, []string{"id"}, changes[0].ColumnNames)

	// Omitting a generated column does not prevent an upsert, even for an explicit NULL.
	inPlace.TableSchema = abstract.NewTableSchema([]abstract.ColSchema{column, {ColumnName: "payload"}, {ColumnName: "size", Expression: "length(payload)"}})
	inPlace.ColumnNames = []string{"id", "payload"}
	inPlace.ColumnValues = []any{int32(10), nil}
	changes, err = entering.Normalize(t.Context(), []abstract.ChangeItem{inPlace})
	require.NoError(t, err)
	require.Len(t, changes, 1)
	require.Equal(t, abstract.InsertKind, changes[0].Kind)
	require.Equal(t, inPlace.ColumnValues, changes[0].ColumnValues)

	high.Lower = nil
	overlapping, err := NewWALFilter([]Part{low, high})
	require.NoError(t, err)
	_, err = overlapping.Normalize(t.Context(), []abstract.ChangeItem{update})
	require.ErrorContains(t, err, "ranges overlap")
}

func TestWALFilterPreservesRepeatedEffectsInOrder(t *testing.T) {
	table := abstract.TableID{Namespace: "public", Name: "events"}
	id := abstract.ColSchema{ColumnName: "id", PrimaryKey: true}
	schema := abstract.NewTableSchema([]abstract.ColSchema{id, {ColumnName: "payload"}})
	filter, err := NewWALFilter([]Part{{
		ID: "all", Table: table, Mode: TableModeRanges,
		PrimaryKey: []KeyColumn{{Schema: id, TypeOID: pgtype.NumericOID}},
	}})
	require.NoError(t, err)

	insert := func(key, payload string) abstract.ChangeItem {
		return abstract.ChangeItem{
			Kind: abstract.InsertKind, Schema: table.Namespace, Table: table.Name, TableSchema: schema,
			ColumnNames: []string{"id", "payload"}, ColumnValues: []any{key, payload},
		}
	}
	update := insert("1e0", "updated")
	update.Kind = abstract.UpdateKind
	update.OldKeys = abstract.OldKeysType{KeyNames: []string{"id"}, KeyValues: []any{"1.00"}}
	deletion := abstract.ChangeItem{
		Kind: abstract.DeleteKind, Schema: table.Namespace, Table: table.Name, TableSchema: schema,
		OldKeys: abstract.OldKeysType{KeyNames: []string{"id"}, KeyValues: []any{"1"}},
	}

	result, err := filter.Normalize(t.Context(), []abstract.ChangeItem{insert("1.00", "first"), insert("2", "other"), update, deletion})
	require.NoError(t, err)
	type effect struct {
		kind   abstract.Kind
		values []any
	}
	var effects []effect
	for _, row := range result {
		values := row.ColumnValues
		if row.Kind == abstract.DeleteKind {
			values = row.OldKeys.KeyValues
		}
		effects = append(effects, effect{kind: row.Kind, values: values})
	}
	require.Equal(t, []effect{
		{kind: abstract.InsertKind, values: []any{"1.00", "first"}},
		{kind: abstract.InsertKind, values: []any{"2", "other"}},
		{kind: abstract.InsertKind, values: []any{"1e0", "updated"}},
		{kind: abstract.DeleteKind, values: []any{"1"}},
	}, effects)
}

func TestSavedRangeCover(t *testing.T) {
	key := []KeyColumn{{TypeOID: pgtype.NumericOID}}
	parts := []Part{
		{Mode: TableModeRanges, PrimaryKey: key, Lower: []BoundValue{{TypeOID: pgtype.NumericOID, Value: "1:100:-2"}}},
		{Mode: TableModeRanges, PrimaryKey: key, Upper: []BoundValue{{TypeOID: pgtype.NumericOID, Value: "1:1:0"}}},
	}
	table := abstract.TableID{Namespace: "public", Name: "events"}
	require.NoError(t, validateRangeCover(table, parts))
	for _, lower := range []string{"1:0:0", "1:2:0"} {
		parts[0].Lower[0].Value = lower
		require.ErrorContains(t, validateRangeCover(table, parts), "gap or overlap")
	}
}
