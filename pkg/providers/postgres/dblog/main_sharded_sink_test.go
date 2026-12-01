package dblog

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
	mocksink "github.com/transferia/transferia/tests/helpers/mock_sink"
)

func TestMainShardedSinkAppliesFinalBatch(t *testing.T) {
	writeErr := errors.New("write failed")
	for _, test := range []struct {
		name     string
		failOnID int32
		recovery bool
	}{
		{name: "complete after writing the tail"},
		{name: "prefix write fails", failOnID: 1},
		{name: "tail write fails", failOnID: 2},
		{name: "recovery waits for the fresh terminal watermark", recovery: true},
		{name: "recovery write fails", failOnID: 2, recovery: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			owned := abstract.TableID{Namespace: "public", Name: "owned"}
			pending := abstract.TableID{Namespace: "public", Name: "pending"}
			column := abstract.ColSchema{ColumnName: "id", PrimaryKey: true, DataType: "int32"}
			filter, err := NewWALFilter([]Part{{
				ID: "owned", Table: owned, Mode: TableModeUnsharded, PrimaryKey: []KeyColumn{{Schema: column}},
			}})
			require.NoError(t, err)
			row := func(id int32) abstract.ChangeItem {
				return abstract.ChangeItem{
					Kind: abstract.InsertKind, Schema: owned.Namespace, Table: owned.Name,
					ColumnNames: []string{"id"}, ColumnValues: []any{id},
					TableSchema: abstract.NewTableSchema([]abstract.ColSchema{column}),
				}
			}
			terminal := abstract.ChangeItem{
				Kind: abstract.InsertKind, Schema: "public", Table: SignalTableName,
				ColumnValues: []any{pending.Namespace, pending.Name, "transfer/last", "mark", "T"},
			}

			var delivered []any
			var completions int
			var stopRequests int
			sink := &mainShardedSink{
				AsyncSink: mocksink.NewMockAsyncSink(func(changes []abstract.ChangeItem) error {
					for _, change := range changes {
						if change.ColumnValues[0] == test.failOnID {
							return writeErr
						}
						delivered = append(delivered, change.ColumnValues[0])
					}
					return nil
				}),
				ctx:          t.Context(),
				keeperSchema: "public",
				pendingParts: map[string]Part{
					"transfer/last": {
						ID: "last", Table: pending, Mode: TableModeUnsharded, PrimaryKey: []KeyColumn{{Schema: column}},
					},
				},
				filter: *filter,
				partTerminalStatus: func(context.Context, string, Part, string) (bool, bool, error) {
					return true, true, nil
				},
				persistCompletion: func(context.Context) error {
					require.Equal(t, []any{int32(1), int32(2)}, delivered)
					completions++
					return nil
				},
				requestStop: func() {
					require.Equal(t, 1, completions)
					stopRequests++
				},
			}

			if test.recovery {
				sink.pendingParts = nil
				sink.finalWatermarkUUID = "00000000-0000-0000-0000-000000000002"
				terminal.ColumnValues = []any{"public", SignalTableName, "transfer/activation", "00000000-0000-0000-0000-000000000001", "T"}
				require.NoError(t, <-sink.AsyncPush([]abstract.ChangeItem{terminal}))
				require.Zero(t, completions)
				require.Zero(t, stopRequests)
				terminal.ColumnValues[markColumnIndex] = sink.finalWatermarkUUID
			}

			err = <-sink.AsyncPush([]abstract.ChangeItem{row(1), terminal, row(2)})
			if test.failOnID != 0 {
				require.ErrorIs(t, err, writeErr)
				require.Zero(t, completions)
				require.ErrorIs(t, <-sink.AsyncPush([]abstract.ChangeItem{row(2)}), writeErr)
				require.Zero(t, stopRequests)
				return
			}
			require.NoError(t, err)
			// A polling window can contain another batch after its terminal watermark.
			require.NoError(t, <-sink.AsyncPush([]abstract.ChangeItem{row(3)}))
			require.Equal(t, 1, completions)
			require.Equal(t, 1, stopRequests)
			require.Equal(t, []any{int32(1), int32(2), int32(3)}, delivered)
		})
	}
}

func TestMainShardedSinkSkipsSupersededTerminalWatermark(t *testing.T) {
	const scope = "transfer/part"
	const staleUUID = "00000000-0000-0000-0000-000000000001"
	const currentUUID = "00000000-0000-0000-0000-000000000002"
	table := abstract.TableID{Namespace: "public", Name: "data"}
	column := abstract.ColSchema{ColumnName: "id", PrimaryKey: true, DataType: "int32"}
	part := Part{ID: "part", Table: table, Mode: TableModeUnsharded, PrimaryKey: []KeyColumn{{Schema: column}}}
	terminal := func(markUUID string) abstract.ChangeItem {
		return abstract.ChangeItem{
			Kind: abstract.UpdateKind, Schema: "public", Table: SignalTableName,
			ColumnValues: []any{table.Namespace, table.Name, scope, markUUID, "T"},
		}
	}
	row := func(id int32) abstract.ChangeItem {
		return abstract.ChangeItem{
			Kind: abstract.InsertKind, Schema: table.Namespace, Table: table.Name,
			ColumnNames: []string{"id"}, ColumnValues: []any{id},
			TableSchema: abstract.NewTableSchema([]abstract.ColSchema{column}),
		}
	}

	var delivered []any
	var completions, stopRequests int
	sink := &mainShardedSink{
		AsyncSink: mocksink.NewMockAsyncSink(func(changes []abstract.ChangeItem) error {
			for _, change := range changes {
				delivered = append(delivered, change.ColumnValues[0])
			}
			return nil
		}),
		ctx:          t.Context(),
		keeperSchema: "public",
		pendingParts: map[string]Part{scope: part},
		partTerminalStatus: func(_ context.Context, _ string, _ Part, terminalUUID string) (bool, bool, error) {
			return terminalUUID == currentUUID, true, nil
		},
		persistCompletion: func(context.Context) error {
			completions++
			return nil
		},
		requestStop: func() { stopRequests++ },
	}

	require.NoError(t, <-sink.AsyncPush([]abstract.ChangeItem{terminal(staleUUID), row(1)}))
	require.Contains(t, sink.pendingParts, scope)
	require.Empty(t, delivered)
	require.Zero(t, completions)
	require.Zero(t, stopRequests)

	require.NoError(t, <-sink.AsyncPush([]abstract.ChangeItem{row(2), terminal(currentUUID), row(3)}))
	require.Empty(t, sink.pendingParts)
	require.Equal(t, []any{int32(3)}, delivered)
	require.Equal(t, 1, completions)
	require.Equal(t, 1, stopRequests)
}
