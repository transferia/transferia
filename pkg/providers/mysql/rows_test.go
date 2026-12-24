package mysql

import (
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/schema"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
	decoder "github.com/transferia/transferia/pkg/providers/mysql/unmarshaller/replication"
)

func TestValidate(t *testing.T) {
	event := RowsEvent{}
	event.Data = &replication.RowsEvent{}
	event.Data.Rows = [][]interface{}{}
	event.Data.Rows = append(event.Data.Rows, []interface{}{})
	event.Table = &schema.Table{}
	event.Table.Columns = append(event.Table.Columns, schema.TableColumn{Name: "TestColumn"})
	event.Table.Columns = append(event.Table.Columns, schema.TableColumn{Name: "ColumnTest"})
	err := Validate(&event)
	require.Error(t, err)
}

func TestBinlogRowImages(t *testing.T) {
	event := &RowsEvent{
		Action: UpdateAction,
		Header: &replication.EventHeader{EventSize: 120},
		Table: &schema.Table{
			Schema: "db", Name: "items", PKColumns: []int{1},
			Columns: []schema.TableColumn{{Name: "v", RawType: "int"}, {Name: "id", RawType: "int"}, {Name: "omitted", RawType: "int"}},
		},
		Data: &replication.RowsEvent{
			ColumnCount: 3, ColumnBitmap1: []byte{3}, ColumnBitmap2: []byte{1},
			Rows: [][]any{{3, 42, nil}, {nil, nil, nil}},
		},
	}
	var keys []string
	err := CastRowsToDT(event, time.UTC, func(value any, column *abstract.ColSchema, _ *time.Location) (any, error) {
		if column.PrimaryKey {
			keys = append(keys, column.ColumnName)
		}
		return value, nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"id", "id"}, keys)
	rows := newSchematizedRowsEvent(event, nil, nil)
	items, err := rows.changes(7, 8, "tx")
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.Equal(t, []string{"id", "v"}, items[0].ColumnNames)
	require.Equal(t, []any{42, nil}, items[0].ColumnValues)
	require.Equal(t, []any{42, 3}, items[0].OldKeys.KeyValues)
	require.Equal(t, 1, items[0].Counter)
	event.Data.ColumnBitmap1 = []byte{7}
	event.Data.ColumnBitmap2 = []byte{7}
	event.Data.Rows[1] = []any{5, 43, nil}
	items, err = rows.changes(7, 8, "tx")
	require.NoError(t, err)
	require.Equal(t, []any{43, 5, nil}, items[0].ColumnValues)
	require.Equal(t, []any{42, 3, nil}, items[0].OldKeys.KeyValues)
}

func TestOnRowRejectsMissingRowImages(t *testing.T) {
	sourceStats, _ := newTestSourceStats()
	handler := &binlogHandler{
		logger:           MockLogger{},
		metrics:          sourceStats.BuildRegisteredSourceStats(),
		canal:            &Canal{ctx: t.Context(), master: &masterInfo{}},
		connectionParams: &ConnectionParams{Location: time.UTC},
		requiredCols:     map[string]map[string]bool{"`db`.`items`": {"id": true}},
		decodeValue:      decoder.UnmarshalHomo,
		bufferLimit:      35,
	}
	defer handler.metrics.Close()

	// INSERT INTO items VALUES () with binlog_row_image=MINIMAL and only default values.
	event := &RowsEvent{
		Action: InsertAction,
		Table: &schema.Table{
			Schema: "db", Name: "items", PKColumns: []int{0},
			Columns: []schema.TableColumn{{Name: "id", RawType: "int"}, {Name: "v", RawType: "int"}},
		},
		Header: &replication.EventHeader{EventType: replication.WRITE_ROWS_EVENTv2, EventSize: 35},
		Data:   &replication.RowsEvent{ColumnCount: 2, ColumnBitmap1: []byte{0}},
	}
	err := handler.OnRow(event)
	require.ErrorContains(t, err, "no row images")
	require.ErrorContains(t, err, "binlog_row_image")
	require.True(t, abstract.IsFatal(err))
	require.Empty(t, handler.queue.items)
	require.Zero(t, handler.queue.size)

	// The same insert with a full row image can be buffered.
	event.Header.EventSize = 44
	event.Data.ColumnBitmap1 = []byte{0xff}
	event.Data.Rows = [][]any{{int32(42), int32(1)}}
	require.NoError(t, handler.OnRow(event))
	require.Len(t, handler.queue.items, 1)
	require.Equal(t, event.Header.EventSize, handler.queue.size)
	require.Equal(t, []any{int32(42), int32(1)}, handler.queue.items[0].ColumnValues)
}
