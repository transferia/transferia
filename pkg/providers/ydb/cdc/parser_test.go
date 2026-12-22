package cdc

import (
	"context"
	"encoding/json"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/parsers"
	"github.com/ydb-platform/ydb-go-sdk/v3/table/options"
	"github.com/ydb-platform/ydb-go-sdk/v3/table/types"
)

type tableDescriberMock struct {
	describe func(ctx context.Context, path string) (*options.Description, error)
}

var _ TableDescriber = (*tableDescriberMock)(nil)

func (m *tableDescriberMock) DescribeTable(ctx context.Context, path string, _ ...options.DescribeTableOption) (*options.Description, error) {
	return m.describe(ctx, path)
}

func TestParserParse(t *testing.T) {
	var loadedTablePaths []string
	describer := &tableDescriberMock{describe: func(_ context.Context, tablePath string) (*options.Description, error) {
		loadedTablePaths = append(loadedTablePaths, tablePath)
		return &options.Description{
			Columns: []options.Column{
				{Name: "id", Type: types.TypeUint64},
				{Name: "val", Type: types.TypeInt64},
			},
			PrimaryKey: []string{"id"},
		}, nil
	}}
	parser, err := NewParser(context.Background(), describer, "/local", "feed", []string{"dir/table", "other"})
	require.NoError(t, err)

	writeTime := time.Unix(123, 0)
	batches := []parsers.MessageBatch{
		{Topic: "/local/dir/table/feed", Partition: 3, Messages: []parsers.Message{
			{Value: []byte(`{"key":[1],"update":{"val":2}}`), WriteTime: writeTime, Offset: 42},
			{Value: []byte(`{"key":[2],"update":{"val":3}}`), WriteTime: writeTime, Offset: 43},
		}},
		{},
		{Topic: "other/feed", Partition: 5, Messages: []parsers.Message{
			{Value: []byte(`{"key":[3],"update":{"val":4}}`), WriteTime: writeTime, Offset: 7},
		}},
	}
	require.Equal(t, []string{"/local/dir/table", "/local/other"}, loadedTablePaths)
	items, err := parser.Parse(context.Background(), batches, false)
	require.NoError(t, err)
	require.Len(t, items, 3)
	require.Len(t, loadedTablePaths, 2)
	item := items[0]
	require.Equal(t, "dir/table", item.Table)
	require.Equal(t, uint64(writeTime.UnixNano()), item.CommitTime)
	require.Equal(t, uint64(43), items[1].LSN)
	require.Equal(t, "other", items[2].Table)
	require.Equal(t, "5", items[2].PartID)
	require.Equal(t, uint64(7), items[2].LSN)
	require.Equal(t, uint64(42), item.LSN)
	require.Equal(t, "3", item.PartID)
	require.Equal(t, []string{"id", "val"}, item.ColumnNames)
	require.Equal(t, []interface{}{uint64(1), int64(2)}, item.ColumnValues)

	batches[2].Messages = []parsers.Message{{Value: []byte("{"), Offset: 7}}
	items, err = parser.Parse(context.Background(), batches, false)
	require.ErrorContains(t, err, "unable to deserialize json")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Nil(t, items)
}

func TestParserErrors(t *testing.T) {
	t.Run("SchemaPreloadFailure", func(t *testing.T) {
		describer := &tableDescriberMock{describe: func(_ context.Context, _ string) (*options.Description, error) {
			return nil, xerrors.New("schema unavailable")
		}}

		_, err := NewParser(context.Background(), describer, "/local", "feed", []string{"table"})
		require.ErrorContains(t, err, "schema unavailable")
	})

	t.Run("InvalidEvent", func(t *testing.T) {
		describer := &tableDescriberMock{describe: func(_ context.Context, _ string) (*options.Description, error) {
			return &options.Description{}, nil
		}}
		parser, err := NewParser(context.Background(), describer, "/local", "feed", []string{"table"})
		require.NoError(t, err)

		_, err = parser.Parse(context.Background(), []parsers.MessageBatch{{
			Topic:    "/local/table/feed",
			Messages: []parsers.Message{{Value: []byte(`{"ts":[987654321098765432109]}`)}},
		}}, false)
		var typeErr *json.UnmarshalTypeError
		require.ErrorAs(t, err, &typeErr)
	})

	t.Run("SchemaLoadFailure", func(t *testing.T) {
		loads := 0
		describer := &tableDescriberMock{describe: func(_ context.Context, _ string) (*options.Description, error) {
			loads++
			if loads == 1 {
				return &options.Description{}, nil
			}
			return nil, xerrors.New("schema unavailable")
		}}
		parser, err := NewParser(context.Background(), describer, "/local", "feed", []string{"table"})
		require.NoError(t, err)

		_, err = parser.Parse(context.Background(), []parsers.MessageBatch{{
			Topic:    "/local/table/feed",
			Messages: []parsers.Message{{Value: []byte(`{"key":[987654],"update":{"val":2}}`)}},
		}}, false)
		require.ErrorContains(t, err, "schema unavailable")
		require.NotContains(t, err.Error(), "987654")
	})
}

func TestMakeTablePath(t *testing.T) {
	require.Equal(t, "a/b", makeTablePathFromTopicPath("/local/a/b/dtt", "dtt", "local"))
	require.Equal(t, "a/b", makeTablePathFromTopicPath("/local/a/b/dtt", "dtt", "/local/"))
	require.Equal(t, "a/b", makeTablePathFromTopicPath("/a/b/dtt", "dtt", "/"))
	require.Equal(t, "a/b", makeTablePathFromTopicPath("a/b/dtt", "dtt", "/local"))
	require.Equal(t, "cashbacks", makeTablePathFromTopicPath("/ru-central1/b1gnusj8glj8pkr3ru0e/etn01jlrd2bfp06votrk/cashbacks/dtt", "dtt", "/ru-central1/b1gnusj8glj8pkr3ru0e/etn01jlrd2bfp06votrk"))
}

func TestParserRejectsUnknownTables(t *testing.T) {
	for _, tc := range []struct {
		topic  string
		tables []string
	}{
		{"/local/orders/feed", nil},
		{"/local/invoices/feed", []string{"orders"}},
		{"invoices/feed", []string{"orders"}},
	} {
		t.Run(tc.topic, func(t *testing.T) {
			loads := 0
			describer := &tableDescriberMock{describe: func(_ context.Context, _ string) (*options.Description, error) {
				loads++
				return &options.Description{}, nil
			}}
			parser, err := NewParser(context.Background(), describer, "/local", "feed", tc.tables)
			require.NoError(t, err)
			items, err := parser.Parse(context.Background(), []parsers.MessageBatch{{
				Topic:    tc.topic,
				Messages: []parsers.Message{{Value: []byte(`{"update":{"val":2}}`)}},
			}}, false)
			require.ErrorContains(t, err, "unknown table path")
			require.Nil(t, items)
			require.Equal(t, len(tc.tables), loads)
		})
	}
}
