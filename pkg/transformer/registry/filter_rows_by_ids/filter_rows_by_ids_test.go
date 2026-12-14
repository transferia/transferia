package filterrowsbyids

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/transformer/registry/filter"
	yts "go.ytsaurus.tech/yt/go/schema"
)

func TestEmptyTablesSuitable(t *testing.T) {
	allowedIDs := []string{"ID1", "ID2"}
	tf := filter.Tables{IncludeTables: nil, ExcludeTables: nil}
	cf := filter.Columns{IncludeColumns: []string{"column1", "column2"}, ExcludeColumns: nil}

	transformer, err := NewFilterRowsByIDsTransformer(Config{Tables: tf, Columns: cf, AllowedIDs: allowedIDs}, logger.Log)
	require.NoError(t, err)

	table1 := abstract.TableID{Namespace: "db", Name: "table1"}
	table1Schema := abstract.NewTableSchema(abstract.TableColumns{
		abstract.MakeTypedColSchema("column1", yts.TypeString.String(), true),
		abstract.MakeTypedColSchema("column2", yts.TypeString.String(), false),
	})

	require.True(t, transformer.Suitable(table1, table1Schema))
}

func TestEmptyColumnsSuitable(t *testing.T) {
	allowedIDs := []string{"ID1", "ID2"}
	tf := filter.Tables{IncludeTables: []string{"table1"}, ExcludeTables: nil}
	cf := filter.Columns{IncludeColumns: nil, ExcludeColumns: nil}

	transformer, err := NewFilterRowsByIDsTransformer(Config{Tables: tf, Columns: cf, AllowedIDs: allowedIDs}, logger.Log)
	require.NoError(t, err)

	table1 := abstract.TableID{Namespace: "db", Name: "table1"}
	table1Schema := abstract.NewTableSchema(abstract.TableColumns{
		abstract.MakeTypedColSchema("column1", yts.TypeString.String(), true),
		abstract.MakeTypedColSchema("column2", yts.TypeString.String(), false),
	})

	require.True(t, transformer.Suitable(table1, table1Schema))
}

func TestTableNameUnsuitable(t *testing.T) {
	allowedIDs := []string{"ID1", "ID2"}
	tf := filter.Tables{IncludeTables: []string{"table1"}, ExcludeTables: nil}
	cf := filter.Columns{IncludeColumns: nil, ExcludeColumns: nil}

	transformer, err := NewFilterRowsByIDsTransformer(Config{Tables: tf, Columns: cf, AllowedIDs: allowedIDs}, logger.Log)
	require.NoError(t, err)

	table1 := abstract.TableID{Namespace: "db", Name: "table2"}
	table1Schema := abstract.NewTableSchema(abstract.TableColumns{
		abstract.MakeTypedColSchema("column1", yts.TypeString.String(), true),
		abstract.MakeTypedColSchema("column2", yts.TypeString.String(), false),
	})

	require.False(t, transformer.Suitable(table1, table1Schema))
}

func TestColumnNamesUnsuitable(t *testing.T) {
	allowedIDs := []string{"ID1", "ID2"}
	tf := filter.Tables{IncludeTables: nil, ExcludeTables: nil}
	cf := filter.Columns{IncludeColumns: []string{"column1", "column2"}, ExcludeColumns: nil}

	transformer, err := NewFilterRowsByIDsTransformer(Config{Tables: tf, Columns: cf, AllowedIDs: allowedIDs}, logger.Log)
	require.NoError(t, err)

	table1 := abstract.TableID{Namespace: "db", Name: "table2"}
	table1Schema := abstract.NewTableSchema(abstract.TableColumns{
		abstract.MakeTypedColSchema("column3", yts.TypeString.String(), true),
		abstract.MakeTypedColSchema("column4", yts.TypeString.String(), false),
	})

	require.False(t, transformer.Suitable(table1, table1Schema))
}

func TestColumnTypesUnsuitable(t *testing.T) {
	allowedIDs := []string{"ID1", "ID2"}
	tf := filter.Tables{IncludeTables: nil, ExcludeTables: nil}
	cf := filter.Columns{IncludeColumns: []string{"column1", "column2"}, ExcludeColumns: nil}

	transformer, err := NewFilterRowsByIDsTransformer(Config{Tables: tf, Columns: cf, AllowedIDs: allowedIDs}, logger.Log)
	require.NoError(t, err)

	table1 := abstract.TableID{Namespace: "db", Name: "table2"}
	table1Schema := abstract.NewTableSchema(abstract.TableColumns{
		abstract.MakeTypedColSchema("column1", yts.TypeInt64.String(), true),
		abstract.MakeTypedColSchema("column2", yts.TypeDate.String(), false),
	})

	require.False(t, transformer.Suitable(table1, table1Schema))
}

func TestTransformer(t *testing.T) {
	allowedIDs := []string{"ID1", "ID2"}
	tf := filter.Tables{IncludeTables: []string{"db.table1"}, ExcludeTables: nil}
	cf := filter.Columns{IncludeColumns: []string{"column1", "column2"}, ExcludeColumns: nil}

	transformer, err := NewFilterRowsByIDsTransformer(Config{Tables: tf, Columns: cf, AllowedIDs: allowedIDs}, logger.Log)
	require.NoError(t, err)

	table1 := abstract.TableID{Namespace: "db", Name: "table1"}
	table1Schema := abstract.NewTableSchema(abstract.TableColumns{
		abstract.MakeTypedColSchema("column1", yts.TypeString.String(), true),
		abstract.MakeTypedColSchema("column2", yts.TypeBytes.String(), false),
	})

	require.True(t, transformer.Suitable(table1, table1Schema))

	insertID1 := abstract.ChangeItem{
		Kind:         "Insert",
		Schema:       "db",
		Table:        "table1",
		ColumnNames:  []string{"column1", "column2"},
		ColumnValues: []interface{}{"ID1", "VALUE"},
		TableSchema:  table1Schema,
	}
	insertID2 := abstract.ChangeItem{
		Kind:         "Insert",
		Schema:       "db",
		Table:        "table1",
		ColumnNames:  []string{"colunm1", "column2"},
		ColumnValues: []interface{}{"VALUE", "ID2"},
		TableSchema:  table1Schema,
	}
	insertFiltered := abstract.ChangeItem{
		Kind:         "Insert",
		Schema:       "db",
		Table:        "table1",
		ColumnNames:  []string{"colunm1", "column2"},
		ColumnValues: []interface{}{"ID3", "VALUE"},
		TableSchema:  table1Schema,
	}
	updateID1 := abstract.ChangeItem{
		Kind:         "Update",
		Schema:       "db",
		Table:        "table1",
		ColumnNames:  []string{"column1", "column2"},
		ColumnValues: []interface{}{"ID1", "NEW_VALUE"},
		TableSchema:  table1Schema,
	}
	updateID2 := abstract.ChangeItem{
		Kind:         "Update",
		Schema:       "db",
		Table:        "table1",
		ColumnNames:  []string{"column1", "column2"},
		ColumnValues: []interface{}{"NEW_VALUE", "ID2"},
		TableSchema:  table1Schema,
	}
	updateFiltered := abstract.ChangeItem{
		Kind:         "Update",
		Schema:       "db",
		Table:        "table1",
		ColumnNames:  []string{"column1", "column2"},
		ColumnValues: []interface{}{"ID3", "NEW_VALUE"},
		TableSchema:  table1Schema,
	}
	changeItems := []abstract.ChangeItem{insertID1, insertID2, insertFiltered, updateID1, updateID2, updateFiltered}
	transformed := []abstract.ChangeItem{insertID1, insertID2, updateID1, updateID2}
	expected := abstract.TransformerResult{Transformed: transformed, Errors: []abstract.TransformerError{}}

	require.Equal(t, expected, transformer.Apply(changeItems))
}

func TestSnapshotMarkersSurviveWhenAllRowsAreFiltered(t *testing.T) {
	tr, err := NewFilterRowsByIDsTransformer(Config{AllowedIDs: []string{"keep"}}, logger.Log)
	require.NoError(t, err)
	schema := abstract.NewTableSchema([]abstract.ColSchema{abstract.MakeTypedColSchema("id", yts.TypeString.String(), true)})
	begin := abstract.ChangeItem{Kind: abstract.InitTableLoad, Table: "orders", PartID: "1", TableSchema: schema}
	row := begin
	row.Kind = abstract.InsertKind
	row.ColumnNames = []string{"id"}
	row.ColumnValues = []any{"discard"}
	end := begin
	end.Kind = abstract.DoneTableLoad
	require.True(t, tr.Suitable(begin.TableID(), schema))
	truncate := begin
	truncate.Kind = abstract.TruncateTableKind
	input := []abstract.ChangeItem{begin, row, end, truncate}
	result := tr.Apply(input)
	require.Empty(t, result.Errors)
	require.Equal(t, []abstract.ChangeItem{begin, end}, result.Transformed)
}

func TestPrefixes(t *testing.T) {
	allowedIDs := []string{"ID1", "ID2_", "ID_too_long_prefix"}
	tf := filter.Tables{IncludeTables: []string{"db.table1"}, ExcludeTables: nil}
	cf := filter.Columns{IncludeColumns: []string{"column1", "column2"}, ExcludeColumns: nil}

	transformer, err := NewFilterRowsByIDsTransformer(Config{Tables: tf, Columns: cf, AllowedIDs: allowedIDs}, logger.Log)
	require.NoError(t, err)

	table1 := abstract.TableID{Namespace: "db", Name: "table1"}
	table1Schema := abstract.NewTableSchema(abstract.TableColumns{
		abstract.MakeTypedColSchema("column1", yts.TypeString.String(), true),
		abstract.MakeTypedColSchema("column2", yts.TypeBytes.String(), false),
	})

	require.True(t, transformer.Suitable(table1, table1Schema))

	insertID1 := abstract.ChangeItem{
		Kind:         "Insert",
		Schema:       "db",
		Table:        "table1",
		ColumnNames:  []string{"column1", "column2"},
		ColumnValues: []interface{}{"ID1_suffix", "VALUE"},
		TableSchema:  table1Schema,
	}
	insertID2 := abstract.ChangeItem{
		Kind:         "Insert",
		Schema:       "db",
		Table:        "table1",
		ColumnNames:  []string{"colunm1", "column2"},
		ColumnValues: []interface{}{"VALUE", "ID2_suffix"},
		TableSchema:  table1Schema,
	}
	insertFiltered := abstract.ChangeItem{
		Kind:         "Insert",
		Schema:       "db",
		Table:        "table1",
		ColumnNames:  []string{"colunm1", "column2"},
		ColumnValues: []interface{}{"ID3_suffix", "VALUE"},
		TableSchema:  table1Schema,
	}
	updateID1 := abstract.ChangeItem{
		Kind:         "Update",
		Schema:       "db",
		Table:        "table1",
		ColumnNames:  []string{"column1", "column2"},
		ColumnValues: []interface{}{"ID1_suffix", "NEW_VALUE"},
		TableSchema:  table1Schema,
	}
	updateID2 := abstract.ChangeItem{
		Kind:         "Update",
		Schema:       "db",
		Table:        "table1",
		ColumnNames:  []string{"column1", "column2"},
		ColumnValues: []interface{}{"NEW_VALUE", "ID2_suffix"},
		TableSchema:  table1Schema,
	}
	updateFiltered := abstract.ChangeItem{
		Kind:         "Update",
		Schema:       "db",
		Table:        "table1",
		ColumnNames:  []string{"column1", "column2"},
		ColumnValues: []interface{}{"ID3_suffix", "NEW_VALUE"},
		TableSchema:  table1Schema,
	}
	changeItems := []abstract.ChangeItem{insertID1, insertID2, insertFiltered, updateID1, updateID2, updateFiltered}
	transformed := []abstract.ChangeItem{insertID1, insertID2, updateID1, updateID2}
	expected := abstract.TransformerResult{Transformed: transformed, Errors: []abstract.TransformerError{}}

	require.Equal(t, expected, transformer.Apply(changeItems))
}
