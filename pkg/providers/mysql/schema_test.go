package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	mysql_schema "github.com/go-mysql-org/go-mysql/schema"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
)

func Test_keyNamesFromConstraints(t *testing.T) {
	t.Run("NoKeysAndConstraints", func(t *testing.T) {
		var testConstraintCols []constraintColumn

		res := keyNamesFromConstraints(testConstraintCols)

		require.Len(t, res, 0)
	})

	t.Run("PrimaryKeys", func(t *testing.T) {
		testConstraintCols := []constraintColumn{
			{
				Col:            abstract.ColSchema{TableSchema: "public", TableName: "test", ColumnName: "id_1"},
				ConstraintName: sql.NullString{String: "PRIMARY", Valid: true},
				Position:       0,
			},
			{
				Col:            abstract.ColSchema{TableSchema: "public", TableName: "test", ColumnName: "id_2"},
				ConstraintName: sql.NullString{String: "PRIMARY", Valid: true},
				Position:       1,
			},
			{
				Col:            abstract.ColSchema{TableSchema: "public", TableName: "test_1", ColumnName: "id"},
				ConstraintName: sql.NullString{String: "PRIMARY", Valid: true},
				Position:       0,
			},
		}

		res := keyNamesFromConstraints(testConstraintCols)

		require.Len(t, res, 2)
		keys, ok := res[abstract.TableID{Namespace: "public", Name: "test"}]
		require.True(t, ok)
		require.Equal(t, []string{"id_1", "id_2"}, keys)
		keys, ok = res[abstract.TableID{Namespace: "public", Name: "test_1"}]
		require.True(t, ok)
		require.Equal(t, []string{"id"}, keys)
	})

	t.Run("UniqueConstraints", func(t *testing.T) {
		testConstraintCols := []constraintColumn{
			{
				Col:            abstract.ColSchema{TableSchema: "public", TableName: "test", ColumnName: "id_1"},
				ConstraintName: sql.NullString{String: "a", Valid: true},
				Position:       0,
			},
			{
				Col:            abstract.ColSchema{TableSchema: "public", TableName: "test", ColumnName: "id_3"},
				ConstraintName: sql.NullString{String: "a", Valid: true},
				Position:       1,
			},
			{
				Col:            abstract.ColSchema{TableSchema: "public", TableName: "test", ColumnName: "id_2"},
				ConstraintName: sql.NullString{String: "b", Valid: true},
				Position:       0,
			},
			{
				Col:            abstract.ColSchema{TableSchema: "public", TableName: "test", ColumnName: "id_4"},
				ConstraintName: sql.NullString{String: "b", Valid: true},
				Position:       1,
			},
			{
				Col:            abstract.ColSchema{TableSchema: "public", TableName: "test", ColumnName: "id_1"},
				ConstraintName: sql.NullString{String: "c", Valid: true},
				Position:       0,
			},
			{
				Col:            abstract.ColSchema{TableSchema: "public", TableName: "test_1", ColumnName: "id"},
				ConstraintName: sql.NullString{String: "a", Valid: true},
				Position:       0,
			},
		}

		res := keyNamesFromConstraints(testConstraintCols)

		require.Len(t, res, 2)
		keys, ok := res[abstract.TableID{Namespace: "public", Name: "test"}]
		require.True(t, ok)
		require.Equal(t, []string{"id_1", "id_2", "id_3", "id_4"}, keys)

		keys, ok = res[abstract.TableID{Namespace: "public", Name: "test_1"}]
		require.True(t, ok)
		require.Equal(t, []string{"id"}, keys)
	})

	t.Run("PrimaryKeysAndUniqueConstraints", func(t *testing.T) {
		testConstraintCols := []constraintColumn{
			{
				Col:            abstract.ColSchema{TableSchema: "public", TableName: "test", ColumnName: "id_1"},
				ConstraintName: sql.NullString{String: "a", Valid: true},
				Position:       0,
			},
			{
				Col:            abstract.ColSchema{TableSchema: "public", TableName: "test", ColumnName: "id_3"},
				ConstraintName: sql.NullString{String: "a", Valid: true},
				Position:       1,
			},
			{
				Col:            abstract.ColSchema{TableSchema: "public", TableName: "test", ColumnName: "id"},
				ConstraintName: sql.NullString{String: "PRIMARY", Valid: true},
				Position:       0,
			},
		}

		res := keyNamesFromConstraints(testConstraintCols)

		require.Len(t, res, 1)
		keys, ok := res[abstract.TableID{Namespace: "public", Name: "test"}]
		require.True(t, ok)
		require.Equal(t, []string{"id"}, keys)
	})
}

func TestStandardTableKeys(t *testing.T) {
	keys := standardTableKeys{useFake: true}
	id := abstract.TableID{Namespace: "db", Name: "t"}
	empty, err := keys.snapshotKey(id, nil)
	require.NoError(t, err)
	require.Empty(t, empty.names)
	require.True(t, empty.allowFake)
	columns := []constraintColumn{
		{Col: abstract.ColSchema{ColumnName: "b"}, ConstraintName: sql.NullString{String: "PRIMARY", Valid: true}, Position: 1},
		{Col: abstract.ColSchema{ColumnName: "a"}, ConstraintName: sql.NullString{String: "PRIMARY", Valid: true}, Position: 2},
		{Col: abstract.ColSchema{ColumnName: "c"}, ConstraintName: sql.NullString{String: "uniq", Valid: true}, Position: 1},
	}
	snapshot, err := keys.snapshotKey(id, columns)
	require.NoError(t, err)
	require.Equal(t, []string{"b", "a"}, snapshot.names)
	require.True(t, snapshot.allowFake)
	binlog, err := keys.binlogKey(id, 2, columns)
	require.NoError(t, err)
	require.Equal(t, snapshot.names, binlog)
	require.False(t, keys.needsConstraints(1))
	fallback, err := keys.binlogKey(id, 0, columns[2:])
	require.NoError(t, err)
	require.Equal(t, []string{"c"}, fallback)
}

func TestLoadSchemaFakeKeyAfterRename(t *testing.T) {
	for _, useFake := range []bool{false, true} {
		t.Run(fmt.Sprintf("useFake=%t", useFake), func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()

			// ALTER renamed id between the columns and constraints queries.
			mock.ExpectQuery("information_schema.columns c").WillReturnRows(
				sqlmock.NewRows([]string{"table_schema", "table_name", "column_name", "column_type", "collation_name"}).
					AddRow("db", "single", "id", "int", nil).
					AddRow("db", "single", "payload", "int", nil))
			mock.ExpectQuery("information_schema.key_column_usage").WillReturnRows(
				sqlmock.NewRows([]string{"table_schema", "table_name", "column_name", "ordinal_position", "constraint_name", "references_table"}).
					AddRow("db", "single", "new_id", 1, "PRIMARY", false))
			mock.ExpectQuery("generation_expression").WillReturnRows(
				sqlmock.NewRows([]string{"table_schema", "table_name", "column_name", "generation_expression"}))

			schema, err := LoadSchema(t.Context(), db, useFake, false, "db")
			require.NoError(t, err)
			require.NoError(t, mock.ExpectationsWereMet())

			single := schema[abstract.TableID{Namespace: "db", Name: "single"}].Columns()
			require.Equal(t, []string{"id", "payload"}, single.ColumnNames())
			for _, column := range single {
				require.Equal(t, useFake, column.PrimaryKey)
				require.Equal(t, useFake, column.FakeKey)
			}
		})
	}
}

func TestGroupConstraintsWithSameName(t *testing.T) {
	unique := constraintColumn{
		Col:            abstract.ColSchema{ColumnName: "id"},
		ConstraintName: sql.NullString{String: "u", Valid: true},
		Position:       1,
	}
	foreign := unique
	foreign.ReferencesTable = true
	other := unique
	other.ConstraintName.String = "other"
	columns := []constraintColumn{unique, other, foreign}

	require.Equal(t, map[string][]string{"u": {"id"}, "other": {"id"}}, groupConstraints(columns))
	require.Equal(t, []constraintColumn{unique, other, foreign}, columns)
}

func TestBinlogKeyWithOverlappingConstraints(t *testing.T) {
	// UNIQUE u(a, b) and FOREIGN KEY u(b) put b at two different positions.
	name := sql.NullString{String: "u", Valid: true}
	columns := []constraintColumn{
		{Col: abstract.ColSchema{ColumnName: "a"}, ConstraintName: name, Position: 1},
		{Col: abstract.ColSchema{ColumnName: "b"}, ConstraintName: name, Position: 1, ReferencesTable: true},
		{Col: abstract.ColSchema{ColumnName: "b"}, ConstraintName: name, Position: 2},
	}
	require.Equal(t, []string{"a", "b", "b"}, groupConstraints(columns)["u"])
	keys := standardTableKeys{}
	binlog, err := keys.binlogKey(abstract.TableID{Namespace: "db", Name: "t"}, 0, columns)
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, binlog)
}

func TestResolveTableKeyInvalidIndex(t *testing.T) {
	// Invalid indices must be rejected before the single-column shortcut or any SQL query.
	canal := &Canal{keys: standardTableKeys{}}
	id := abstract.TableID{Namespace: "db", Name: "t"}
	for _, pk := range [][]int{{-1}, {0, -1}, {0, 2}} {
		t.Run(fmt.Sprint(pk), func(t *testing.T) {
			table := &mysql_schema.Table{
				Columns:   []mysql_schema.TableColumn{{Name: "a"}, {Name: "b"}},
				PKColumns: pk,
			}
			require.ErrorContains(t, canal.resolveTableKey(id, table), "invalid driver primary key column index")
		})
	}
}

func TestReadOrderedPrimaryKey(t *testing.T) {
	dst, db := recipeTarget(t)
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(ctx, "CREATE TABLE ordered_key_test (a INT, b INT, PRIMARY KEY (b, a))")
	require.NoError(t, err)
	defer conn.ExecContext(ctx, "DROP TABLE ordered_key_test")
	id := abstract.TableID{Namespace: dst.Database, Name: "ordered_key_test"}
	grouped, constraints, err := LoadTableConstraints(ctx, conn, id)
	require.NoError(t, err)
	require.Equal(t, []string{"b", "a"}, grouped["PRIMARY"])
	require.Len(t, constraints, 2)
	require.False(t, constraints[0].ReferencesTable)
	schema, err := LoadSchema(ctx, conn, false, false, dst.Database)
	require.NoError(t, err)
	require.Contains(t, schema, id)
	require.Equal(t, "b", schema[id].Columns()[0].ColumnName)

	canal := &Canal{
		keys: standardTableKeys{},
		cfg:  &Config{Addr: fmt.Sprintf("%s:%d", dst.Host, dst.Port), User: dst.User, Password: string(dst.Password)},
	}
	table := &mysql_schema.Table{
		Columns:   []mysql_schema.TableColumn{{Name: "a"}, {Name: "b"}},
		PKColumns: []int{0, 1},
	}
	require.NoError(t, canal.resolveTableKey(id, table))
	require.Equal(t, []int{1, 0}, table.PKColumns)

	for _, ddl := range []string{
		"ALTER TABLE ordered_key_test DROP PRIMARY KEY, ADD PRIMARY KEY (a)",
		"ALTER TABLE ordered_key_test DROP PRIMARY KEY",
	} {
		_, err = conn.ExecContext(ctx, ddl)
		require.NoError(t, err)
		require.NoError(t, canal.resolveTableKey(id, table))
		require.Equal(t, []int{1, 0}, table.PKColumns)
	}
}

func TestLoadTableSchemaOnConnection(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	id := abstract.TableID{Namespace: "shop", Name: "orders"}

	expectColumns := func(name string) {
		mock.ExpectQuery("information_schema.columns").WithArgs(id.Namespace, id.Name).WillReturnRows(
			sqlmock.NewRows([]string{"column_name", "column_type", "generation_expression"}).
				AddRow("a", "bigint", "").AddRow(name, "bigint", "").AddRow("total", "bigint", "a + b")).RowsWillBeClosed()
		mock.ExpectQuery("information_schema.key_column_usage").WithArgs(id.Namespace, id.Name).WillReturnRows(
			sqlmock.NewRows([]string{"table_schema", "table_name", "column_name", "ordinal_position", "constraint_name", "references_table"}).
				AddRow("shop", "orders", "b", 1, "PRIMARY", false).
				AddRow("shop", "orders", "a", 2, "PRIMARY", false)).RowsWillBeClosed()
	}
	expectColumns("b")
	schema, err := loadTableSchema(ctx, conn, id, standardTableKeys{})
	require.NoError(t, err)
	require.Equal(t, []string{"b", "a", "total"}, schema.ColumnNames())
	require.Equal(t, "a + b", schema.Columns()[2].Expression)
	expectColumns("renamed")
	_, err = loadTableSchema(ctx, conn, id, standardTableKeys{})
	require.ErrorContains(t, err, "key columns do not match")
	require.NoError(t, mock.ExpectationsWereMet())
}
