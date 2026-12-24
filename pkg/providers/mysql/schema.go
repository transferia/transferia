package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"sort"

	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"go.ytsaurus.tech/library/go/core/log"
)

const (
	columnList = `
		select
			c.table_schema,
			c.table_name,
			c.column_name,
			c.column_type,
			c.collation_name
		from information_schema.columns c
		inner join information_schema.tables t
			on c.table_schema = t.table_schema
			and c.table_name = t.table_name
			and t.table_type in %s
			%s
		where c.table_schema not in ('sys', 'mysql', 'information_schema', 'performance_schema')
		order by c.table_name, c.column_name;
	`

	baseTablesOnly     = "('BASE TABLE')"
	baseTablesAndViews = "('BASE TABLE', 'VIEW')"

	constraintList = `
		select distinct
			table_schema,
			table_name,
			column_name,
			ordinal_position,
			constraint_name,
			referenced_table_name is not null
		from
			information_schema.key_column_usage
		where
			table_schema not in ('sys', 'mysql', 'information_schema', 'performance_schema')
			and table_name in (
				select table_name from information_schema.tables
				where table_schema not in ('sys', 'mysql', 'information_schema', 'performance_schema')
				and table_type in ('BASE TABLE', 'VIEW')
				%s
			)
		order by
			table_schema,
			table_name,
			CONSTRAINT_NAME = 'PRIMARY' desc, -- Look at PRIMARY constraint than anything with ord_position
			ordinal_position
		;

	`

	tableConstraintList = `
                select distinct
                        table_schema,
                        table_name,
                        column_name,
                        ordinal_position,
                        constraint_name,
                        referenced_table_name is not null
                from
                        information_schema.key_column_usage
                where
                        table_schema = ?
                        and table_name = ?
                order by
                        table_schema,
                        table_name,
                        CONSTRAINT_NAME = 'PRIMARY' desc, -- Look at PRIMARY constraint than anything with ord_position
                        ordinal_position
                ;

        `

	expressionList = `
		select distinct
			table_schema,
			table_name,
			column_name,
			generation_expression
		from
			information_schema.columns
		where
			table_schema not in ('sys', 'mysql', 'information_schema', 'performance_schema')
			and table_name in (
				select table_name from information_schema.tables
				where table_schema not in ('sys', 'mysql', 'information_schema', 'performance_schema')
				and table_type in ('BASE TABLE', 'VIEW')
				%s
			)
			and generation_expression is not null and generation_expression != ''
		;
`
)

type queryExecutor interface {
	QueryContext(ctx context.Context, sql string, args ...interface{}) (*sql.Rows, error)
}

type constraintColumn struct {
	Col             abstract.ColSchema
	ConstraintName  sql.NullString
	Position        int
	ReferencesTable bool
}

func LoadSchema(
	ctx context.Context, tx queryExecutor, useFakePrimaryKey bool, includeViews bool, database string,
) (abstract.DBSchema, error) {
	return loadSchemaWithKeys(ctx, tx, standardTableKeys{useFake: useFakePrimaryKey}, includeViews, database)
}

func loadSchemaWithKeys(ctx context.Context, tx queryExecutor, keys tableKeyPolicy, includeViews bool, database string) (abstract.DBSchema, error) {
	includeViewsSQL := baseTablesAndViews
	if !includeViews {
		includeViewsSQL = baseTablesOnly
	}
	query := fmt.Sprintf(columnList, includeViewsSQL, "")
	if database != "" {
		query = fmt.Sprintf(columnList, includeViewsSQL, fmt.Sprintf("and c.table_schema = '%s'", database))
	}
	rows, err := tx.QueryContext(ctx, query)
	if err != nil {
		msg := "unable to select column list"
		logger.Log.Error(msg, log.Error(err))
		return nil, xerrors.Errorf("%v: %w", msg, err)
	}
	tableCols := make(map[abstract.TableID]abstract.TableColumns)
	for rows.Next() {
		var col abstract.ColSchema
		var colTyp string
		var collation sql.NullString
		err := rows.Scan(
			&col.TableSchema,
			&col.TableName,
			&col.ColumnName,
			&colTyp,
			&collation,
		)
		if err != nil {
			msg := "unable to scan value from column list"
			logger.Log.Error(msg, log.Error(err))
			return nil, xerrors.Errorf("%v: %w", msg, err)
		}
		col.DataType = TypeToYt(colTyp).String()
		col.OriginalType = "mysql:" + colTyp
		if _, ok := tableCols[col.TableID()]; !ok {
			tableCols[col.TableID()] = make([]abstract.ColSchema, 0)
		}
		tableCols[col.TableID()] = append(tableCols[col.TableID()], col)
	}
	if err := rows.Err(); err != nil {
		return nil, xerrors.Errorf("unable to read columns: %w", err)
	}
	byTable := make(map[abstract.TableID][]constraintColumn)
	query = fmt.Sprintf(constraintList, "")
	if database != "" {
		query = fmt.Sprintf(constraintList, fmt.Sprintf("and table_schema = '%s'", database))
	}
	keyRows, err := tx.QueryContext(ctx, query)
	if err != nil {
		msg := "unable to select constraints"
		logger.Log.Error(msg, log.Error(err))
		return nil, xerrors.Errorf("%v: %w", msg, err)
	}

	defer keyRows.Close()
	var constraintCols []constraintColumn
	for keyRows.Next() {
		var constraintCol constraintColumn
		if err := keyRows.Scan(
			&constraintCol.Col.TableSchema,
			&constraintCol.Col.TableName,
			&constraintCol.Col.ColumnName,
			&constraintCol.Position,
			&constraintCol.ConstraintName,
			&constraintCol.ReferencesTable,
		); err != nil {
			msg := "unable to scan constraint list"
			logger.Log.Error(msg, log.Error(err))
			return nil, xerrors.Errorf("%v: %w", msg, err)
		}

		id := constraintCol.Col.TableID()
		byTable[id] = append(byTable[id], constraintCol)
		constraintCols = append(constraintCols, constraintCol)
	}
	if err := keyRows.Err(); err != nil {
		return nil, xerrors.Errorf("unable to read constraints: %w", err)
	}

	newWayInferredTableKeys := keyNamesFromConstraints(constraintCols)
	for tID, currSchema := range tableCols {
		key, err := keys.snapshotKey(tID, byTable[tID])
		if err != nil {
			return nil, xerrors.Errorf("cannot select key for %v: %w", tID, err)
		}
		uniqueKeys := key.names
		tableSchema := makeTableSchema(currSchema, uniqueKeys)

		newWayInferredKeys := newWayInferredTableKeys[tID]
		if slices.Compare(uniqueKeys, newWayInferredKeys) != 0 {
			logger.Log.Info("DEBUG TM-9031 SNAPSHOT: new inferred key columns differs from current cols",
				log.String("table", tID.String()), log.Strings("old_keys", uniqueKeys), log.Strings("new_keys", newWayInferredKeys))
		}

		// A concurrent ALTER can leave none of the key names in the loaded columns.
		if key.allowFake && !tableSchema.HasPrimaryKey() {
			for i := range tableSchema {
				tableSchema[i].PrimaryKey = true
				tableSchema[i].FakeKey = true
			}
		}
		tableCols[tID] = tableSchema
	}
	dbSchema := make(abstract.DBSchema)
	for tableID, columns := range enrichExpressions(ctx, tx, tableCols, database) {
		dbSchema[tableID] = abstract.NewTableSchema(columns)
	}
	return dbSchema, nil
}

func LoadTableConstraints(
	ctx context.Context, tx queryExecutor, table abstract.TableID,
) (map[string][]string, []constraintColumn, error) {
	columns, err := loadConstraintColumns(ctx, tx, table)
	if err != nil {
		return nil, nil, err
	}
	return groupConstraints(columns), columns, nil
}

func loadConstraintColumns(ctx context.Context, tx queryExecutor, table abstract.TableID) ([]constraintColumn, error) {
	cRows, err := tx.QueryContext(ctx, tableConstraintList, table.Namespace, table.Name)
	if err != nil {
		errMsg := fmt.Sprintf("cannot fetch constraints for table %v.%v", table.Namespace, table.Name)
		logger.Log.Errorf("%v: %v", errMsg, err)
		return nil, xerrors.Errorf("%v: %w", errMsg, err)
	}

	defer cRows.Close()
	var constraintCols []constraintColumn
	for cRows.Next() {
		var constraintCol constraintColumn
		if err := cRows.Scan(
			&constraintCol.Col.TableSchema,
			&constraintCol.Col.TableName,
			&constraintCol.Col.ColumnName,
			&constraintCol.Position,
			&constraintCol.ConstraintName,
			&constraintCol.ReferencesTable,
		); err != nil {
			errMsg := fmt.Sprintf("unable to scan constraint list for table %v.%v", table.Namespace, table.Name)
			logger.Log.Errorf("%v: %v", errMsg, err)
			return nil, xerrors.Errorf("%v: %w", errMsg, err)
		}

		constraintCols = append(constraintCols, constraintCol)
	}

	if err := cRows.Err(); err != nil {
		return nil, xerrors.Errorf("unable to read constraints for %v: %w", table, err)
	}
	return constraintCols, nil
}

func enrichExpressions(
	ctx context.Context, tx queryExecutor, schema map[abstract.TableID]abstract.TableColumns, database string,
) map[abstract.TableID]abstract.TableColumns {
	query := fmt.Sprintf(expressionList, "")
	if database != "" {
		query = fmt.Sprintf(expressionList, fmt.Sprintf("and table_schema = '%s'", database))
	}
	rows, err := tx.QueryContext(ctx, query)
	if err != nil {
		logger.Log.Warnf("Unable to enrich expressions: %v", err)
		return schema
	}

	for rows.Next() {
		var col abstract.ColSchema
		var expr sql.NullString
		err := rows.Scan(
			&col.TableSchema,
			&col.TableName,
			&col.ColumnName,
			&expr)
		if err != nil {
			logger.Log.Warnf("Unable to enrich expressions: %v", err)
			return schema
		}
		if expr.Valid && expr.String != "" {
			for i := range schema[col.TableID()] {
				if schema[col.TableID()][i].ColumnName == col.ColumnName {
					schema[col.TableID()][i].Expression = expr.String
				}
			}
		}
	}
	return schema
}

func keyNamesFromConstraints(constraintCols []constraintColumn) map[abstract.TableID][]string {
	primaryKeys := make(map[abstract.TableID][]string)
	uniqueConstraintKeys := make(map[abstract.TableID][]string)

	sort.Slice(constraintCols, func(i, j int) bool {
		if constraintCols[i].Col.TableSchema != constraintCols[j].Col.TableSchema {
			return constraintCols[i].Col.TableSchema < constraintCols[j].Col.TableSchema
		}
		if constraintCols[i].Col.TableName != constraintCols[j].Col.TableName {
			return constraintCols[i].Col.TableName < constraintCols[j].Col.TableName
		}
		if constraintCols[i].Position != constraintCols[j].Position {
			return constraintCols[i].Position < constraintCols[j].Position
		}
		return constraintCols[i].ConstraintName.String < constraintCols[j].ConstraintName.String
	})

	for _, constraintCol := range constraintCols {
		col := constraintCol.Col
		if constraintCol.ConstraintName.Valid && constraintCol.ConstraintName.String == "PRIMARY" {
			primaryKeys[col.TableID()] = append(primaryKeys[col.TableID()], col.ColumnName)
		} else {
			uniqueConstraintKeys[col.TableID()] = append(uniqueConstraintKeys[col.TableID()], col.ColumnName)
		}
	}

	tableKeys := make(map[abstract.TableID][]string)
	for tableID, keys := range primaryKeys {
		tableKeys[tableID] = uniq(keys)
	}
	for tableID, keys := range uniqueConstraintKeys {
		if len(tableKeys[tableID]) == 0 {
			tableKeys[tableID] = uniq(keys)
		}
	}

	return tableKeys
}

func uniq(items []string) []string {
	h := map[string]bool{}
	var res []string
	for _, item := range items {
		if !h[item] {
			h[item] = true
			res = append(res, item)
		}
	}
	return res
}

func makeTableSchema(schemas []abstract.ColSchema, pkeys []string) abstract.TableColumns {
	pkeyMap := map[string]int{}
	for keySeqNumber, k := range pkeys {
		pkeyMap[k] = keySeqNumber
	}

	result := make(abstract.TableColumns, len(schemas))
	for i := range schemas {
		result[i] = schemas[i]
		_, result[i].PrimaryKey = pkeyMap[result[i].ColumnName]
	}
	sort.SliceStable(result, func(i, j int) bool { return result[i].PrimaryKey && !result[j].PrimaryKey })
	sort.SliceStable(result[:len(pkeys)], func(i, j int) bool { return pkeyMap[result[i].ColumnName] < pkeyMap[result[j].ColumnName] })

	return result
}
