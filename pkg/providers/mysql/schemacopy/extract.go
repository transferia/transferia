package schemacopy

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/library/go/core/xerrors/multierr"
	"github.com/transferia/transferia/pkg/abstract"
)

type statementID struct {
	Namespace string `db:"Namespace"`
	Name      string `db:"Name"`
}

// QuoteIdentifier escapes one MySQL identifier for schema reads and DDL remapping.
func QuoteIdentifier(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func (id statementID) qualifiedName() string {
	return QuoteIdentifier(id.Namespace) + "." + QuoteIdentifier(id.Name)
}

// TableDDL owns the selected definitions, independent of the source session.
type TableDDL struct {
	tables      []ddlValue
	indexes     []ddlValue
	constraints []ddlValue
	plan        Plan
}

func extractTableDDLs(
	connection *sqlx.DB,
	databases []string,
	objectFilter tableFilter,
	tableFilter tableFilter,
) (result *TableDDL, resultErr error) {
	var tables []statementID
	err := connection.Select(&tables,
		fmt.Sprintf(
			"select table_schema as Namespace, table_name as Name from information_schema.tables where table_schema in %v and table_type != 'VIEW'",
			listToString(databases)))
	if err != nil {
		return nil, xerrors.Errorf("cannot list tables to discover create ddl: %w", err)
	}
	tables = filterTables(objectFilter, tables)
	// SQL mode and SHOW CREATE must come from the same source session.
	ctx := context.Background()
	session, err := connection.Conn(ctx)
	if err != nil {
		return nil, xerrors.Errorf("unable to get table extraction connection: %w", err)
	}
	defer func() {
		if closeErr := session.Close(); closeErr != nil {
			resultErr = multierr.Append(resultErr, xerrors.Errorf("unable to close table extraction connection: %w", closeErr))
		}
	}()
	return readTableDDLs(ctx, session, tables, tableFilter)
}

type tableDDLSession interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

var (
	_ tableDDLSession = (*sql.Conn)(nil)
	_ tableDDLSession = (*sql.Tx)(nil)
)

func readTableDDLs(ctx context.Context, session tableDDLSession, tables []statementID, filter tableFilter) (*TableDDL, error) {
	var sqlMode string
	if err := session.QueryRowContext(ctx, "SELECT @@SESSION.sql_mode").Scan(&sqlMode); err != nil {
		return nil, xerrors.Errorf("unable to read table extraction SQL mode: %w", err)
	}
	parser := newTableDDLParser(sqlMode)
	result := new(TableDDL)
	for _, table := range tables {
		if !filter.includes(abstract.TableID(table)) {
			continue
		}
		var name, ddl string
		if err := session.QueryRowContext(ctx, "SHOW CREATE TABLE "+table.qualifiedName()).Scan(&name, &ddl); err != nil {
			return nil, xerrors.Errorf("unable to get create table DDL for %s.%s: %w", table.Namespace, table.Name, err)
		}
		parsed, err := parser.parseTableDDL(table, ddl)
		if err != nil {
			return nil, xerrors.Errorf("unable to parse create table DDL for %s.%s: %w", table.Namespace, table.Name, err)
		}
		result.tables = append(result.tables, ddlValue{
			statement:          parsed.table,
			fallbackStatements: nil,
			extraStatements:    nil,
			commitTime:         time.Now(),
			schema:             table.Namespace,
			name:               table.Name,
		})
		if len(parsed.indexes) > 0 {
			result.indexes = append(result.indexes, buildIndexDDLValue(table, parsed.indexes))
		}
		for _, constraint := range parsed.constraints {
			result.constraints = append(result.constraints, ddlValue{
				statement:          constraint,
				fallbackStatements: nil,
				extraStatements:    nil,
				commitTime:         time.Now(),
				schema:             table.Namespace,
				name:               table.Name,
			})
		}
	}
	return result, nil
}

type createViewRow struct {
	Name               string `db:"View"`
	DDL                string `db:"Create View"`
	CharacterSetClient string `db:"character_set_client"`
	Collation          string `db:"collation_connection"`
}

func extractViewDDLs(connection *sqlx.DB, databases []string, objectFilter tableFilter) ([]ddlValue, error) {
	var views []statementID
	err := connection.Select(&views,
		fmt.Sprintf(
			"select table_schema as Namespace, table_name as Name from information_schema.tables where table_schema in %v and table_type = 'VIEW'",
			listToString(databases)))
	if err != nil {
		return nil, xerrors.Errorf("unable to select views info: %w", err)
	}
	views = filterTables(objectFilter, views)
	viewDDLs := make([]ddlValue, 0)
	for _, view := range views {
		var output createViewRow
		err := connection.Get(&output, fmt.Sprintf("show create view `%v`.`%v`;", view.Namespace, view.Name))
		if err != nil {
			return nil, xerrors.Errorf("unable to get create view statement: %w", err)
		}
		viewDDL, err := parseViewDDL(output.DDL)
		if err != nil {
			return nil, xerrors.Errorf("unable to parse create view statement: %w", err)
		}
		viewDDLs = append(viewDDLs, ddlValue{
			statement:          viewDDL,
			fallbackStatements: nil,
			extraStatements:    nil,
			commitTime:         time.Now(),
			schema:             view.Namespace,
			name:               view.Name,
		})
	}
	return viewDDLs, nil
}

type routineRow struct {
	Name   string
	Schema string
	Typ    string
}

type createProcedureRow struct {
	Name                string `db:"Procedure"`
	Mode                string `db:"sql_mode"`
	DDL                 string `db:"Create Procedure"`
	CharacterSetClient  string `db:"character_set_client"`
	ConnectionCollation string `db:"collation_connection"`
	DBCollation         string `db:"Database Collation"`
}

type createFunctionRow struct {
	Name                string `db:"Function"`
	Mode                string `db:"sql_mode"`
	DDL                 string `db:"Create Function"`
	CharacterSetClient  string `db:"character_set_client"`
	ConnectionCollation string `db:"collation_connection"`
	DBCollation         string `db:"Database Collation"`
}

const notEnoughProcPermissions = "You don't have enough permissions to get not null 'Create Function'/'Create Procedure' field. See mysql documentation ('SHOW CREATE PROCEDURE Statement') for details. user: %s, %s: %s.%s"

func extractRoutineDDLs(connection *sqlx.DB, databases []string, user string) (result []ddlValue, resultErr error) {
	rows, err := connection.Queryx(
		fmt.Sprintf(
			"select routine_schema, specific_name, routine_type from information_schema.routines where routine_schema in %v",
			listToString(databases)))
	if err != nil {
		return nil, xerrors.Errorf("Unable to list routines for databases %v: %w", databases, err)
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil {
			resultErr = multierr.Append(resultErr, xerrors.Errorf("unable to close routines query rows: %w", closeErr))
		}
	}()
	var routines []routineRow
	for rows.Next() {
		values, err := rows.SliceScan()
		if err != nil {
			return nil, xerrors.Errorf("Unable to scan routines query result: %w", err)
		}
		routine, err := parseRoutineRow(values)
		if err != nil {
			return nil, xerrors.Errorf("Unable to parse routines query result: %w", err)
		}
		routines = append(routines, *routine)
	}
	if err := rows.Err(); err != nil {
		return nil, xerrors.Errorf("unable to iterate routines query result: %w", err)
	}

	routineDDLs := make([]ddlValue, 0)
	for _, routine := range routines {
		var output interface{}
		switch routine.Typ {
		case "PROCEDURE":
			output = new(createProcedureRow)
		case "FUNCTION":
			output = new(createFunctionRow)
		default:
			return nil, xerrors.Errorf("Unknown routine type: %v", routine.Typ)
		}
		err := connection.Get(output, fmt.Sprintf("show create %v `%v`.`%v`;", routine.Typ, routine.Schema, routine.Name))
		if err != nil {
			if strings.Contains(err.Error(), "name \"Create Procedure\": converting NULL to string is unsupported") {
				return nil, xerrors.Errorf(notEnoughProcPermissions, user, routine.Typ, routine.Schema, routine.Name)
			}
			return nil, xerrors.Errorf("unable to get create routine statement: %w", err)
		}
		var routineDDL string
		switch specificOutput := output.(type) {
		case *createProcedureRow:
			routineDDL = specificOutput.DDL
		case *createFunctionRow:
			routineDDL = specificOutput.DDL
		default:
			return nil, xerrors.Errorf("Unknown routine type: %T", output)
		}
		routineDDL, err = parseRoutineDDL(&routine, routineDDL)
		if err != nil {
			return nil, xerrors.Errorf("unable to parse create routine statement: %w", err)
		}
		routineDDLs = append(routineDDLs, ddlValue{
			statement:          routineDDL,
			fallbackStatements: nil,
			extraStatements:    nil,
			commitTime:         time.Now(),
			name:               routine.Name,
			schema:             routine.Schema,
		})
	}
	return routineDDLs, nil
}

type createTriggerRow struct {
	Name                string `db:"Trigger"`
	Mode                string `db:"sql_mode"`
	DDL                 string `db:"SQL Original Statement"`
	CharacterSetClient  string `db:"character_set_client"`
	ConnectionCollation string `db:"collation_connection"`
	DBCollation         string `db:"Database Collation"`
	Created             string `db:"Created"`
}

type triggerRow struct {
	Namespace string
	Name      string
}

func extractTriggerDDLs(connection *sqlx.DB, databases []string) (result []ddlValue, resultErr error) {
	rows, err := connection.Queryx(
		fmt.Sprintf(
			"select trigger_schema, trigger_name from information_schema.triggers where trigger_schema in %v",
			listToString(databases)))
	if err != nil {
		return nil, xerrors.Errorf("unable to select triggers info: %w", err)
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil {
			resultErr = multierr.Append(resultErr, xerrors.Errorf("unable to close triggers query rows: %w", closeErr))
		}
	}()

	var triggers []triggerRow
	for rows.Next() {
		values, err := rows.SliceScan()
		if err != nil {
			return nil, xerrors.Errorf("Unable to scan trigger row: %w", err)
		}
		trigger, err := parseTriggerRow(values)
		if err != nil {
			return nil, xerrors.Errorf("Unable to parse trigger row: %w", err)
		}
		triggers = append(triggers, *trigger)
	}
	if err := rows.Err(); err != nil {
		return nil, xerrors.Errorf("unable to iterate triggers query result: %w", err)
	}
	var triggerDDLs []ddlValue
	for _, trigger := range triggers {
		var output createTriggerRow
		err := connection.Get(&output, fmt.Sprintf("show create trigger `%v`.`%v`;", trigger.Namespace, trigger.Name))
		if err != nil {
			return nil, xerrors.Errorf("unable to get create trigger statement: %w", err)
		}
		triggerDDL, err := parseTriggerDDL(trigger, output.DDL)
		if err != nil {
			return nil, xerrors.Errorf("unable to parse create trigger statement: %w", err)
		}
		triggerDDLs = append(triggerDDLs, ddlValue{
			statement:          triggerDDL,
			fallbackStatements: nil,
			extraStatements:    nil,
			commitTime:         time.Now(),
			name:               trigger.Name,
			schema:             trigger.Namespace,
		})
	}
	return triggerDDLs, nil
}

func filterTables(filter tableFilter, tables []statementID) []statementID {
	var filteredTables []statementID
	for _, table := range tables {
		if filter.includes(abstract.TableID{Namespace: table.Namespace, Name: table.Name}) {
			filteredTables = append(filteredTables, table)
		}
	}
	return filteredTables
}

func listToString(vals []string) string {
	res := "('"
	res += strings.Join(vals, "', '")
	res += "')"
	return res
}
