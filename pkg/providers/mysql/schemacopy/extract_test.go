package schemacopy

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	mysql_driver "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
)

func TestExtractDDLs(t *testing.T) {
	fixture := newExtractFixture(t)

	t.Run("table indexes and constraints", func(t *testing.T) {
		objects, err := extractTableDDLs(
			fixture.connection,
			[]string{fixture.database},
			filterExtractObject(fixture.database, extractChildTable),
			nil,
		)
		require.NoError(t, err)
		require.Len(t, objects.tables, 1)
		require.Len(t, objects.indexes, 1)
		require.Len(t, objects.constraints, 1)

		tableDDL := objects.tables[0]
		require.Equal(t, fixture.database, tableDDL.schema)
		require.Equal(t, extractChildTable, tableDDL.name)
		require.Contains(t, tableDDL.statement, "CREATE TABLE IF NOT EXISTS `"+extractChildTable+"`")
		require.Contains(t, tableDDL.statement, "UNIQUE KEY `uq_external_id`")
		require.NotContains(t, tableDDL.statement, "KEY `idx_parent`")
		require.NotContains(t, tableDDL.statement, "KEY `idx_payload`")
		require.NotContains(t, tableDDL.statement, "CONSTRAINT `fk_parent`")

		indexDDL := objects.indexes[0]
		require.Contains(t, indexDDL.statement, "ALTER TABLE "+qualifiedTestName(fixture.database, extractChildTable))
		require.Contains(t, indexDDL.statement, "ADD KEY `idx_parent`")
		require.Contains(t, indexDDL.statement, "ADD KEY `idx_payload`")
		require.Len(t, indexDDL.fallbackStatements, 2)

		constraintDDL := objects.constraints[0]
		require.Contains(t, constraintDDL.statement, "ALTER TABLE "+qualifiedTestName(fixture.database, extractChildTable))
		require.Contains(t, constraintDDL.statement, "ADD CONSTRAINT `fk_parent` FOREIGN KEY")
		require.Contains(t, constraintDDL.statement, "REFERENCES")
		require.Contains(t, constraintDDL.statement, "`"+extractParentTable+"`")
	})

	t.Run("view", func(t *testing.T) {
		ddls, err := extractViewDDLs(
			fixture.connection,
			[]string{fixture.database},
			filterExtractObject(fixture.database, extractView),
		)
		require.NoError(t, err)
		require.Len(t, ddls, 1)
		require.Contains(t, ddls[0].statement, "CREATE OR REPLACE")
		require.Contains(t, ddls[0].statement, "`"+extractView+"`")
		require.NotContains(t, strings.ToUpper(ddls[0].statement), " DEFINER")
	})

	t.Run("routine", func(t *testing.T) {
		ddls, err := extractRoutineDDLs(fixture.connection, []string{fixture.database}, fixture.user)
		require.NoError(t, err)
		ddl := findExtractedDDL(t, ddls, extractProcedure)
		require.Contains(t, ddl.statement, "drop PROCEDURE if exists `"+extractProcedure+"`")
		require.Contains(t, ddl.statement, "CREATE PROCEDURE")
		require.NotContains(t, strings.ToUpper(ddl.statement), " DEFINER")
	})

	t.Run("trigger", func(t *testing.T) {
		ddls, err := extractTriggerDDLs(fixture.connection, []string{fixture.database})
		require.NoError(t, err)
		ddl := findExtractedDDL(t, ddls, extractTrigger)
		require.Contains(t, ddl.statement, "drop trigger if exists `"+extractTrigger+"`")
		require.Contains(t, ddl.statement, "CREATE TRIGGER")
		require.Contains(t, ddl.statement, "from-trigger")
		require.NotContains(t, strings.ToUpper(ddl.statement), " DEFINER")
	})
}

func TestReadTableDDLInTx(t *testing.T) {
	fixture := newExtractFixture(t)
	db := fixture.connection
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()

	child := qualifiedTestName(fixture.database, extractChildTable)
	_, err = tx.ExecContext(ctx, "SET SESSION sql_mode = 'ANSI_QUOTES'")
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "SELECT id FROM "+child+" LIMIT 0")
	require.NoError(t, err)
	tables := []abstract.TableID{{Namespace: fixture.database, Name: extractChildTable}}
	waits := db.Stats().WaitCount
	ddl, err := ReadTableDDLInTx(ctx, tx, tables, Plan{Tables: true, IndexesAndForeignKeys: true})
	require.NoError(t, err)
	require.Equal(t, waits, db.Stats().WaitCount)
	require.Len(t, ddl.tables, 1)
	require.Equal(t, extractChildTable, ddl.tables[0].name)
	require.Contains(t, ddl.tables[0].statement, `"payload"`)

	var name, original string
	require.NoError(t, tx.QueryRowContext(ctx, "SHOW CREATE TABLE "+child).Scan(&name, &original))
	require.NoError(t, tx.Commit())

	// Applying the captured schema must still work when the source table is gone.
	_, err = db.ExecContext(ctx, "DROP TABLE "+child)
	require.NoError(t, err)
	push := func(items []abstract.ChangeItem) error {
		for _, item := range items {
			if _, err := db.ExecContext(ctx, item.ColumnValues[0].(string)); err != nil {
				return err
			}
		}
		return nil
	}
	require.NoError(t, ddl.Apply([]abstract.Pusher{push}))
	var restored string
	require.NoError(t, db.QueryRowContext(ctx, "SHOW CREATE TABLE "+child).Scan(&name, &restored))
	require.Equal(t, original, restored)
}

func TestReadTableDDLInTxSelection(t *testing.T) {
	fixture := newExtractFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	tx, err := fixture.connection.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()

	tables := []abstract.TableID{{Namespace: fixture.database, Name: extractChildTable}}
	ddl, err := ReadTableDDLInTx(ctx, tx, tables, Plan{IndexesAndForeignKeys: true})
	require.NoError(t, err)
	require.Empty(t, ddl.tables)
	require.Len(t, ddl.indexes, 1)
	require.Len(t, ddl.constraints, 1)
	require.ErrorContains(t, Copy(Request{Plan: Plan{Tables: true}, CapturedTables: ddl}), "table definitions were not captured")

	empty, err := ReadTableDDLInTx(ctx, tx, nil, Plan{Tables: true})
	require.NoError(t, err)
	require.NoError(t, Copy(Request{Plan: Plan{Tables: true}, CapturedTables: empty}))

	missing := []abstract.TableID{{Namespace: fixture.database, Name: "schemacopy_missing_table"}}
	empty, err = ReadTableDDLInTx(ctx, tx, missing, Plan{})
	require.NoError(t, err)
	require.NoError(t, empty.Apply(nil))
	_, err = ReadTableDDLInTx(ctx, tx, missing, Plan{Tables: true})
	var mysqlErr *mysql_driver.MySQLError
	require.ErrorAs(t, err, &mysqlErr)
	require.Equal(t, tableOrViewNotExistsErrorCode, mysqlErr.Number)

	canceled, stop := context.WithCancel(ctx)
	stop()
	_, err = ReadTableDDLInTx(canceled, tx, tables, Plan{Tables: true})
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, tx.Rollback())
}

func TestCopyWithCapturedTables(t *testing.T) {
	fixture := newExtractFixture(t)
	tx, err := fixture.connection.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	plan := Plan{Tables: true, IndexesAndForeignKeys: true, Views: true, Routines: true, Triggers: true}
	tables := []abstract.TableID{{Namespace: fixture.database, Name: extractChildTable}}
	captured, err := ReadTableDDLInTx(t.Context(), tx, tables, plan)
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	_, err = fixture.connection.Exec("ALTER TABLE " + qualifiedTestName(fixture.database, extractChildTable) + " ADD later INT")
	require.NoError(t, err)
	var statements []string
	push := func(items []abstract.ChangeItem) error {
		for _, item := range items {
			switch item.Table {
			case extractProcedure, extractChildTable, extractView, extractTrigger:
				statements = append(statements, item.ColumnValues[0].(string))
			}
		}
		return nil
	}
	err = Copy(Request{
		Connection:     fixture.connection,
		Databases:      []string{fixture.database},
		RoutineUser:    fixture.user,
		ObjectFilter:   filterExtractObject(fixture.database, extractView),
		Plan:           plan,
		Pushers:        []abstract.Pusher{push},
		CapturedTables: captured,
	})
	require.NoError(t, err)
	require.Len(t, statements, 6)
	require.Contains(t, statements[0], "CREATE PROCEDURE")
	require.Contains(t, statements[1], "CREATE TABLE")
	require.NotContains(t, statements[1], "later")
	require.Contains(t, statements[2], "ADD KEY")
	require.Contains(t, statements[3], "ADD CONSTRAINT")
	require.Contains(t, statements[4], "CREATE OR REPLACE")
	require.Contains(t, statements[5], "CREATE TRIGGER")
}

func TestExtractTableDDLsSQLMode(t *testing.T) {
	for _, mode := range []string{"", "NO_BACKSLASH_ESCAPES", "ANSI_QUOTES", "ANSI_QUOTES,NO_BACKSLASH_ESCAPES"} {
		t.Run(mode, func(t *testing.T) {
			fixture := newExtractFixture(t)
			connection := fixture.connection
			connection.SetMaxOpenConns(1)
			connection.SetMaxIdleConns(1)
			_, err := connection.Exec("SET SESSION sql_mode = ?", mode)
			require.NoError(t, err)
			const tableName = "schemacopy_sql_mode"
			table := qualifiedTestName(fixture.database, tableName)
			t.Cleanup(func() {
				_, err := connection.Exec("DROP TABLE IF EXISTS " + table)
				assert.NoError(t, err)
			})
			literal := `'\\'`
			if strings.Contains(mode, "NO_BACKSLASH_ESCAPES") {
				literal = `'\'`
			}
			_, err = connection.Exec("CREATE TABLE " + table + " (" +
				"`path` varchar(20) DEFAULT " + literal + " COMMENT 'AUTO_INCREMENT', " +
				"`seq` int NOT NULL AUTO_INCREMENT, " +
				"KEY `seq_idx` (`seq`), KEY `path_idx` (`path`)) ENGINE=InnoDB")
			require.NoError(t, err)
			objects, err := extractTableDDLs(connection, []string{fixture.database}, filterExtractObject(fixture.database, tableName), nil)
			require.NoError(t, err)
			require.Len(t, objects.tables, 1)
			require.Len(t, objects.indexes, 1)
			require.Len(t, objects.indexes[0].fallbackStatements, 1)
			var actualMode string
			require.NoError(t, connection.Get(&actualMode, "SELECT @@SESSION.sql_mode"))
			require.Equal(t, mode, actualMode)
			// SHOW CREATE escapes string defaults even with NO_BACKSLASH_ESCAPES.
			// Replay with backslash escapes enabled, retaining ANSI identifier quoting.
			replayMode := strings.Trim(strings.ReplaceAll(mode, "NO_BACKSLASH_ESCAPES", ""), ",")
			_, err = connection.Exec("SET SESSION sql_mode = ?", replayMode)
			require.NoError(t, err)
			_, err = connection.Exec("DROP TABLE " + table)
			require.NoError(t, err)
			_, err = connection.Exec(objects.tables[0].statement)
			require.NoError(t, err)
			_, err = connection.Exec(objects.indexes[0].statement)
			require.NoError(t, err)
			_, err = connection.Exec("INSERT INTO " + table + " () VALUES ()")
			require.NoError(t, err)
			var path string
			var seq int
			require.NoError(t, connection.QueryRow("SELECT path, seq FROM "+table).Scan(&path, &seq))
			require.Equal(t, "\\", path)
			require.Equal(t, 1, seq)
		})
	}
}

const (
	extractParentTable = "schemacopy_extract_parent"
	extractChildTable  = "schemacopy_extract_child"
	extractView        = "schemacopy_extract_view"
	extractProcedure   = "schemacopy_extract_procedure"
	extractTrigger     = "schemacopy_extract_trigger"
)

type extractFixture struct {
	connection *sqlx.DB
	database   string
	user       string
}

func newExtractFixture(t *testing.T) extractFixture {
	t.Helper()

	host := os.Getenv("RECIPE_MYSQL_HOST")
	port := os.Getenv("RECIPE_MYSQL_PORT")
	user := os.Getenv("RECIPE_MYSQL_USER")
	password := os.Getenv("RECIPE_MYSQL_PASSWORD")
	database := os.Getenv("RECIPE_MYSQL_SOURCE_DATABASE")
	require.NotEmpty(t, host)
	require.NotEmpty(t, port)
	require.NotEmpty(t, user)
	require.NotEmpty(t, database)

	config := mysql_driver.NewConfig()
	config.Net = "tcp"
	config.Addr = net.JoinHostPort(host, port)
	config.User = user
	config.Passwd = password
	config.DBName = database
	connector, err := mysql_driver.NewConnector(config)
	require.NoError(t, err)

	databaseConnection := sql.OpenDB(connector)
	connection := sqlx.NewDb(databaseConnection, "mysql")
	require.NoError(t, connection.Ping())
	t.Cleanup(func() {
		assert.NoError(t, connection.Close())
	})

	parentTable := qualifiedTestName(database, extractParentTable)
	childTable := qualifiedTestName(database, extractChildTable)
	view := qualifiedTestName(database, extractView)
	procedure := qualifiedTestName(database, extractProcedure)
	trigger := qualifiedTestName(database, extractTrigger)
	dropStatements := []string{
		"DROP TRIGGER IF EXISTS " + trigger,
		"DROP PROCEDURE IF EXISTS " + procedure,
		"DROP VIEW IF EXISTS " + view,
		"DROP TABLE IF EXISTS " + childTable,
		"DROP TABLE IF EXISTS " + parentTable,
	}
	for _, statement := range dropStatements {
		_, err := connection.Exec(statement)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		for _, statement := range dropStatements {
			_, err := connection.Exec(statement)
			assert.NoError(t, err)
		}
	})

	createStatements := []string{
		"CREATE TABLE " + parentTable + " (`id` INT NOT NULL, PRIMARY KEY (`id`)) ENGINE=InnoDB",
		"CREATE TABLE " + childTable + " (" +
			"`id` INT NOT NULL, " +
			"`parent_id` INT NOT NULL, " +
			"`external_id` VARCHAR(64) NOT NULL, " +
			"`payload` VARCHAR(255) NULL, " +
			"PRIMARY KEY (`id`), " +
			"UNIQUE KEY `uq_external_id` (`external_id`), " +
			"KEY `idx_parent` (`parent_id`), " +
			"KEY `idx_payload` (`payload`), " +
			"CONSTRAINT `fk_parent` FOREIGN KEY (`parent_id`) REFERENCES " + parentTable + " (`id`)" +
			") ENGINE=InnoDB",
		"CREATE VIEW " + view + " AS SELECT `id`, `payload` FROM " + childTable,
		"CREATE PROCEDURE " + procedure + "() READS SQL DATA SELECT COUNT(*) FROM " + childTable,
		"CREATE TRIGGER " + trigger + " BEFORE INSERT ON " + childTable +
			" FOR EACH ROW SET NEW.`payload` = COALESCE(NEW.`payload`, 'from-trigger')",
	}
	for _, statement := range createStatements {
		_, err := connection.Exec(statement)
		require.NoError(t, err)
	}

	return extractFixture{
		connection: connection,
		database:   database,
		user:       user,
	}
}

func qualifiedTestName(database string, object string) string {
	quote := func(identifier string) string {
		return "`" + strings.ReplaceAll(identifier, "`", "``") + "`"
	}
	return fmt.Sprintf("%s.%s", quote(database), quote(object))
}

func filterExtractObject(database string, name string) tableFilter {
	return func(table abstract.TableID) bool {
		return table.Namespace == database && table.Name == name
	}
}

func findExtractedDDL(t *testing.T, ddls []ddlValue, name string) *ddlValue {
	t.Helper()
	for i := range ddls {
		if ddls[i].name == name {
			return &ddls[i]
		}
	}
	t.Fatalf("DDL for %q was not extracted", name)
	return nil
}
