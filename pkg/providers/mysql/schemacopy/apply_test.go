package schemacopy

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	mysql_driver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
)

func TestBuildIndexDDLValueKeepsFulltextSequential(t *testing.T) {
	table := statementID{Namespace: "db", Name: "orders"}
	value := buildIndexDDLValue(table, []string{
		"ALTER TABLE `db`.`orders` ADD KEY `idx_total` (`total`)",
		"ALTER TABLE `db`.`orders` ADD FULLTEXT KEY `ft_comment` (`comment`)",
		"ALTER TABLE `db`.`orders` ADD FULLTEXT KEY `ft_title` (`title`)",
	})
	require.Equal(t, "ALTER TABLE `db`.`orders` ADD KEY `idx_total` (`total`)", value.statement)
	require.Equal(t, []string{"ALTER TABLE `db`.`orders` ADD KEY `idx_total` (`total`)"}, value.fallbackStatements)
	require.Equal(t, []string{
		"ALTER TABLE `db`.`orders` ADD FULLTEXT KEY `ft_comment` (`comment`)",
		"ALTER TABLE `db`.`orders` ADD FULLTEXT KEY `ft_title` (`title`)",
	}, value.extraStatements)
}

func TestBuildIndexDDLValueKeepsOnlyFulltextSequential(t *testing.T) {
	table := statementID{Namespace: "db", Name: "orders"}
	value := buildIndexDDLValue(table, []string{
		"ALTER TABLE `db`.`orders` ADD FULLTEXT KEY `ft_comment` (`comment`)",
		"ALTER TABLE `db`.`orders` ADD FULLTEXT KEY `ft_title` (`title`)",
	})
	require.Equal(t, "ALTER TABLE `db`.`orders` ADD FULLTEXT KEY `ft_comment` (`comment`)", value.statement)
	require.Empty(t, value.fallbackStatements)
	require.Equal(t, []string{"ALTER TABLE `db`.`orders` ADD FULLTEXT KEY `ft_title` (`title`)"}, value.extraStatements)
}

func TestApplyDDLsConcurrently(t *testing.T) {
	ddls := make([]ddlValue, 8)
	var active int32
	var maxActive int32
	pusher := func(_ []abstract.ChangeItem) error {
		current := atomic.AddInt32(&active, 1)
		for {
			previous := atomic.LoadInt32(&maxActive)
			if current <= previous || atomic.CompareAndSwapInt32(&maxActive, previous, current) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		atomic.AddInt32(&active, -1)
		return nil
	}

	require.NoError(t, applyDDLsConcurrently(ddls, []abstract.Pusher{pusher, pusher, pusher, pusher}))
	require.Equal(t, int32(4), atomic.LoadInt32(&maxActive))
}

func TestApplyDDLsConcurrentlyAggregatesWorkerErrors(t *testing.T) {
	ddls := []ddlValue{
		{statement: "", fallbackStatements: nil, extraStatements: nil, commitTime: time.Time{}, schema: "", name: "first"},
		{statement: "", fallbackStatements: nil, extraStatements: nil, commitTime: time.Time{}, schema: "", name: "second"},
	}
	pusher := func(items []abstract.ChangeItem) error {
		return fmt.Errorf("failed %s", items[0].Table)
	}

	err := applyDDLsConcurrently(ddls, []abstract.Pusher{pusher, pusher})
	require.Error(t, err)
	require.ErrorContains(t, err, "first")
	require.ErrorContains(t, err, "second")
}

func TestApplyDDLsConcurrentlyContinuesAfterDatabaseErrors(t *testing.T) {
	for _, workerCount := range []int{1, 2, 4} {
		t.Run(fmt.Sprintf("workers_%d", workerCount), func(t *testing.T) {
			fixture := newExtractFixture(t)
			parent := statementID{Namespace: fixture.database, Name: extractParentTable}
			child := statementID{Namespace: fixture.database, Name: extractChildTable}
			_, err := fixture.connection.Exec("ALTER TABLE " + child.qualifiedName() + " DROP FOREIGN KEY fk_parent")
			require.NoError(t, err)
			ddls := []ddlValue{
				buildIndexDDLValue(parent, []string{alterTableAdd(parent, "KEY `idx_missing` (`missing_column`)")}),
				buildIndexDDLValue(child, []string{alterTableAdd(child, "KEY `idx_missing` (`missing_column`)")}),
				buildIndexDDLValue(parent, []string{alterTableAdd(parent, "KEY `idx_id` (`id`)")}),
			}
			pushers := make([]abstract.Pusher, workerCount)
			for i := range pushers {
				pushers[i] = func(items []abstract.ChangeItem) error {
					_, err := fixture.connection.Exec(items[0].ColumnValues[0].(string))
					if err != nil {
						return xerrors.Errorf("execute test DDL: %w", err)
					}
					return nil
				}
			}
			for attempt := 0; attempt < 2; attempt++ {
				err := applyDDLsConcurrently(ddls, pushers)
				require.ErrorContains(t, err, parent.Name)
				require.ErrorContains(t, err, child.Name)
				var mysqlErr *mysql_driver.MySQLError
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, uint16(1072), mysqlErr.Number)
				var count int
				require.NoError(t, fixture.connection.Get(&count,
					"SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema = ? AND table_name = ? AND index_name = 'idx_id'",
					parent.Namespace, parent.Name))
				require.Equal(t, 1, count)
			}
		})
	}
}

func TestApplyGroupedIndexesFallsBackOnDuplicate(t *testing.T) {
	individual := []string{
		"ALTER TABLE `db`.`t` ADD KEY `existing` (`a`)",
		"ALTER TABLE `db`.`t` ADD KEY `missing` (`b`)",
	}
	grouped := groupIndexDDLs(statementID{Namespace: "db", Name: "t"}, individual)
	calls := make([]string, 0, 3)
	pusher := func(items []abstract.ChangeItem) error {
		statement := items[0].ColumnValues[0].(string)
		calls = append(calls, statement)
		if statement == grouped || statement == individual[0] {
			return &mysql_driver.MySQLError{Number: duplicateKeyNameErrorCode}
		}
		return nil
	}

	require.NoError(t, applyDDLs([]ddlValue{{
		statement:          grouped,
		fallbackStatements: individual,
		extraStatements:    nil,
		commitTime:         time.Time{},
		schema:             "db",
		name:               "t",
	}}, pusher))
	require.Equal(t, []string{grouped, individual[0], individual[1]}, calls)
}

func TestApplyDDLsRetriesCompleteIndexGroup(t *testing.T) {
	for _, testCase := range []struct {
		name          string
		existingIndex bool
		fulltextOnly  bool
		invalidExtra  bool
	}{
		{name: "regular and fulltext indexes", existingIndex: false, fulltextOnly: false, invalidExtra: false},
		{name: "fallback and fulltext indexes", existingIndex: true, fulltextOnly: false, invalidExtra: false},
		{name: "fulltext indexes only", existingIndex: false, fulltextOnly: true, invalidExtra: false},
		{name: "extra error after retry", existingIndex: false, fulltextOnly: false, invalidExtra: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			fixture := newExtractFixture(t)
			table := statementID{Namespace: fixture.database, Name: "schemacopy_retry_indexes"}
			qualified := qualifiedTestName(table.Namespace, table.Name)
			t.Cleanup(func() {
				_, err := fixture.connection.Exec("DROP TABLE IF EXISTS " + qualified)
				require.NoError(t, err)
			})
			var indexes []string
			if !testCase.fulltextOnly {
				indexes = append(indexes,
					alterTableAdd(table, "KEY `idx_a` (`a`)"),
					alterTableAdd(table, "KEY `idx_b` (`b`)"),
				)
			}
			indexes = append(indexes,
				alterTableAdd(table, "FULLTEXT KEY `ft_body` (`body`)"),
				alterTableAdd(table, "FULLTEXT KEY `ft_title` (`title`)"),
			)
			if testCase.invalidExtra {
				indexes = append(indexes, alterTableAdd(table, "FULLTEXT KEY `ft_missing` (`missing_column`)"))
			}
			create := "CREATE TABLE IF NOT EXISTS " + qualified +
				" (id INT PRIMARY KEY, a INT, b INT, body TEXT, title TEXT"
			if testCase.existingIndex {
				create += ", KEY `idx_a` (`a`)"
			}
			create += ") ENGINE=InnoDB"
			ddls := []ddlValue{
				buildIndexDDLValue(table, indexes),
				{
					statement:          create,
					fallbackStatements: nil,
					extraStatements:    nil,
					commitTime:         time.Time{},
					schema:             table.Namespace,
					name:               table.Name,
				},
			}
			pusher := func(items []abstract.ChangeItem) error {
				for _, item := range items {
					if _, err := fixture.connection.Exec(item.ColumnValues[0].(string)); err != nil {
						return xerrors.Errorf("execute test DDL: %w", err)
					}
				}
				return nil
			}
			// First delivery hits 1146; redelivery verifies duplicate handling.
			for attempt := 0; attempt < 2; attempt++ {
				err := applyDDLs(ddls, pusher)
				if testCase.invalidExtra {
					var mysqlErr *mysql_driver.MySQLError
					require.ErrorAs(t, err, &mysqlErr)
					require.Equal(t, uint16(1072), mysqlErr.Number) // ER_KEY_COLUMN_DOES_NOT_EXIST
				} else {
					require.NoError(t, err)
				}
				var actual []string
				require.NoError(t, fixture.connection.Select(&actual,
					"SELECT index_name FROM information_schema.statistics WHERE table_schema = ? AND table_name = ? ORDER BY index_name",
					table.Namespace, table.Name))
				expected := []string{"ft_body", "ft_title", "PRIMARY"}
				if !testCase.fulltextOnly {
					expected = []string{"ft_body", "ft_title", "idx_a", "idx_b", "PRIMARY"}
				}
				require.Equal(t, expected, actual)
			}
		})
	}
}

func TestApplyDDLsMissingDependency(t *testing.T) {
	fixture := newExtractFixture(t)
	table := statementID{Namespace: fixture.database, Name: "schemacopy_missing_dependency"}
	ddl := buildIndexDDLValue(table, []string{
		alterTableAdd(table, "FULLTEXT KEY `ft_body` (`body`)"),
		alterTableAdd(table, "FULLTEXT KEY `ft_title` (`title`)"),
	})
	err := applyDDLs([]ddlValue{ddl}, func(items []abstract.ChangeItem) error {
		_, err := fixture.connection.Exec(items[0].ColumnValues[0].(string))
		if err != nil {
			return xerrors.Errorf("execute test DDL: %w", err)
		}
		return nil
	})
	require.Error(t, err)
	require.ErrorContains(t, err, table.Name)
}

func TestCapturedTableDDL(t *testing.T) {
	empty, err := ReadTableDDL(Request{})
	require.NoError(t, err)
	require.NoError(t, empty.Apply(nil))

	objects := &TableDDL{
		tables:      []ddlValue{{statement: "table"}},
		indexes:     []ddlValue{{statement: "index"}},
		constraints: []ddlValue{{statement: "foreign key"}},
	}
	require.Error(t, objects.Apply(nil))
	var applied []string
	push := func(items []abstract.ChangeItem) error {
		applied = append(applied, items[0].ColumnValues[0].(string))
		return nil
	}
	require.NoError(t, objects.Apply([]abstract.Pusher{push}))
	require.Equal(t, []string{"table", "index", "foreign key"}, applied)
}
