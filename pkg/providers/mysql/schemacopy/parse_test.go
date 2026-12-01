package schemacopy

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseMySQLTableDDL(t *testing.T) {
	table := statementID{Namespace: "db", Name: "dept_emp"}
	parsed, err := (tableDDLParser{}).parseTableDDL(table, "CREATE TABLE `dept_emp` (\n  `emp_no` int(11) NOT NULL,\n  `dept_no` char(4) NOT NULL,\n  `from_date` date NOT NULL,\n  `to_date` date NOT NULL,\n  PRIMARY KEY (`emp_no`,`dept_no`),\n  KEY `dept_no` (`dept_no`),\n  CONSTRAINT `dept_emp_ibfk_1` FOREIGN KEY (`emp_no`) REFERENCES `employees` (`emp_no`) ON DELETE CASCADE,\n  CONSTRAINT `dept_emp_ibfk_2` FOREIGN KEY (`dept_no`) REFERENCES `departments` (`dept_no`) ON DELETE CASCADE\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci")
	require.NoError(t, err)
	require.Equal(t, "CREATE TABLE IF NOT EXISTS `dept_emp` (\n  `emp_no` int(11) NOT NULL,\n  `dept_no` char(4) NOT NULL,\n  `from_date` date NOT NULL,\n  `to_date` date NOT NULL,\n  PRIMARY KEY (`emp_no`,`dept_no`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci", parsed.table)
	require.Equal(t, []string{"ALTER TABLE `db`.`dept_emp` ADD KEY `dept_no` (`dept_no`)"}, parsed.indexes)
	require.Len(t, parsed.constraints, 2)
}

func TestParseMySQLTableDDLBackslashBeforeClosingBacktick(t *testing.T) {
	parsed, err := (tableDDLParser{}).parseTableDDL(statementID{Namespace: "db", Name: "paths"}, "CREATE TABLE `paths` (\n"+
		"  `path\\` varchar(255) NOT NULL,\n"+
		"  KEY `path_idx` (`path\\`)\n"+
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
	require.NoError(t, err)
	require.Contains(t, parsed.table, "`path\\` varchar(255) NOT NULL")
	require.Equal(t, []string{"ALTER TABLE `db`.`paths` ADD KEY `path_idx` (`path\\`)"}, parsed.indexes)
}

func TestParseMySQLTableDDLSQLMode(t *testing.T) {
	for _, testCase := range []struct {
		mode       string
		literal    string
		identifier string
	}{
		{mode: "", literal: `'\\'`, identifier: "`seq`"},
		{mode: "NO_BACKSLASH_ESCAPES", literal: `'\'`, identifier: "`seq`"},
		{mode: "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES", literal: `'a'',)\'`, identifier: "`seq`"},
		{mode: "ANSI_QUOTES", literal: `'\\'`, identifier: `"seq\"`},
		{mode: "ANSI_QUOTES,NO_BACKSLASH_ESCAPES", literal: `'\'`, identifier: `"seq\"`},
	} {
		t.Run(testCase.mode, func(t *testing.T) {
			column := "`note` varchar(20) DEFAULT " + testCase.literal + " COMMENT 'AUTO_INCREMENT'"
			key := "KEY `seq_idx` (" + testCase.identifier + ")"
			parser := newTableDDLParser(testCase.mode)
			parsed, err := parser.parseTableDDL(statementID{Namespace: "db", Name: "paths"}, "CREATE TABLE `paths` (\n"+
				column+",\n"+
				testCase.identifier+" bigint NOT NULL AUTO_INCREMENT,\n"+
				key+",\n"+
				"KEY `note_idx` (`note`)\n) ENGINE=InnoDB")
			require.NoError(t, err)
			require.Contains(t, parsed.table, column)
			require.Contains(t, parsed.table, key)
			require.Equal(t, []string{"ALTER TABLE `db`.`paths` ADD KEY `note_idx` (`note`)"}, parsed.indexes)
		})
	}
}

func TestParseMySQLTableDDLStripIndexes(t *testing.T) {
	table := statementID{Namespace: "db", Name: "orders"}
	parsed, err := (tableDDLParser{}).parseTableDDL(table, "CREATE TABLE `orders` (\n  `id` bigint NOT NULL AUTO_INCREMENT,\n  `user_id` bigint NOT NULL,\n  `total` decimal(10,2) DEFAULT NULL,\n  `comment` text,\n  PRIMARY KEY (`id`),\n  UNIQUE KEY `uq_user` (`user_id`),\n  KEY `idx_total` (`total`),\n  FULLTEXT KEY `ft_comment` (`comment`),\n  CONSTRAINT `orders_ibfk_1` FOREIGN KEY (`user_id`) REFERENCES `users` (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
	require.NoError(t, err)
	require.Equal(t, "CREATE TABLE IF NOT EXISTS `orders` (\n  `id` bigint NOT NULL AUTO_INCREMENT,\n  `user_id` bigint NOT NULL,\n  `total` decimal(10,2) DEFAULT NULL,\n  `comment` text,\n  PRIMARY KEY (`id`),\n  UNIQUE KEY `uq_user` (`user_id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4", parsed.table)
	require.Equal(t, []string{
		"ALTER TABLE `db`.`orders` ADD KEY `idx_total` (`total`)",
		"ALTER TABLE `db`.`orders` ADD FULLTEXT KEY `ft_comment` (`comment`)",
	}, parsed.indexes)
	require.Len(t, parsed.constraints, 1)
	require.Equal(t,
		"ALTER TABLE `db`.`orders` ADD KEY `idx_total` (`total`), ADD FULLTEXT KEY `ft_comment` (`comment`)",
		groupIndexDDLs(table, parsed.indexes),
	)
}

func TestParseMySQLTableDDLExtractsFkBackingIndex(t *testing.T) {
	parsed, err := (tableDDLParser{}).parseTableDDL(statementID{Namespace: "db", Name: "dept_emp"}, "CREATE TABLE `dept_emp` (\n  `emp_no` int(11) NOT NULL,\n  `dept_no` char(4) NOT NULL,\n  PRIMARY KEY (`emp_no`,`dept_no`),\n  KEY `dept_emp_ibfk_1` (`emp_no`),\n  CONSTRAINT `dept_emp_ibfk_1` FOREIGN KEY (`emp_no`) REFERENCES `employees` (`emp_no`) ON DELETE CASCADE\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
	require.NoError(t, err)
	require.Equal(t, "CREATE TABLE IF NOT EXISTS `dept_emp` (\n  `emp_no` int(11) NOT NULL,\n  `dept_no` char(4) NOT NULL,\n  PRIMARY KEY (`emp_no`,`dept_no`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4", parsed.table)
	require.Len(t, parsed.constraints, 1)
	require.Equal(t, []string{"ALTER TABLE `db`.`dept_emp` ADD KEY `dept_emp_ibfk_1` (`emp_no`)"}, parsed.indexes)
}

func TestParseMySQLTableDDLStripIndexesKeepsUniqueFkBackingIndex(t *testing.T) {
	parsed, err := (tableDDLParser{}).parseTableDDL(statementID{Namespace: "db", Name: "child"}, "CREATE TABLE `child` (\n  `id` int NOT NULL,\n  `parent_id` int NOT NULL,\n  PRIMARY KEY (`id`),\n  UNIQUE KEY `child_parent_fk` (`parent_id`),\n  CONSTRAINT `child_parent_fk` FOREIGN KEY (`parent_id`) REFERENCES `parent` (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
	require.NoError(t, err)
	require.Contains(t, parsed.table, "UNIQUE KEY `child_parent_fk` (`parent_id`)")
	require.Len(t, parsed.constraints, 1)
	require.Empty(t, parsed.indexes)
}

func TestParseMySQLTableDDLStripIndexesRecognizesFkBackingIndexWithPreColumnUsing(t *testing.T) {
	parsed, err := (tableDDLParser{}).parseTableDDL(statementID{Namespace: "db", Name: "child"}, "CREATE TABLE `child` (\n  `id` int NOT NULL,\n  `parent_id` int NOT NULL,\n  PRIMARY KEY (`id`),\n  KEY `child_parent_fk` USING BTREE (`parent_id`),\n  KEY `idx_parent_created` (`parent_id`,`id`) COMMENT 'used by reports',\n  CONSTRAINT `child_parent_fk` FOREIGN KEY (`parent_id`) REFERENCES `parent` (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
	require.NoError(t, err)
	require.Len(t, parsed.constraints, 1)
	require.Equal(t, []string{
		"ALTER TABLE `db`.`child` ADD KEY `child_parent_fk` USING BTREE (`parent_id`)",
		"ALTER TABLE `db`.`child` ADD KEY `idx_parent_created` (`parent_id`,`id`) COMMENT 'used by reports'",
	}, parsed.indexes)
}

func TestParseMySQLTableDDLStripIndexesMariaDB(t *testing.T) {
	parsed, err := (tableDDLParser{}).parseTableDDL(statementID{Namespace: "db", Name: "t"}, "CREATE TABLE `t` (\n  `id` bigint(20) NOT NULL,\n  `name` varchar(100) DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  KEY `idx_name` (`name`) USING HASH,\n  SPATIAL KEY `sp` (`name`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
	require.NoError(t, err)
	require.Equal(t, []string{
		"ALTER TABLE `db`.`t` ADD KEY `idx_name` (`name`) USING HASH",
		"ALTER TABLE `db`.`t` ADD SPATIAL KEY `sp` (`name`)",
	}, parsed.indexes)
}

func TestParseMySQLTableDDLStripIndexesKeepsAutoIncrementSupportingKey(t *testing.T) {
	table := statementID{Namespace: "db", Name: "seq_table"}
	for _, keyLine := range []string{
		"  KEY `seq_idx` (`seq`)",
		"  UNIQUE KEY `seq_idx` (`seq`)",
	} {
		t.Run(keyLine, func(t *testing.T) {
			parsed, err := (tableDDLParser{}).parseTableDDL(table, "CREATE TABLE `seq_table` (\n"+
				"  `id` int NOT NULL,\n"+
				"  `seq` int NOT NULL AUTO_INCREMENT,\n"+
				"  PRIMARY KEY (`id`),\n"+
				keyLine+",\n"+
				"  KEY `payload_idx` (`payload`)\n"+
				") ENGINE=InnoDB AUTO_INCREMENT=728 DEFAULT CHARSET=utf8mb4")
			require.NoError(t, err)
			require.Empty(t, parsed.constraints)
			require.Contains(t, parsed.table, keyLine)
			require.Equal(t, []string{"ALTER TABLE `db`.`seq_table` ADD KEY `payload_idx` (`payload`)"}, parsed.indexes)
		})
	}
}

func TestParseMySQLTableDDLParenthesisInUniqueIndexNameDoesNotHideAutoIncrementKey(t *testing.T) {
	parsed, err := (tableDDLParser{}).parseTableDDL(statementID{Namespace: "db", Name: "seq_table"}, "CREATE TABLE `seq_table` (\n"+
		"  `id` int NOT NULL,\n"+
		"  `seq` int NOT NULL AUTO_INCREMENT,\n"+
		"  PRIMARY KEY (`id`),\n"+
		"  UNIQUE KEY `u(seq note` (`id`),\n"+
		"  KEY `seq_idx` (`seq`)\n"+
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
	require.NoError(t, err)
	require.Contains(t, parsed.table, "UNIQUE KEY `u(seq note` (`id`)")
	require.Contains(t, parsed.table, "KEY `seq_idx` (`seq`)")
	require.Empty(t, parsed.indexes)
}

func TestParseMySQLTableDDLIgnoresQuotedAutoIncrementText(t *testing.T) {
	for _, testCase := range []struct {
		name             string
		misleadingColumn string
	}{
		{
			name:             "comment",
			misleadingColumn: "  `note` varchar(50) COMMENT 'AUTO_INCREMENT'",
		},
		{
			name:             "default",
			misleadingColumn: "  `note` varchar(50) DEFAULT 'AUTO_INCREMENT'",
		},
		{
			name:             "quoted identifier",
			misleadingColumn: "  `AUTO_INCREMENT` varchar(50) DEFAULT NULL",
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			parsed, err := (tableDDLParser{}).parseTableDDL(statementID{Namespace: "db", Name: "seq_table"}, "CREATE TABLE `seq_table` (\n"+
				testCase.misleadingColumn+",\n"+
				"  `id` int NOT NULL,\n"+
				"  `seq` int NOT NULL AUTO_INCREMENT,\n"+
				"  PRIMARY KEY (`id`),\n"+
				"  KEY `seq_idx` (`seq`)\n"+
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
			require.NoError(t, err)
			require.Contains(t, parsed.table, "KEY `seq_idx` (`seq`)")
			require.Empty(t, parsed.indexes)
		})
	}
}

func TestParseMySQLTableDDLKeepsGroupedAutoIncrementKey(t *testing.T) {
	for _, engine := range []string{"MyISAM", "Aria"} {
		t.Run(engine, func(t *testing.T) {
			parsed, err := (tableDDLParser{}).parseTableDDL(statementID{Namespace: "db", Name: "grouped_sequence"}, "CREATE TABLE `grouped_sequence` (\n"+
				"  `grp` int NOT NULL,\n"+
				"  `seq` int NOT NULL AUTO_INCREMENT,\n"+
				"  KEY `grp_seq` (`grp`,`seq`)\n"+
				") ENGINE="+engine+" DEFAULT CHARSET=utf8mb4")
			require.NoError(t, err)
			require.Contains(t, parsed.table, "KEY `grp_seq` (`grp`,`seq`)")
			require.Empty(t, parsed.indexes)
		})
	}
}

func TestParseMySQLTableDDLUnquotedAutoIncrementKey(t *testing.T) {
	for _, key := range []string{
		"PRIMARY KEY (id)",
		"PRIMARY KEY (id,val)",
		"UNIQUE KEY uq (id)",
		"UNIQUE KEY uq (id,val)",
		"CONSTRAINT uq UNIQUE (id)",
	} {
		t.Run(key, func(t *testing.T) {
			parsed, err := (tableDDLParser{}).parseTableDDL(statementID{Namespace: "db", Name: "records"}, "CREATE TABLE records (\n"+
				"  id int NOT NULL AUTO_INCREMENT,\n"+
				"  val int NOT NULL,\n"+
				"  "+key+",\n"+
				"  KEY idx (id,val)\n"+
				") ENGINE=InnoDB")
			require.NoError(t, err)
			require.Contains(t, parsed.table, key)
			require.NotContains(t, parsed.table, "KEY idx")
			require.Equal(t, []string{"ALTER TABLE `db`.`records` ADD KEY idx (id,val)"}, parsed.indexes)
		})
	}
}

func TestParseMySQLTableDDLDefersNonSupportingInnoDBCompositeKey(t *testing.T) {
	parsed, err := (tableDDLParser{}).parseTableDDL(statementID{Namespace: "db", Name: "sequences"}, "CREATE TABLE `sequences` (\n"+
		"  `grp` int NOT NULL,\n"+
		"  `seq` int NOT NULL AUTO_INCREMENT,\n"+
		"  `payload` varchar(50) DEFAULT NULL,\n"+
		"  KEY `grp_seq` (`grp`,`seq`),\n"+
		"  KEY `seq_idx` (`seq`),\n"+
		"  KEY `payload_idx` (`payload`)\n"+
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
	require.NoError(t, err)
	require.Contains(t, parsed.table, "KEY `seq_idx` (`seq`)")
	require.NotContains(t, parsed.table, "KEY `grp_seq` (`grp`,`seq`)")
	require.Equal(t, []string{
		"ALTER TABLE `db`.`sequences` ADD KEY `grp_seq` (`grp`,`seq`)",
		"ALTER TABLE `db`.`sequences` ADD KEY `payload_idx` (`payload`)",
	}, parsed.indexes)
}

func TestForeignKeyWithIndex(t *testing.T) {
	table := statementID{
		Namespace: "schema",
		Name:      "table101",
	}
	parsed, err := (tableDDLParser{}).parseTableDDL(table, `CREATE TABLE "table101" (
  "id" bigint COMMENT 'ID?',
  "tent" int,
  "column" int,
  "again" int,
  "wtf" int NOT NULL,
  "foo" bigint,
  "bar" tinyint,
  PRIMARY KEY ("id"),
  UNIQUE KEY "id" ("id"),
  KEY "key1" ("wtf") USING BTREE,
  KEY "key2" ("tent") USING BTREE,
  KEY "fk" ("foo"),
  CONSTRAINT "fk" FOREIGN KEY ("foo") REFERENCES "what" ("id") ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=lol COLLATE=lol`)
	require.NoError(t, err)
	require.Equal(t, `CREATE TABLE IF NOT EXISTS "table101" (
  "id" bigint COMMENT 'ID?',
  "tent" int,
  "column" int,
  "again" int,
  "wtf" int NOT NULL,
  "foo" bigint,
  "bar" tinyint,
  PRIMARY KEY ("id"),
  UNIQUE KEY "id" ("id")
) ENGINE=InnoDB DEFAULT CHARSET=lol COLLATE=lol`, parsed.table)
	require.Equal(t, []string{
		"ALTER TABLE `schema`.`table101` ADD KEY \"key1\" (\"wtf\") USING BTREE",
		"ALTER TABLE `schema`.`table101` ADD KEY \"key2\" (\"tent\") USING BTREE",
		"ALTER TABLE `schema`.`table101` ADD KEY \"fk\" (\"foo\")",
	}, parsed.indexes)
	require.Len(t, parsed.constraints, 1)
	require.Equal(t,
		"ALTER TABLE `schema`.`table101` ADD CONSTRAINT \"fk\" FOREIGN KEY (\"foo\") REFERENCES \"what\" (\"id\") ON DELETE CASCADE",
		parsed.constraints[0])
}

func TestParseMySQLTableDDLKeepsIdentityAndCheckConstraints(t *testing.T) {
	parsed, err := (tableDDLParser{}).parseTableDDL(statementID{Namespace: "db", Name: "items"}, `CREATE TABLE "items" (
  "id" bigint NOT NULL,
  "email" varchar(255) NOT NULL,
  "location" point NOT NULL,
  PRIMARY KEY ("id"),
  UNIQUE KEY "email_unique" ("email"),
  FULLTEXT KEY "email_fulltext" ("email"),
  SPATIAL KEY "location_spatial" ("location"),
  CONSTRAINT "email_check" CHECK ((length("email") > 3))
) ENGINE=InnoDB`)
	require.NoError(t, err)
	require.Contains(t, parsed.table, `PRIMARY KEY ("id")`)
	require.Contains(t, parsed.table, `UNIQUE KEY "email_unique" ("email")`)
	require.Contains(t, parsed.table, `CONSTRAINT "email_check" CHECK`)
	require.Equal(t, []string{
		"ALTER TABLE `db`.`items` ADD FULLTEXT KEY \"email_fulltext\" (\"email\")",
		"ALTER TABLE `db`.`items` ADD SPATIAL KEY \"location_spatial\" (\"location\")",
	}, parsed.indexes)
	require.Empty(t, parsed.constraints)
}

func TestParseMySQLTableDDLPreservesUniqueKeysWithoutPrimaryKey(t *testing.T) {
	table := statementID{Namespace: "db", Name: "v3_segment"}
	for _, autoIncrement := range []bool{false, true} {
		t.Run(fmt.Sprintf("auto_increment=%t", autoIncrement), func(t *testing.T) {
			idDefinition := "  `id` int NOT NULL"
			if autoIncrement {
				idDefinition += " AUTO_INCREMENT"
			}
			ddl := "CREATE TABLE `v3_segment` (\n" +
				idDefinition + ",\n" +
				"  `default_flag` bit(1) NOT NULL,\n" +
				"  UNIQUE KEY `v3_segment_U` (`id`),\n" +
				"  KEY `ik_v3_segment_default_flag` (`default_flag`)\n" +
				") ENGINE=InnoDB AUTO_INCREMENT=728 DEFAULT CHARSET=utf8"
			parsed, err := (tableDDLParser{}).parseTableDDL(table, ddl)
			require.NoError(t, err)
			require.Empty(t, parsed.constraints)
			require.Contains(t, parsed.table, "UNIQUE KEY `v3_segment_U` (`id`)")
			require.Equal(t, []string{"ALTER TABLE `db`.`v3_segment` ADD KEY `ik_v3_segment_default_flag` (`default_flag`)"}, parsed.indexes)
			expected := "CREATE TABLE IF NOT EXISTS `v3_segment` (\n" +
				idDefinition + ",\n" +
				"  `default_flag` bit(1) NOT NULL,\n" +
				"  UNIQUE KEY `v3_segment_U` (`id`)\n" +
				") ENGINE=InnoDB AUTO_INCREMENT=728 DEFAULT CHARSET=utf8"
			require.Equal(t, expected, parsed.table)
		})
	}
}

func TestParseMySQLTableDDLPreservesCompositeUniqueKeyWithForeignKeyName(t *testing.T) {
	ddl := "CREATE TABLE `child` (\n  `id` int NOT NULL,\n  `parent_id` int NOT NULL,\n  UNIQUE KEY `parent_fk` (`parent_id`,`id`),\n  UNIQUE KEY `id_unique` (`id`),\n  KEY `other` (`parent_id`),\n  CONSTRAINT `parent_fk` FOREIGN KEY (`parent_id`) REFERENCES `parent` (`id`)\n) ENGINE=InnoDB"
	parsed, err := (tableDDLParser{}).parseTableDDL(statementID{Namespace: "db", Name: "child"}, ddl)
	require.NoError(t, err)
	require.Contains(t, parsed.table, "UNIQUE KEY `parent_fk` (`parent_id`,`id`)")
	require.Contains(t, parsed.table, "UNIQUE KEY `id_unique` (`id`)")
	require.Len(t, parsed.constraints, 1)
	require.Equal(t, []string{"ALTER TABLE `db`.`child` ADD KEY `other` (`parent_id`)"}, parsed.indexes)
}

func TestParseMySQLTableDDLProductionSyntax(t *testing.T) {
	// These cases are minimized and anonymized from production DDLs. Each case
	// covers syntax that is not exercised by the focused tests above.
	testCases := []struct {
		name            string
		ddl             string
		expectedTable   string
		expectedIndexes []string
	}{
		{
			name: "functional JSON indexes",
			ddl: "CREATE TABLE `records` (\n" +
				"  `id` bigint NOT NULL,\n" +
				"  `payload` json DEFAULT NULL,\n" +
				"  `archived` tinyint(1) NOT NULL DEFAULT '0',\n" +
				"  PRIMARY KEY (`id`),\n" +
				"  KEY `idx_payload_code` ((cast(json_unquote(json_extract(`payload`,_utf8mb4'$.code')) as char(64) charset utf8mb4))),\n" +
				"  KEY `idx_payload_location` ((cast(json_unquote(json_extract(`payload`,_utf8mb4'$.region')) as char(64) charset utf8mb4)),(cast(json_unquote(json_extract(`payload`,_utf8mb4'$.country')) as char(64) charset utf8mb4)),`archived`)\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
			expectedTable: "CREATE TABLE IF NOT EXISTS `records` (\n" +
				"  `id` bigint NOT NULL,\n" +
				"  `payload` json DEFAULT NULL,\n" +
				"  `archived` tinyint(1) NOT NULL DEFAULT '0',\n" +
				"  PRIMARY KEY (`id`)\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
			expectedIndexes: []string{
				"ALTER TABLE `db`.`records` ADD KEY `idx_payload_code` ((cast(json_unquote(json_extract(`payload`,_utf8mb4'$.code')) as char(64) charset utf8mb4)))",
				"ALTER TABLE `db`.`records` ADD KEY `idx_payload_location` ((cast(json_unquote(json_extract(`payload`,_utf8mb4'$.region')) as char(64) charset utf8mb4)),(cast(json_unquote(json_extract(`payload`,_utf8mb4'$.country')) as char(64) charset utf8mb4)),`archived`)",
			},
		},
		{
			name: "generated virtual and stored columns",
			ddl: "CREATE TABLE `records` (\n" +
				"  `id` bigint NOT NULL,\n" +
				"  `parent_id` bigint DEFAULT NULL,\n" +
				"  `prefix` varchar(8) NOT NULL,\n" +
				"  `scope_id` bigint GENERATED ALWAYS AS (ifnull(`parent_id`,0)) VIRTUAL,\n" +
				"  `record_hash` int unsigned GENERATED ALWAYS AS (crc32(concat(`prefix`,_utf8mb4':',`id`))) STORED NOT NULL,\n" +
				"  PRIMARY KEY (`id`),\n" +
				"  UNIQUE KEY `uniq_scope_hash` (`scope_id`,`record_hash`),\n" +
				"  KEY `idx_parent` (`parent_id`)\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
			expectedTable: "CREATE TABLE IF NOT EXISTS `records` (\n" +
				"  `id` bigint NOT NULL,\n" +
				"  `parent_id` bigint DEFAULT NULL,\n" +
				"  `prefix` varchar(8) NOT NULL,\n" +
				"  `scope_id` bigint GENERATED ALWAYS AS (ifnull(`parent_id`,0)) VIRTUAL,\n" +
				"  `record_hash` int unsigned GENERATED ALWAYS AS (crc32(concat(`prefix`,_utf8mb4':',`id`))) STORED NOT NULL,\n" +
				"  PRIMARY KEY (`id`),\n" +
				"  UNIQUE KEY `uniq_scope_hash` (`scope_id`,`record_hash`)\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
			expectedIndexes: []string{
				"ALTER TABLE `db`.`records` ADD KEY `idx_parent` (`parent_id`)",
			},
		},
		{
			name: "prefix and descending indexes",
			ddl: "CREATE TABLE `records` (\n" +
				"  `id` bigint NOT NULL,\n" +
				"  `owner_id` bigint NOT NULL,\n" +
				"  `alias` varchar(255) NOT NULL,\n" +
				"  `code` varchar(1024) NOT NULL,\n" +
				"  `changed_at` datetime NOT NULL,\n" +
				"  PRIMARY KEY (`id`),\n" +
				"  UNIQUE KEY `uniq_alias` (`alias`(15)),\n" +
				"  KEY `idx_owner_code` (`owner_id`,`code`(255)),\n" +
				"  KEY `idx_changed_at` (`changed_at` DESC)\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
			expectedTable: "CREATE TABLE IF NOT EXISTS `records` (\n" +
				"  `id` bigint NOT NULL,\n" +
				"  `owner_id` bigint NOT NULL,\n" +
				"  `alias` varchar(255) NOT NULL,\n" +
				"  `code` varchar(1024) NOT NULL,\n" +
				"  `changed_at` datetime NOT NULL,\n" +
				"  PRIMARY KEY (`id`),\n" +
				"  UNIQUE KEY `uniq_alias` (`alias`(15))\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
			expectedIndexes: []string{
				"ALTER TABLE `db`.`records` ADD KEY `idx_owner_code` (`owner_id`,`code`(255))",
				"ALTER TABLE `db`.`records` ADD KEY `idx_changed_at` (`changed_at` DESC)",
			},
		},
		{
			name: "commas in enum set default and comment",
			ddl: "CREATE TABLE `records` (\n" +
				"  `id` bigint NOT NULL,\n" +
				"  `state` enum('new','in_progress','done') NOT NULL DEFAULT 'new',\n" +
				"  `roles` set('reader','writer') NOT NULL DEFAULT 'reader,writer',\n" +
				"  `delimiter` char(1) NOT NULL DEFAULT ',',\n" +
				"  `description` varchar(255) DEFAULT NULL COMMENT 'first value, second value',\n" +
				"  PRIMARY KEY (`id`),\n" +
				"  KEY `idx_state` (`state`)\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
			expectedTable: "CREATE TABLE IF NOT EXISTS `records` (\n" +
				"  `id` bigint NOT NULL,\n" +
				"  `state` enum('new','in_progress','done') NOT NULL DEFAULT 'new',\n" +
				"  `roles` set('reader','writer') NOT NULL DEFAULT 'reader,writer',\n" +
				"  `delimiter` char(1) NOT NULL DEFAULT ',',\n" +
				"  `description` varchar(255) DEFAULT NULL COMMENT 'first value, second value',\n" +
				"  PRIMARY KEY (`id`)\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
			expectedIndexes: []string{
				"ALTER TABLE `db`.`records` ADD KEY `idx_state` (`state`)",
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			parsed, err := (tableDDLParser{}).parseTableDDL(statementID{Namespace: "db", Name: "records"}, testCase.ddl)
			require.NoError(t, err)
			require.Equal(t, testCase.expectedTable, parsed.table)
			require.Equal(t, testCase.expectedIndexes, parsed.indexes)
			require.Empty(t, parsed.constraints)
		})
	}
}

func TestParseMySQLViewDDL(t *testing.T) {
	clearDDL, _ := parseViewDDL("CREATE ALGORITHM=UNDEFINED DEFINER=`mysql.sys`@`localhost` SQL SECURITY INVOKER VIEW `sys`.`version` (`sys_version`,`mysql_version`) AS select '2.1.1' AS `sys_version`,version() AS `mysql_version`")
	require.Equal(t, "CREATE OR REPLACE ALGORITHM=UNDEFINED VIEW `sys`.`version` (`sys_version`,`mysql_version`) AS select '2.1.1' AS `sys_version`,version() AS `mysql_version`", clearDDL)
}

func TestParseMySQLRoutineDDL(t *testing.T) {
	testCases := []struct {
		name     string
		routine  routineRow
		ddl      string
		expected string
	}{
		{
			name:    "function",
			routine: routineRow{Schema: "db", Name: "version_major", Typ: "FUNCTION"},
			ddl: "CREATE DEFINER=user FUNCTION version_major() RETURNS tinyint unsigned\n" +
				"    NO SQL\n" +
				"    SQL SECURITY INVOKER\n" +
				"    COMMENT '123'\n" +
				"BEGIN\n" +
				"    RETURN SUBSTRING_INDEX(SUBSTRING_INDEX(VERSION(), '-', 1), '.', 1);\n" +
				"END",
			expected: "drop FUNCTION if exists `version_major`;\n" +
				"CREATE FUNCTION version_major() RETURNS tinyint unsigned\n" +
				"    NO SQL\n" +
				"    COMMENT '123'\n" +
				"BEGIN\n" +
				"    RETURN SUBSTRING_INDEX(SUBSTRING_INDEX(VERSION(), '-', 1), '.', 1);\n" +
				"END",
		},
		{
			name:    "multi-statement procedure",
			routine: routineRow{Schema: "db", Name: "refresh_records", Typ: "PROCEDURE"},
			ddl: "CREATE DEFINER=`service`@`%` PROCEDURE refresh_records()\n" +
				"    SQL SECURITY DEFINER\n" +
				"BEGIN\n" +
				"    DECLARE current_id bigint DEFAULT 0;\n" +
				"    WHILE current_id < 2 DO\n" +
				"        SET current_id = current_id + 1;\n" +
				"        CALL refresh_record(current_id, JSON_OBJECT('source', 'test'));\n" +
				"    END WHILE;\n" +
				"END",
			expected: "drop PROCEDURE if exists `refresh_records`;\n" +
				"CREATE PROCEDURE refresh_records()\n" +
				"BEGIN\n" +
				"    DECLARE current_id bigint DEFAULT 0;\n" +
				"    WHILE current_id < 2 DO\n" +
				"        SET current_id = current_id + 1;\n" +
				"        CALL refresh_record(current_id, JSON_OBJECT('source', 'test'));\n" +
				"    END WHILE;\n" +
				"END",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			clearDDL, err := parseRoutineDDL(&testCase.routine, testCase.ddl)
			require.NoError(t, err)
			require.Equal(t, testCase.expected, clearDDL)
		})
	}
}

func TestParseMySQLTriggerDDL(t *testing.T) {
	id := triggerRow{Namespace: "db", Name: "smpl_trg"}
	clearDDL, _ := parseTriggerDDL(id, "CREATE DEFINER=`root`@`localhost` TRIGGER `smpl_trg` BEFORE INSERT ON `customers` FOR EACH ROW SET NEW.`creditLimit` = NEW.`creditLimit` * 1000")
	require.Equal(t, "drop trigger if exists `smpl_trg`;\n"+
		"CREATE TRIGGER `smpl_trg` BEFORE INSERT ON `customers` FOR EACH ROW SET NEW.`creditLimit` = NEW.`creditLimit` * 1000", clearDDL)
}

func TestParseMySQLTriggerDDLInUpperLowerCase(t *testing.T) {
	id := triggerRow{Namespace: "db", Name: "smpl_trg"}
	clearDDL, _ := parseTriggerDDL(id, "CREATE DEFINER=`adfox-root`@`%` trigger targeting_hyperlocal_pre_insert before insert on targeting_hyperlocal for each row BEGIN IF EXISTS (SELECT 1 FROM targeting_profile WHERE id = NEW.targeting_profile_id AND deps = 0) THEN SET NEW.deps = REPLACE(NEW.deps, 'dep_targeting_profile', ''); ELSE SET NEW.deps = CONCAT_WS(',', NEW.deps, 'dep_targeting_profile'); END IF; IF NEW.is_deleted = 1 THEN SET NEW.deps = CONCAT_WS(',', NEW.deps, 'dep_deleted'); END IF; END")
	require.Equal(t, "drop trigger if exists `smpl_trg`;\n"+
		"CREATE trigger targeting_hyperlocal_pre_insert before insert on targeting_hyperlocal for each row BEGIN IF EXISTS (SELECT 1 FROM targeting_profile WHERE id = NEW.targeting_profile_id AND deps = 0) THEN SET NEW.deps = REPLACE(NEW.deps, 'dep_targeting_profile', ''); ELSE SET NEW.deps = CONCAT_WS(',', NEW.deps, 'dep_targeting_profile'); END IF; IF NEW.is_deleted = 1 THEN SET NEW.deps = CONCAT_WS(',', NEW.deps, 'dep_deleted'); END IF; END", clearDDL)
}

func TestParseMySQLPartitions(t *testing.T) {
	parsed, err := (tableDDLParser{}).parseTableDDL(statementID{Name: "testtable_no_comment"}, `CREATE TABLE test_partitions (
id bigint(20) unsigned NOT NULL AUTO_INCREMENT,
name char(255) DEFAULT NULL,
categoryID int(6) unsigned NOT NULL,
PRIMARY KEY (id,categoryID)
) ENGINE=InnoDB AUTO_INCREMENT=1313963376 DEFAULT CHARSET=utf8
PARTITION BY RANGE (categoryID)
(PARTITION p0 VALUES LESS THAN (300) ENGINE = InnoDB,
PARTITION p1 VALUES LESS THAN (600) ENGINE = InnoDB,
PARTITION p2 VALUES LESS THAN (900) ENGINE = InnoDB,
PARTITION p3 VALUES LESS THAN (1200) ENGINE = InnoDB,
PARTITION p4 VALUES LESS THAN (1500) ENGINE = InnoDB,
PARTITION p5 VALUES LESS THAN (1800) ENGINE = InnoDB,
PARTITION p6 VALUES LESS THAN (2100) ENGINE = InnoDB,
PARTITION p7 VALUES LESS THAN (2400) ENGINE = InnoDB,
PARTITION p8 VALUES LESS THAN (2700) ENGINE = InnoDB,
PARTITION p9 VALUES LESS THAN (3000) ENGINE = InnoDB)
`)
	require.NoError(t, err)
	require.Equal(t, `CREATE TABLE IF NOT EXISTS test_partitions (
id bigint(20) unsigned NOT NULL AUTO_INCREMENT,
name char(255) DEFAULT NULL,
categoryID int(6) unsigned NOT NULL,
PRIMARY KEY (id,categoryID)
) ENGINE=InnoDB AUTO_INCREMENT=1313963376 DEFAULT CHARSET=utf8
PARTITION BY RANGE (categoryID)
(PARTITION p0 VALUES LESS THAN (300) ENGINE = InnoDB,
PARTITION p1 VALUES LESS THAN (600) ENGINE = InnoDB,
PARTITION p2 VALUES LESS THAN (900) ENGINE = InnoDB,
PARTITION p3 VALUES LESS THAN (1200) ENGINE = InnoDB,
PARTITION p4 VALUES LESS THAN (1500) ENGINE = InnoDB,
PARTITION p5 VALUES LESS THAN (1800) ENGINE = InnoDB,
PARTITION p6 VALUES LESS THAN (2100) ENGINE = InnoDB,
PARTITION p7 VALUES LESS THAN (2400) ENGINE = InnoDB,
PARTITION p8 VALUES LESS THAN (2700) ENGINE = InnoDB,
PARTITION p9 VALUES LESS THAN (3000) ENGINE = InnoDB)`, parsed.table)
}

func TestParseMySQLPartitionsWithSpaces(t *testing.T) { // CLOUDSUPPORT-112909
	parsed, err := (tableDDLParser{}).parseTableDDL(statementID{Name: "testtable_no_comment"}, `CREATE TABLE test_partitions (
  id bigint(20) unsigned NOT NULL AUTO_INCREMENT,
  name char(255) DEFAULT NULL,
  categoryID int(6) unsigned NOT NULL,
  PRIMARY KEY (id,categoryID)
) ENGINE=InnoDB AUTO_INCREMENT=1313963376 DEFAULT CHARSET=utf8
 PARTITION BY RANGE (categoryID)
(PARTITION p0 VALUES LESS THAN (300) ENGINE = InnoDB,
 PARTITION p1 VALUES LESS THAN (600) ENGINE = InnoDB,
 PARTITION p2 VALUES LESS THAN (900) ENGINE = InnoDB,
 PARTITION p3 VALUES LESS THAN (1200) ENGINE = InnoDB,
 PARTITION p4 VALUES LESS THAN (1500) ENGINE = InnoDB,
 PARTITION p5 VALUES LESS THAN (1800) ENGINE = InnoDB,
 PARTITION p6 VALUES LESS THAN (2100) ENGINE = InnoDB,
 PARTITION p7 VALUES LESS THAN (2400) ENGINE = InnoDB,
 PARTITION p8 VALUES LESS THAN (2700) ENGINE = InnoDB,
 PARTITION p9 VALUES LESS THAN (3000) ENGINE = InnoDB)
`)
	require.NoError(t, err)
	require.Equal(t, `CREATE TABLE IF NOT EXISTS test_partitions (
  id bigint(20) unsigned NOT NULL AUTO_INCREMENT,
  name char(255) DEFAULT NULL,
  categoryID int(6) unsigned NOT NULL,
  PRIMARY KEY (id,categoryID)
) ENGINE=InnoDB AUTO_INCREMENT=1313963376 DEFAULT CHARSET=utf8
 PARTITION BY RANGE (categoryID)
(PARTITION p0 VALUES LESS THAN (300) ENGINE = InnoDB,
 PARTITION p1 VALUES LESS THAN (600) ENGINE = InnoDB,
 PARTITION p2 VALUES LESS THAN (900) ENGINE = InnoDB,
 PARTITION p3 VALUES LESS THAN (1200) ENGINE = InnoDB,
 PARTITION p4 VALUES LESS THAN (1500) ENGINE = InnoDB,
 PARTITION p5 VALUES LESS THAN (1800) ENGINE = InnoDB,
 PARTITION p6 VALUES LESS THAN (2100) ENGINE = InnoDB,
 PARTITION p7 VALUES LESS THAN (2400) ENGINE = InnoDB,
 PARTITION p8 VALUES LESS THAN (2700) ENGINE = InnoDB,
 PARTITION p9 VALUES LESS THAN (3000) ENGINE = InnoDB)`, parsed.table)
}

func TestParseMySQLPartitionsStripIndexesRemovesCommaBeforeTableOptions(t *testing.T) {
	parsed, err := (tableDDLParser{}).parseTableDDL(statementID{Namespace: "db", Name: "test_partitions"}, `CREATE TABLE test_partitions (
id bigint(20) unsigned NOT NULL AUTO_INCREMENT,
name char(255) DEFAULT NULL,
categoryID int(6) unsigned NOT NULL,
PRIMARY KEY (id,categoryID),
  KEY idx_name (name)
) ENGINE=InnoDB AUTO_INCREMENT=1313963376 DEFAULT CHARSET=utf8
PARTITION BY RANGE (categoryID)
(PARTITION p0 VALUES LESS THAN (300) ENGINE = InnoDB,
PARTITION p1 VALUES LESS THAN (600) ENGINE = InnoDB)
`)
	require.NoError(t, err)
	require.Equal(t, `CREATE TABLE IF NOT EXISTS test_partitions (
id bigint(20) unsigned NOT NULL AUTO_INCREMENT,
name char(255) DEFAULT NULL,
categoryID int(6) unsigned NOT NULL,
PRIMARY KEY (id,categoryID)
) ENGINE=InnoDB AUTO_INCREMENT=1313963376 DEFAULT CHARSET=utf8
PARTITION BY RANGE (categoryID)
(PARTITION p0 VALUES LESS THAN (300) ENGINE = InnoDB,
PARTITION p1 VALUES LESS THAN (600) ENGINE = InnoDB)`, parsed.table)
	require.Equal(t, []string{"ALTER TABLE `db`.`test_partitions` ADD KEY idx_name (name)"}, parsed.indexes)
}
