package dblog

import (
	"context"
	"fmt"
	"slices"

	"github.com/jackc/pgtype"
	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/dblog"
)

type tableMetadata struct {
	columns                          []KeyColumn
	serverEncoding, snapshotEncoding string
	fallbackReason                   string
}

func (p *Planner) buildPlanMetadata(ctx context.Context, table abstract.TableDescription, walServerEncoding, walClientEncoding string) (tableMetadata, error) {
	if err := CheckStandaloneTable(ctx, p.Conn, table.ID()); err != nil {
		return tableMetadata{}, err
	}
	metadata, err := p.metadata(ctx, table)
	if err != nil {
		return metadata, xerrors.Errorf("read source key metadata: %w", err)
	}
	if metadata.serverEncoding == "" || metadata.snapshotEncoding == "" || walClientEncoding == "" {
		return metadata, xerrors.Errorf("source connection did not report server/client encoding")
	}
	if metadata.serverEncoding != walServerEncoding {
		return metadata, xerrors.Errorf("snapshot and WAL server encodings differ for %s", table.Fqtn())
	}
	if err := p.checkShardingKey(table, metadata.columns); err != nil {
		return metadata, xerrors.Errorf("check table sharding key: %w", err)
	}
	if metadata.fallbackReason == "" && HasTextKey(metadata.columns) &&
		(metadata.serverEncoding != "UTF8" || metadata.snapshotEncoding != "UTF8" || walClientEncoding != "UTF8") {
		metadata.fallbackReason = fmt.Sprintf("text PK requires UTF8 encoding: server=%s snapshot=%s WAL=%s",
			metadata.serverEncoding, metadata.snapshotEncoding, walClientEncoding)
	}
	return metadata, nil
}

// Catalog failures are errors. A proven unsupported order is a table-local mode
// decision, separate from the existing DBLog type-support check.
func (p *Planner) metadata(ctx context.Context, table abstract.TableDescription) (tableMetadata, error) {
	var result tableMetadata
	conn, err := p.Conn.Acquire(ctx)
	if err != nil {
		return result, xerrors.Errorf("acquire snapshot connection: %w", err)
	}
	defer conn.Release()
	result.serverEncoding = conn.Conn().PgConn().ParameterStatus("server_encoding")
	result.snapshotEncoding = conn.Conn().PgConn().ParameterStatus("client_encoding")
	schema, err := p.LoadTableSchema(ctx, conn.Conn(), table)
	if err != nil {
		return result, xerrors.Errorf("table %s schema: %w", table.Fqtn(), err)
	}
	qualified := pgx.Identifier{table.Schema, table.Name}.Sanitize()
	// PostgreSQL 15 added the database locale provider, and 17 added builtin locales.
	const defaultCollationIsCSQL = `COALESCE(c.oid = 100 AND (
		SELECT CASE
			WHEN pg_catalog.current_setting('server_version_num')::integer < 150000
				OR pg_catalog.row_to_json(d)->>'datlocprovider' = 'c' THEN d.datcollate = 'C'
			WHEN pg_catalog.row_to_json(d)->>'datlocprovider' = 'b'
				THEN pg_catalog.row_to_json(d)->>'datlocale' = 'C'
			ELSE false
		END
		FROM pg_catalog.pg_database d
		WHERE d.datname = pg_catalog.current_database()
	), false)`
	rows, err := conn.Query(ctx, `SELECT a.attname, a.atttypid, a.atttypmod,
		i.indcollation[(k.ord - 1)::int], COALESCE(c.collname, ''),
		-- PostgreSQL 9 has only libc collations and no collprovider column.
		COALESCE(pg_catalog.row_to_json(c)->>'collprovider', CASE WHEN c.oid IS NULL THEN '' ELSE 'c' END),
		opc.opcdefault AND onsp.nspname = 'pg_catalog' AND am.amname = 'btree' AND i.indoption[(k.ord - 1)::int] = 0,
		opc.oid, `+defaultCollationIsCSQL+`
		FROM pg_index i
		CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(attnum, ord)
		JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
		JOIN pg_opclass opc ON opc.oid = i.indclass[(k.ord - 1)::int]
		JOIN pg_namespace onsp ON onsp.oid = opc.opcnamespace
		JOIN pg_am am ON am.oid = opc.opcmethod
		LEFT JOIN pg_collation c ON c.oid = i.indcollation[(k.ord - 1)::int]
		WHERE i.indrelid = $1::regclass AND i.indisprimary
			-- Before INCLUDE was introduced in PostgreSQL 11, every index column was a key.
			AND k.ord <= COALESCE((pg_catalog.row_to_json(i)->>'indnkeyatts')::integer, i.indnatts)
		ORDER BY k.ord`, qualified)
	if err != nil {
		return result, xerrors.Errorf("table %s PK metadata: %w", table.Fqtn(), err)
	}
	defer rows.Close()
	columnsByName := abstract.MakeFastTableSchema(schema.Columns())
	for rows.Next() {
		var column KeyColumn
		var name string
		var defaultOrder bool
		if err := rows.Scan(&name, &column.TypeOID, &column.TypeMod, &column.CollationOID,
			&column.CollationName, &column.CollationProvider, &defaultOrder, &column.OperatorClassOID, &column.DefaultCollationIsC); err != nil {
			return result, xerrors.Errorf("table %s PK metadata row: %w", table.Fqtn(), err)
		}
		sourceColumn, found := columnsByName[abstract.ColumnName(name)]
		if !found {
			return result, xerrors.Errorf("PK column %q is absent from emitted schema", name)
		}
		column.Schema = sourceColumn
		// Do not broaden legacy support when falling back from local comparison.
		switch commonSupport := CheckTypeCompatibility(column.Schema.OriginalType); commonSupport {
		case dblog.TypeUnsupported:
			return result, abstract.NewFatalError(xerrors.Errorf("unsupported by data-transfer incremental snapshot type: %s, column: %s", column.Schema.OriginalType, name))
		case dblog.TypeUnknown:
			return result, abstract.NewFatalError(xerrors.Errorf("unknown type: %s, column: %s", column.Schema.OriginalType, name))
		}
		compatible, reason := CheckLocalKeyCompatibility(column)
		if !defaultOrder {
			compatible, reason = false, "primary key requires the default builtin ascending btree operator class"
		}
		if !compatible && result.fallbackReason == "" {
			result.fallbackReason = fmt.Sprintf("column %s (%s): %s", name, column.Schema.OriginalType, reason)
		}
		result.columns = append(result.columns, column)
	}
	if err := rows.Err(); err != nil {
		return result, xerrors.Errorf("table %s PK metadata: %w", table.Fqtn(), err)
	}
	if len(result.columns) == 0 {
		return result, xerrors.Errorf("table %s has no actual primary key", table.Fqtn())
	}
	return result, nil
}

// CheckStandaloneTable rejects partition roots, attached partitions and inheritance.
func CheckStandaloneTable(ctx context.Context, conn *pgxpool.Pool, table abstract.TableID) error {
	const query = `SELECT c.relkind = 'p' OR EXISTS (
		SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid = c.oid OR i.inhparent = c.oid
	) FROM pg_catalog.pg_class c WHERE c.oid = $1::pg_catalog.regclass`
	var partitionedOrInherited bool
	qualified := pgx.Identifier{table.Namespace, table.Name}.Sanitize()
	if err := conn.QueryRow(ctx, query, qualified).Scan(&partitionedOrInherited); err != nil {
		return xerrors.Errorf("check DBLog table %s: %w", table.Fqtn(), err)
	}
	if partitionedOrInherited {
		return abstract.NewFatalError(xerrors.Errorf("sharded DBLog does not support partitioned or inherited tables: %s", table.Fqtn()))
	}
	return nil
}

func (p *Planner) checkShardingKey(table abstract.TableDescription, columns []KeyColumn) error {
	explicit := p.ShardingKeys(table)
	if len(explicit) == 0 {
		return nil
	}
	actual := make([]string, len(columns))
	for i, column := range columns {
		actual[i] = column.Schema.ColumnName
	}
	explicit = slices.Clone(explicit)
	slices.Sort(explicit)
	slices.Sort(actual)
	if !slices.Equal(explicit, actual) {
		return xerrors.Errorf("table %s DBLog sharding key must be the actual complete primary key", table.Fqtn())
	}
	return nil
}

func HasTextKey(columns []KeyColumn) bool {
	for _, column := range columns {
		switch column.TypeOID {
		case pgtype.TextOID, pgtype.VarcharOID, pgtype.BPCharOID:
			return true
		}
	}
	return false
}
