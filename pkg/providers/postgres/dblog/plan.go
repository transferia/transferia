package dblog

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/jackc/pgconn"
	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"go.ytsaurus.tech/library/go/core/log"
)

// Planner builds and validates the saved ownership of PostgreSQL table parts.
type Planner struct {
	Conn            *pgxpool.Pool
	LoadTableSchema func(context.Context, *pgx.Conn, abstract.TableDescription) (*abstract.TableSchema, error)
	ShardingKeys    func(abstract.TableDescription) []string
	// PartCount is nil when snapshot sharding is disabled.
	PartCount func(relationBytes uint64) (uint64, error)
	WALConfig func() (*pgconn.Config, error)
}

// BuildTableParts saves typed ownership in the standard snapshot task payload.
func (p *Planner) BuildTableParts(ctx context.Context, table abstract.TableDescription, operationID string) ([]abstract.TableDescription, error) {
	if operationID == "" {
		return nil, xerrors.Errorf("DBLog operation ID is empty")
	}
	if table.Offset != 0 {
		return nil, xerrors.Errorf("DBLog ranges cannot ignore table offset for %s", table.Fqtn())
	}
	if table.Filter != "" {
		return nil, xerrors.Errorf("table %s: DBLog PK ownership does not support original table filters", table.Fqtn())
	}
	walServerEncoding, walClientEncoding, err := p.walEncoding(ctx)
	if err != nil {
		return nil, xerrors.Errorf("build DBLog table parts: %w", err)
	}
	metadata, err := p.buildPlanMetadata(ctx, table, walServerEncoding, walClientEncoding)
	if err != nil {
		return nil, xerrors.Errorf("build DBLog table parts: %w", err)
	}
	mode := TableModeRanges
	var cuts [][]BoundValue
	if metadata.fallbackReason == "" {
		cuts, err = p.rangeCuts(ctx, table, metadata.columns)
		if err != nil {
			return nil, xerrors.Errorf("table %s boundaries: %w", table.Fqtn(), err)
		}
	} else {
		mode = TableModeUnsharded
		logger.Log.Warn("DBLog table uses unsharded mode", log.String("table", table.Fqtn()), log.String("reason", metadata.fallbackReason))
	}
	count := uint64(len(cuts) + 1)
	parts := make([]abstract.TableDescription, 0, count)
	for index := range count {
		part := Part{
			OperationID: operationID,
			Table:       table.ID(),
			ID:          partID(operationID, table, index),
			Mode:        mode,
			PrimaryKey:  slices.Clone(metadata.columns),
			Lower:       nil,
			Upper:       nil,
		}
		if index > 0 {
			part.Lower = slices.Clone(cuts[index-1])
		}
		if index < uint64(len(cuts)) {
			part.Upper = slices.Clone(cuts[index])
		}
		filter, err := part.descriptorFilter()
		if err != nil {
			return nil, xerrors.Errorf("build DBLog table parts: %w", err)
		}
		payload, err := json.Marshal(part)
		if err != nil {
			return nil, xerrors.Errorf("encode DBLog table part: %w", err)
		}
		description := table
		description.Filter = filter
		description.EtaRow = table.EtaRow / count
		description.SetPayload(payload)
		parts = append(parts, description)
	}
	return parts, nil
}

const rangeSampleTargetBytes = 32 * 1024 * 1024

func (p *Planner) rangeCuts(ctx context.Context, table abstract.TableDescription, columns []KeyColumn) ([][]BoundValue, error) {
	if p.PartCount == nil {
		return nil, nil
	}
	conn, err := p.Conn.Acquire(ctx)
	if err != nil {
		return nil, xerrors.Errorf("choose DBLog range boundaries: %w", err)
	}
	defer conn.Release()
	qualified := pgx.Identifier{table.Schema, table.Name}.Sanitize()
	var relationBytes, heapBytes uint64
	var serverVersionNum int
	if err := conn.QueryRow(ctx, `SELECT pg_total_relation_size($1::regclass), pg_relation_size($1::regclass),
		current_setting('server_version_num')::integer`, qualified).Scan(&relationBytes, &heapBytes, &serverVersionNum); err != nil {
		return nil, xerrors.Errorf("choose DBLog range boundaries: %w", err)
	}
	// Relations without a local heap and servers before TABLESAMPLE use one range.
	if heapBytes == 0 || serverVersionNum < 90500 {
		return nil, nil
	}
	count, err := p.PartCount(relationBytes)
	if err != nil {
		return nil, err
	}
	if count <= 1 {
		return nil, nil
	}
	order, err := NewLocalKeyOrder(columns)
	if err != nil {
		return nil, xerrors.Errorf("choose DBLog range boundaries: %w", err)
	}
	bucketName := "__dblog_bucket"
	keysSQL, bucketSQL := keySQL(columns), pgx.Identifier{bucketName}.Sanitize()
	// Match the heap used for the page budget. The resulting key ranges still
	// cover the full key space, including rows absent from the sample.
	samplePercent := float32(min(100, 100*float64(rangeSampleTargetBytes)/float64(heapBytes)))
	query := "SELECT DISTINCT ON (" + bucketSQL + ") " + keysSQL + " FROM (SELECT " + keysSQL +
		", ntile($2::integer) OVER (ORDER BY " + keysSQL + ") AS " + bucketSQL +
		" FROM ONLY " + qualified + " TABLESAMPLE SYSTEM ($1::real)) samples" +
		" WHERE " + bucketSQL + " > 1 ORDER BY " + bucketSQL + ", " + keysSQL
	// Exact ownership cuts cannot depend on the session's float text precision.
	rows, err := conn.Query(ctx, query, pgx.QuerySimpleProtocol(false), pgx.QueryResultFormats{pgx.BinaryFormatCode}, samplePercent, int32(count))
	if err != nil {
		return nil, xerrors.Errorf("choose DBLog range boundaries: %w", err)
	}
	defer rows.Close()
	var cuts [][]BoundValue
	for rows.Next() {
		key, err := rows.Values()
		if err != nil {
			return nil, xerrors.Errorf("choose DBLog range boundaries: %w", err)
		}
		bound, err := order.EncodeBound(key)
		if err != nil {
			return nil, xerrors.Errorf("choose DBLog range boundaries: %w", err)
		}
		cuts = append(cuts, bound)
	}
	if err := rows.Err(); err != nil {
		return nil, xerrors.Errorf("choose DBLog range boundaries: %w", err)
	}
	return cuts, nil
}
