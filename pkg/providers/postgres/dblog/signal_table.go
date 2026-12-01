package dblog

import (
	"context"
	"fmt"
	"strings"

	"github.com/cenkalti/backoff/v4"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/dblog"
	"go.ytsaurus.tech/library/go/core/log"
)

type (
	txOp func(conn pgx.Tx) error
)

const (
	SignalTableName        = "__data_transfer_signal_table"
	tableSchemaColumnIndex = 0
	tableNameColumnIndex   = 1
	tableTransferIDIndex   = 2
	markColumnIndex        = 3
	markTypeColumnIndex    = 4
)

func SignalTableTableID(schemaName string) *abstract.TableID {
	return abstract.NewTableID(schemaName, SignalTableName)
}

type signalTable struct {
	conn       *pgxpool.Pool
	logger     log.Logger
	transferID string
	schemaName string
}

func buildSignalTableDDL(schemaName string) string {
	query := `CREATE TABLE IF NOT EXISTS "%s"."%s"
			  (
				  table_schema TEXT,
				  table_name TEXT,
				  transfer_id TEXT,
				  mark UUID,
				  mark_type CHAR,
				  low_bound TEXT,
				  PRIMARY KEY (table_schema, table_name, transfer_id, mark_type)
			  );`

	return fmt.Sprintf(query, schemaName, SignalTableName)
}

func NewPgSignalTable(
	ctx context.Context,
	conn *pgxpool.Pool,
	logger log.Logger,
	transferID string,
	schemaName string,
) (*signalTable, error) {
	pgSignalTable := NewPartSignalTable(conn, logger, transferID, schemaName)

	if err := pgSignalTable.init(ctx); err != nil {
		return nil, xerrors.Errorf("unable to initialize signal table: %w", err)
	}

	return pgSignalTable, nil
}

func (s *signalTable) init(ctx context.Context) error {
	return s.tx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, buildSignalTableDDL(s.schemaName)); err != nil {
			return xerrors.Errorf("failed to ensure existence of the signal table service table: %w", err)
		}
		return nil
	})
}

func (s *signalTable) tx(ctx context.Context, operation txOp) error {
	tx, err := s.conn.Begin(ctx)
	if err != nil {
		return xerrors.Errorf("unable to begin transaction: %w", err)
	}

	if err := operation(tx); err != nil {
		if err := tx.Rollback(ctx); err != nil {
			s.logger.Warn("Unable to rollback", log.Error(err))
		}
		return xerrors.Errorf("unable to execute operation: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return xerrors.Errorf("unable to commit transaction: %w", err)
	}

	return nil
}

func (s *signalTable) CreateWatermark(
	ctx context.Context,
	tableID abstract.TableID,
	watermarkType dblog.WatermarkType,
	lowBoundArr []string,
) (uuid.UUID, error) {
	var newUUID uuid.UUID
	err := s.tx(ctx, func(tx pgx.Tx) error {
		newUUID = uuid.New()

		lowBoundStr, err := dblog.ConvertArrayToString(lowBoundArr)
		if err != nil {
			return xerrors.Errorf("unable to convert low bound array to string: %w", err)
		}

		query := s.makeWatermarkQuery()
		s.logger.Info(
			fmt.Sprintf("CreateWatermark - query: %s", strings.ReplaceAll(query, "\n", "")),
			log.String("tableID.Namespace", tableID.Namespace),
			log.String("tableID.Name", tableID.Name),
			log.String("s.transferID", s.transferID),
			log.String("newUUID", newUUID.String()),
			log.String("watermarkType", string(watermarkType)),
			log.String("lowBoundStr", lowBoundStr),
		)

		_, err = tx.Exec(
			ctx,
			query,
			tableID.Namespace,
			tableID.Name,
			s.transferID,
			newUUID,
			string(watermarkType),
			lowBoundStr,
		)
		if err != nil {
			return xerrors.Errorf("failed to create watermark for %s: %w", tableID.Fqtn(), err)
		}

		return nil
	})

	return newUUID, err
}

func ReadTerminalWatermark(item *abstract.ChangeItem, schemaName string) (string, abstract.TableID, string, bool) {
	var table abstract.TableID
	if item.Schema != schemaName || item.Table != SignalTableName ||
		(item.Kind != abstract.InsertKind && item.Kind != abstract.UpdateKind) || len(item.ColumnValues) <= markTypeColumnIndex {
		return "", table, "", false
	}
	kind, ok := item.ColumnValues[markTypeColumnIndex].(string)
	if !ok || kind != dblog.TerminalHighWatermarkType {
		return "", table, "", false
	}
	table.Namespace, ok = item.ColumnValues[tableSchemaColumnIndex].(string)
	if !ok {
		return "", table, "", false
	}
	table.Name, ok = item.ColumnValues[tableNameColumnIndex].(string)
	if !ok {
		return "", table, "", false
	}
	transferID, scopeOK := item.ColumnValues[tableTransferIDIndex].(string)
	markUUID, markOK := item.ColumnValues[markColumnIndex].(string)
	return transferID, table, markUUID, scopeOK && markOK
}

func (s *signalTable) IsWatermark(item *abstract.ChangeItem, tableID abstract.TableID, markUUID uuid.UUID) (bool, dblog.WatermarkType) {
	isWatermark := item.Table == SignalTableName
	if !isWatermark {
		return false, dblog.BadWatermarkType
	}

	if item.Kind == abstract.DeleteKind ||
		item.ColumnValues[tableSchemaColumnIndex].(string) != tableID.Namespace ||
		item.ColumnValues[tableNameColumnIndex].(string) != tableID.Name ||
		item.ColumnValues[tableTransferIDIndex].(string) != s.transferID {
		return false, dblog.BadWatermarkType
	}

	parsedUUID, err := uuid.Parse(item.ColumnValues[markColumnIndex].(string))
	if err != nil {
		return true, dblog.BadWatermarkType
	}

	if parsedUUID != markUUID {
		return true, dblog.BadWatermarkType
	}

	if _, ok := item.ColumnValues[markTypeColumnIndex].(string); !ok {
		return false, dblog.BadWatermarkType
	}
	strVal := item.ColumnValues[markTypeColumnIndex].(string)
	if len(strVal) != 1 {
		return false, dblog.BadWatermarkType
	}

	return true, dblog.WatermarkType(strVal)
}

func (s *signalTable) makeWatermarkQuery() string {
	query := `INSERT INTO "%s"."%s" (table_schema, table_name, transfer_id, mark, mark_type, low_bound)
			  VALUES (($1), ($2), ($3), ($4), ($5), ($6))
			  ON CONFLICT (table_schema, table_name, transfer_id, mark_type)
			  DO UPDATE
			  SET mark = EXCLUDED.mark,
				  low_bound = EXCLUDED.low_bound;`

	return fmt.Sprintf(query, s.schemaName, SignalTableName)
}

func (s *signalTable) readLowBound(ctx context.Context, tableID abstract.TableID) ([]string, error) {
	query := s.resolveLowBoundQuery()
	var lowBoundStr string
	err := s.conn.QueryRow(ctx, query, tableID.Namespace, tableID.Name, s.transferID, dblog.SuccessWatermarkType).Scan(&lowBoundStr)
	if xerrors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, xerrors.Errorf("failed to read low bound for %s: %w", tableID.Fqtn(), err)
	}
	lowBound, err := dblog.ConvertStringToArray(lowBoundStr)
	if err != nil {
		return nil, backoff.Permanent(xerrors.Errorf("failed to decode low bound for %s: %w", tableID.Fqtn(), err))
	}
	return lowBound, nil
}

func (s *signalTable) resolveLowBoundQuery() string {
	query := `SELECT low_bound FROM "%s"."%s"
              WHERE table_schema = ($1)
              	AND table_name = ($2)
                AND transfer_id = ($3)
              	AND mark_type = ($4);`

	return fmt.Sprintf(query, s.schemaName, SignalTableName)
}

// HasLegacySnapshotWatermarks checks the initialized signal table for the
// transfer-scoped start or checkpoint of a legacy snapshot.
func HasLegacySnapshotWatermarks(ctx context.Context, conn *pgxpool.Pool, schemaName string, transferID string) (bool, error) {
	table := (pgx.Identifier{schemaName, SignalTableName}).Sanitize()
	query := `SELECT EXISTS (SELECT 1 FROM ` + table + ` WHERE transfer_id = $1 AND mark_type IN ($2, $3))`
	var hasWatermarks bool
	err := conn.QueryRow(ctx, query, transferID, dblog.LowWatermarkType, dblog.SuccessWatermarkType).Scan(&hasWatermarks)
	return hasWatermarks, err
}

func DeleteWatermarks(ctx context.Context, conn *pgxpool.Pool, schemaName string, transferID string) error {
	signalTableExist, err := signalTableExist(ctx, conn, schemaName)
	if err != nil {
		return xerrors.Errorf("signal table check query failed err: %w", err)
	}
	if signalTableExist {
		query := deleteWatermarksQuery(schemaName)
		_, err := conn.Exec(ctx, query, transferID)
		if err != nil {
			return xerrors.Errorf("failed to delete watermarks err: %w", err)
		}
	}

	return err
}

func deleteWatermarksQuery(schemaName string) string {
	query := `DELETE FROM "%s"."%s" WHERE transfer_id = ($1);`
	return fmt.Sprintf(query, schemaName, SignalTableName)
}

func signalTableExist(ctx context.Context, conn *pgxpool.Pool, schemaName string) (bool, error) {
	query := `SELECT EXISTS (
		SELECT 1 
		FROM information_schema.tables 
		WHERE table_schema = $1 
		AND table_name = $2
	   );`

	var exist bool
	if err := conn.QueryRow(ctx, query, schemaName, SignalTableName).Scan(&exist); err != nil {
		return false, err
	}

	return true, nil
}
