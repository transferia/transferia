package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/cenkalti/backoff/v4"
	mysql_driver "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-sql-driver/mysql"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/providers/mysql/schemacopy"
	mysql_unmarshaller_snapshot "github.com/transferia/transferia/pkg/providers/mysql/unmarshaller/snapshot"
	"go.ytsaurus.tech/library/go/core/log"
)

func makeMapColNameToColTypeName(ctx context.Context, tx Queryable, tableName string) (map[string]string, error) {
	colNameToColTypeName := map[string]string{}

	rowsCol, err := tx.QueryContext(
		ctx,
		"SELECT a.column_name, a.column_type FROM information_schema.columns a WHERE a.TABLE_NAME = ?;",
		tableName,
	)
	if err != nil {
		return nil, xerrors.Errorf("unable to select column types: %w", err)
	}

	for rowsCol.Next() {
		var columnName, columnType string
		if err := rowsCol.Scan(&columnName, &columnType); err != nil {
			return nil, xerrors.Errorf("unable to parse column info row: %w", err)
		}
		colNameToColTypeName[columnName] = columnType
	}

	if err := rowsCol.Close(); err != nil {
		return nil, xerrors.Errorf("unable to close column info rows: %w", err)
	}
	return colNameToColTypeName, nil
}

func makeArrColsNames(tableSchema []abstract.ColSchema) []string {
	colsNames := make([]string, len(tableSchema))
	for i, col := range tableSchema {
		colsNames[i] = col.ColumnName
	}
	return colsNames
}

func calcChunkSize(totalRows uint64, totalSize uint64, initialChunkSize uint64) uint64 {
	chunkSize := initialChunkSize
	if totalRows != 0 {
		desiredChunk := uint64(float64(totalRows) / (float64(totalSize) / float64(50*1024*1024)))
		chunkSize = uint64(100000)
		if desiredChunk < chunkSize && totalSize != 0 {
			if desiredChunk < 100 {
				chunkSize = 100
			} else {
				chunkSize = desiredChunk
			}
		}
	}
	return chunkSize
}

func estimateTableRows(ctx context.Context, db Queryable, table abstract.TableID) (uint64, error) {
	var count uint64
	err := db.QueryRowContext(ctx, `
		SELECT COALESCE(TABLE_ROWS, 0)
		FROM information_schema.tables
		WHERE TABLE_NAME = ? AND table_schema = ?`, table.Name, table.Namespace).Scan(&count)
	if err != nil {
		return 0, xerrors.Errorf("unable to select table rows count: %w", err)
	}
	return count, nil
}

func getTableRowsCountTableDataSizeInBytes(ctx context.Context, tx Queryable, table abstract.TableDescription) (uint64, uint64, error) {
	tableRowsCount, err := estimateTableRows(ctx, tx, table.ID())
	if err != nil {
		return 0, 0, err
	}

	var tableDataSizeInBytes uint64
	err = tx.
		QueryRowContext(ctx, `
		SELECT
			COALESCE(data_length, 0)
		FROM information_schema.tables
		WHERE TABLE_NAME = ? AND table_schema = ?`, table.Name, table.Schema).
		Scan(&tableDataSizeInBytes)
	if err != nil {
		return 0, 0, xerrors.Errorf("unable to select table data size: %w", err)
	}

	return tableRowsCount, tableDataSizeInBytes, nil
}

//---------------------------------------------------------------------------------------------------------------------
// SQL utils
//
// We intentionally not to sanitize sql, bcs tableNames taken from information_schema
// and here are direct substring from user: 'table.Filter'
//
// User acts with db, where he has access.
// If user can break his db this way - he is evil Pinocchio

func buildSelectQuery(table abstract.TableDescription, tableSchema []abstract.ColSchema) string {
	colNames := MakeArrBacktickedColumnNames(&tableSchema)

	resultQuery := fmt.Sprintf(
		"SELECT %v FROM `%v`.`%v` ",
		strings.Join(colNames, ", "),
		table.Schema,
		table.Name,
	)

	if table.Filter != "" {
		if IsPartition(table.Filter) {
			// we use partition-by sharding mechanism, to query exact partition there is no need to use `where` key-word
			// see: https://stackoverflow.com/questions/14112283/how-to-select-rows-from-partition-in-mysql
			resultQuery += string(table.Filter)
		} else {
			resultQuery += " WHERE " + string(table.Filter)
		}
	}
	if table.Offset != 0 {
		resultQuery += fmt.Sprintf(" OFFSET %d", table.Offset)
	}

	return resultQuery
}

func IsPartition(filter abstract.WhereStatement) bool {
	return strings.HasPrefix(string(filter), "PARTITION")
}

func MakeArrBacktickedColumnNames(tableSchema *[]abstract.ColSchema) []string {
	colNames := make([]string, len(*tableSchema))
	for idx, col := range *tableSchema {
		colNames[idx] = fmt.Sprintf("`%s`", col.ColumnName)
	}
	return colNames
}

func OrderByPrimaryKeys(tableSchema []abstract.ColSchema, direction string) (string, error) {
	var keys []string
	for _, col := range tableSchema {
		if col.PrimaryKey {
			keys = append(keys, fmt.Sprintf("`%s` %s", col.ColumnName, direction))
		}
	}
	if len(keys) == 0 {
		return "", xerrors.New("No primary key columns found")
	}
	return " ORDER BY " + strings.Join(keys, ","), nil
}

//---------------------------------------------------------------------------------------------------------------------

type sqlRows interface {
	ColumnTypes() ([]*sql.ColumnType, error)
	Next() bool
	Scan(dest ...interface{}) error
}

func prepareArrayWithTypes(rows sqlRows, colNameToColTypeName map[string]string, location *time.Location) ([]interface{}, error) {
	columnTypesFromQuery, err := rows.ColumnTypes()
	if err != nil {
		return nil, err
	}
	result := make([]interface{}, len(columnTypesFromQuery))
	for i := range columnTypesFromQuery {
		result[i] = mysql_unmarshaller_snapshot.NewValueReceiver(
			columnTypesFromQuery[i],
			colNameToColTypeName[columnTypesFromQuery[i].Name()],
			location)
	}
	return result, nil
}

func pushCreateTable(ctx context.Context, tx Queryable, table abstract.TableID, st time.Time, pusher abstract.Pusher) error {
	var tableName string
	var statement string
	query := fmt.Sprintf("SHOW CREATE TABLE `%v`.`%v`;", table.Namespace, table.Name)
	if err := tx.QueryRowContext(ctx, query).Scan(&tableName, &statement); err != nil {
		return xerrors.Errorf("unable to get create table statement: %w", err)
	}
	var mode string
	if err := tx.QueryRowContext(ctx, "SELECT @@SESSION.sql_mode").Scan(&mode); err != nil {
		return xerrors.Errorf("read SQL mode: %w", err)
	}
	statement, err := schemacopy.BaseTableDDL(table.Namespace, table.Name, statement, mode)
	if err != nil {
		return xerrors.Errorf("prepare base table DDL: %w", err)
	}
	item := new(abstract.ChangeItem)
	item.CommitTime = uint64(st.UnixNano())
	item.Kind = abstract.DDLKind
	item.Schema = table.Namespace
	item.Table = tableName
	item.ColumnValues = []interface{}{statement}
	if err := pushCreateTableDDL(item, pusher); err != nil {
		return xerrors.Errorf("unable to apply create table DDL for %s.%s: %w", table.Namespace, table.Name, err)
	}
	return nil
}

const (
	tableAlreadyExistsErrorCode      = uint16(1050)
	tableOrViewNotExistsErrorCode    = uint16(1146)
	routineAlreadyExistsErrorCode    = uint16(1304)
	triggerAlreadyExistsErrorCode    = uint16(1359)
	foreignKeyAlreadyExistsErrorCode = uint16(1826)
)

func pushCreateTableDDL(item *abstract.ChangeItem, pusher abstract.Pusher) error {
	for attempt := 0; attempt < 2; attempt++ {
		err := pusher([]abstract.ChangeItem{*item})
		if err == nil || isSchemaObjectAlreadyExistsError(err) {
			return nil
		}
		if attempt == 0 && IsErrorCode(err, tableOrViewNotExistsErrorCode) {
			continue
		}
		logger.Log.Warnf("Unable to apply ddl:\n%v\nerr:%v", item.ColumnValues[0], err)
		return xerrors.Errorf("unable to apply DDL for table %v: %w", item.Table, err)
	}
	return nil
}

func isSchemaObjectAlreadyExistsError(err error) bool {
	return IsErrorCode(err, tableAlreadyExistsErrorCode) ||
		IsErrorCode(err, ErrCodeDupKeyName) ||
		IsErrorCode(err, routineAlreadyExistsErrorCode) ||
		IsErrorCode(err, triggerAlreadyExistsErrorCode) ||
		IsErrorCode(err, foreignKeyAlreadyExistsErrorCode)
}

// fileOffset for next file we add this number to LSN
const fileOffset = 1_000_000_000_000

func CalculateLSN(file string, pos uint64) uint64 {
	parts := strings.Split(file, ".")
	if len(parts) <= 1 {
		return fileOffset + pos
	}
	fIdx, _ := strconv.Atoi(parts[1])
	return uint64(fIdx*fileOffset) + pos
}

func beginROTransaction(s *Storage) (tx *sql.Tx, closeFunc func(), err error) {
	ctx := context.TODO()
	var conn *sql.Conn
	conn, err = s.DB.Conn(ctx)
	if err != nil {
		return nil, nil, xerrors.Errorf("Failed to open a read-only transaction: %w", err)
	}

	tx, err = conn.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  true,
	})
	if IsErrorCode(err, ErrCodeSyntax) {
		logger.Log.Warn("set readonly failed with `1064`-code, probably protocol mismatch, retry without it")
		// for single-store compatibility, see: https://docs.singlestore.com/cloud/reference/sql-reference/operational-commands/show-replication-status/
		tx, err = conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	}
	if err != nil {
		if err := conn.Close(); err != nil {
			logger.Log.Errorf("Failed to close connection: %v", err)
		}
		return nil, nil, xerrors.Errorf("Failed to open a read-only transaction: %w", err)
	}

	return tx, func() {
		if err := tx.Commit(); err != nil {
			logger.Log.Errorf("Failed to commit transaction: %v", err)
		}
		if err := conn.Close(); err != nil {
			logger.Log.Errorf("Failed to close connection: %v", err)
		}
	}, nil
}

func IsGtidModeEnabled(storage *Storage, flavor string) (bool, error) {
	return isGtidModeEnabled(context.Background(), storage.DB, flavor)
}

func isGtidModeEnabled(ctx context.Context, tx Queryable, flavor string) (bool, error) {
	if flavor == mysql_driver.MariaDBFlavor {
		return true, nil
	}

	var gtidMode string
	if err := tx.QueryRowContext(ctx, "SELECT @@GLOBAL.GTID_MODE;").Scan(&gtidMode); err != nil {
		return false, xerrors.Errorf("Can't select gtid mode: %w", err)
	}
	return strings.ToLower(gtidMode) == "on", nil
}

const versionQuery = "SHOW VARIABLES LIKE '%version%';"

func CheckMySQLVersion(storage *Storage) (string, string, error) {
	return readMySQLVersion(context.Background(), storage.DB)
}

// DBLog reads the version on the session holding the schema's metadata locks.
// Only the pool can replace a broken connection. A pinned session must return
// the original error so the caller can restart the transaction.
func readMySQLVersion(ctx context.Context, q Queryable) (string, string, error) {
	_, pooled := q.(*sql.DB)
	rows, err := backoff.RetryNotifyWithData(
		func() (*sql.Rows, error) {
			rows, err := q.QueryContext(ctx, versionQuery)
			lostConnection := xerrors.Is(err, driver.ErrBadConn) || xerrors.Is(err, mysql.ErrInvalidConn) ||
				xerrors.Is(err, mysql.ErrPktSync) || xerrors.Is(err, mysql.ErrPktSyncMul)
			if xerrors.Is(err, sql.ErrTxDone) || xerrors.Is(err, sql.ErrConnDone) || (!pooled && lostConnection) {
				err = backoff.Permanent(err)
			}
			return rows, err
		},
		backoff.WithContext(backoff.NewExponentialBackOff(backoff.WithMaxElapsedTime(time.Minute)), ctx),
		func(err error, d time.Duration) {
			msg := fmt.Sprintf("Unable to check version, will retry after %s", d.String())
			logger.Log.Warn(msg, log.Error(err))
		},
	)
	if err != nil {
		return "", "", xerrors.Errorf("unable to check version: %w", err)
	}
	return scanMySQLVersion(rows)
}

func scanMySQLVersion(rows *sql.Rows) (string, string, error) {
	defer rows.Close()
	for rows.Next() {
		var name, val string
		if err := rows.Scan(&name, &val); err != nil {
			return "", "", xerrors.Errorf("unable to parse version variable: %w", err)
		}
		if name == "version" {
			logger.Log.Infof("MySQL version is %v", val)
			val = strings.ToLower(val)
			if strings.Contains(val, "mariadb") {
				return mysql_driver.MariaDBFlavor, val, nil
			}
			return mysql_driver.MySQLFlavor, val, nil
		}
	}
	if err := rows.Err(); err != nil {
		return "", "", xerrors.Errorf("unable to read version: %w", err)
	}
	return mysql_driver.MySQLFlavor, "", nil
}
