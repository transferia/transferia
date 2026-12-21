package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"github.com/DATA-DOG/go-sqlmock"
	mysql_driver "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	metrics_mock "github.com/transferia/transferia/library/go/core/metrics/mock"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/stats"
	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/yt/go/schema"
)

//--------------------------------------------------------------------------------------------------------------------

const (
	_      = iota // ignore first value by assigning to blank identifier
	KB int = 1 << (10 * iota)
	MB
	GB
	TB
)

//---------------------------------------------------------------------------------------------------------------------

type MockLoggerCounters struct {
	ErrorfCounter  int
	ExpectedErrorf int
}

type MockLogger struct {
	prevLog  *log.Logger
	counters *MockLoggerCounters
}

func newTestSourceStats() (*stats.SourceStats, *metrics_mock.Registry) {
	registry := metrics_mock.NewRegistry(metrics_mock.NewRegistryOpts())
	return stats.NewSourceStats(registry), registry
}

func (l *MockLogger) SetExpectedErrorf(expectedErrorf int) {
	l.counters.ExpectedErrorf = expectedErrorf
}

func (l MockLogger) Trace(_ string, _ ...log.Field) {}
func (l MockLogger) Debug(_ string, _ ...log.Field) {}
func (l MockLogger) Info(_ string, _ ...log.Field)  {}
func (l MockLogger) Warn(_ string, _ ...log.Field)  {}
func (l MockLogger) Error(_ string, _ ...log.Field) {}
func (l MockLogger) Fatal(_ string, _ ...log.Field) {}

func (l MockLogger) Tracef(_ string, _ ...interface{}) {}
func (l MockLogger) Debugf(_ string, _ ...interface{}) {}
func (l MockLogger) Infof(_ string, _ ...interface{})  {}
func (l MockLogger) Warnf(_ string, _ ...interface{})  {}
func (l MockLogger) Errorf(_ string, _ ...interface{}) { l.counters.ErrorfCounter++ }
func (l MockLogger) Fatalf(_ string, _ ...interface{}) {}

func (l MockLogger) Fmt() log.Fmt                 { return MockLogger{} }
func (l MockLogger) Structured() log.Structured   { return MockLogger{} }
func (l MockLogger) Logger() log.Logger           { return MockLogger{} }
func (l MockLogger) WithName(_ string) log.Logger { return MockLogger{} }

func (l MockLogger) Check(t *testing.T) {
	require.Equal(t, l.counters.ErrorfCounter, l.counters.ExpectedErrorf)
}

func (l *MockLogger) SetMockLogger() {
	l.prevLog = &logger.Log
	logger.Log = *l
}

func (l *MockLogger) ResetLoggerBack() {
	if l.prevLog != nil {
		logger.Log = *l.prevLog
		l.prevLog = nil
	}
}

//---------------------------------------------------------------------------------------------------------------------

type sqlMockWrapper struct {
	mock sqlmock.Sqlmock

	db   *sql.DB
	conn *sql.Conn
	tx   *sql.Tx
}

func (m *sqlMockWrapper) PrepareTx() error {
	return nil
}

func (m *sqlMockWrapper) Close() {
	if m.tx != nil {
		_ = m.tx.Commit()
	}
	if m.conn != nil {
		_ = m.conn.Close()
	}
	_ = m.db.Close()
}

func makeTxMock() (*sqlMockWrapper, error) {
	ctx := context.Background()

	mockObj := new(sqlMockWrapper)

	var err error
	mockObj.db, mockObj.mock, err = sqlmock.New()
	if err != nil {
		return nil, err
	}

	mockObj.mock.ExpectBegin()

	mockObj.conn, err = mockObj.db.Conn(ctx)
	if err != nil {
		_ = mockObj.db.Close()
		return nil, err
	}

	mockObj.tx, err = mockObj.conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		err := mockObj.conn.Close()
		_ = mockObj.db.Close()
		return nil, err
	}
	return mockObj, nil
}

//--------------------------------------------------------------------------------------------------------------------

type SQLRowsMock struct {
	ExpectedCallsNext int
	Index             int
	ColTypes          []*sql.ColumnType
	err               *string
	rowsFunc          func() []interface{}
}

func (m SQLRowsMock) ColumnTypes() ([]*sql.ColumnType, error) {
	if m.err == nil {
		return m.ColTypes, nil
	} else {
		return m.ColTypes, xerrors.Errorf("%s", *m.err)
	}
}

func (m *SQLRowsMock) Next() bool {
	result := m.Index != m.ExpectedCallsNext
	m.Index++
	return result
}

func (m *SQLRowsMock) Scan(toScan ...interface{}) error {
	if m.rowsFunc != nil {
		rows := m.rowsFunc()
		copy(toScan, rows)
	}
	return nil
}

//--------------------------------------------------------------------------------------------------------------------

func makeSQLColumnType(colName string, scanType reflect.Type) *sql.ColumnType {
	var colType sql.ColumnType

	fieldName := reflect.ValueOf(&colType).Elem().FieldByName("name")
	fieldName = reflect.NewAt(fieldName.Type(), unsafe.Pointer(fieldName.UnsafeAddr())).Elem()
	fieldName.SetString(colName)

	fieldScanType := reflect.ValueOf(&colType).Elem().FieldByName("scanType")
	fieldScanType = reflect.NewAt(fieldScanType.Type(), unsafe.Pointer(fieldScanType.UnsafeAddr())).Elem()
	fieldScanType.Set(reflect.ValueOf(scanType))

	return &colType
}

func Test_makeMapColNameToColTypeName(t *testing.T) {
	mockWrapper, err := makeTxMock()
	require.NoError(t, err)
	defer mockWrapper.Close()

	rows := sqlmock.NewRows([]string{"column_name", "column_type"}).
		AddRow("myColName0", "myColType0").
		AddRow("myColName1", "myColType1")

	mockWrapper.mock.ExpectQuery(
		"SELECT a.column_name, a.column_type FROM information_schema.columns a WHERE a.TABLE_NAME = \\?;",
	).WithArgs("myTable").WillReturnRows(rows)

	result, err := makeMapColNameToColTypeName(context.Background(), mockWrapper.tx, "myTable")
	require.NoError(t, err)
	require.Equal(t, result, map[string]string{"myColName0": "myColType0", "myColName1": "myColType1"})
}

func Test_makeArrColsNames(t *testing.T) {
	tableSchema := []abstract.ColSchema{
		{ColumnName: "a"},
		{ColumnName: "b"},
		{ColumnName: "c"},
	}
	colNames := makeArrColsNames(tableSchema)
	require.Equal(t, colNames, []string{"a", "b", "c"})
}

func Test_calcChunkSize(t *testing.T) {
	require.Equal(t, uint64(100000), calcChunkSize(0, uint64(10*MB), 100*1000))

	require.Equal(t, uint64(100000), calcChunkSize(999999, uint64(100*KB), 100*1000))
	require.Equal(t, uint64(100000), calcChunkSize(999999, uint64(1*MB), 100*1000))
	require.Equal(t, uint64(100000), calcChunkSize(999999, uint64(10*MB), 100*1000))
	require.Equal(t, uint64(100000), calcChunkSize(999999, uint64(100*MB), 100*1000))
	require.Equal(t, uint64(48828), calcChunkSize(999999, uint64(1*GB), 100*1000))
	require.Equal(t, uint64(4882), calcChunkSize(999999, uint64(10*GB), 100*1000))
	require.Equal(t, uint64(488), calcChunkSize(999999, uint64(100*GB), 100*1000))
	require.Equal(t, uint64(100), calcChunkSize(999999, uint64(1*TB), 100*1000))

	require.Equal(t, uint64(100000), calcChunkSize(499999, uint64(10*MB), 100*1000))
	require.Equal(t, uint64(100000), calcChunkSize(499999, uint64(100*MB), 100*1000))
	require.Equal(t, uint64(24414), calcChunkSize(499999, uint64(1*GB), 100*1000))
	require.Equal(t, uint64(2441), calcChunkSize(499999, uint64(10*GB), 100*1000))
}

func Test_getTableRowsCountTableDataSizeInBytes(t *testing.T) {
	mockWrapper, err := makeTxMock()
	require.NoError(t, err)
	defer mockWrapper.Close()

	rows0 := sqlmock.NewRows([]string{"TABLE_ROWS"}).
		AddRow(123)

	mockWrapper.mock.ExpectQuery(`
		SELECT
			COALESCE\(TABLE_ROWS, 0\)
		FROM information_schema.tables
		WHERE TABLE_NAME = \? AND table_schema = \?`,
	).WithArgs("myTableName", "myDatabaseName").WillReturnRows(rows0)

	rows1 := sqlmock.NewRows([]string{"data_length"}).
		AddRow(234)

	mockWrapper.mock.ExpectQuery(`
		SELECT
			COALESCE\(data_length, 0\)
		FROM information_schema.tables
		WHERE TABLE_NAME = \? AND table_schema = \?`,
	).WithArgs("myTableName", "myDatabaseName").WillReturnRows(rows1)

	table := abstract.TableDescription{Name: "myTableName", Schema: "myDatabaseName"}

	tableRowsCount, tableDataSizeInBytes, err := getTableRowsCountTableDataSizeInBytes(context.Background(), mockWrapper.tx, table)
	require.NoError(t, err)

	require.Equal(t, tableRowsCount, uint64(123))
	require.Equal(t, tableDataSizeInBytes, uint64(234))
}

//---------------------------------------------------------------------------------------------------------------------

func Test_buildSelectQuery(t *testing.T) {
	table00 := abstract.TableDescription{Schema: "db", Name: "tableName", Filter: "", Offset: 0}
	tableSchema00 := []abstract.ColSchema{
		{ColumnName: "col1"},
		{ColumnName: "col2"},
		{ColumnName: "col2"},
	}
	query00 := buildSelectQuery(table00, tableSchema00)
	require.Equal(t, query00, "SELECT `col1`, `col2`, `col2` FROM `db`.`tableName` ")

	//---

	table01 := abstract.TableDescription{Schema: "db", Name: "tableName", Filter: "1=1", Offset: 1}
	tableSchema01 := []abstract.ColSchema{
		{ColumnName: "col1"},
		{ColumnName: "col2"},
		{ColumnName: "col2"},
	}
	query01 := buildSelectQuery(table01, tableSchema01)
	require.Equal(t, query01, "SELECT `col1`, `col2`, `col2` FROM `db`.`tableName`  WHERE 1=1 OFFSET 1")
}

func Test_orderByPrimaryKeys(t *testing.T) {
	tableSchema := []abstract.ColSchema{
		{ColumnName: "colName1", PrimaryKey: true},
		{ColumnName: "colName2", PrimaryKey: true},
		{ColumnName: "colName3", PrimaryKey: false},
	}
	result0, _ := OrderByPrimaryKeys(tableSchema, "ASC")
	require.Equal(t, result0, " ORDER BY `colName1` ASC,`colName2` ASC")
	result1, _ := OrderByPrimaryKeys(tableSchema, "DESC")
	require.Equal(t, result1, " ORDER BY `colName1` DESC,`colName2` DESC")
}

//--------------------------------------------------------------------------------------------------------------------

func Test_prepareArrayWithTypes_00(t *testing.T) {
	var myInt int
	var myString string
	var myUint64 uint64

	var sqlRowsMock SQLRowsMock
	sqlRowsMock.ColTypes = append(sqlRowsMock.ColTypes, makeSQLColumnType("colName1", reflect.TypeOf(myInt)))
	sqlRowsMock.ColTypes = append(sqlRowsMock.ColTypes, makeSQLColumnType("colName2", reflect.TypeOf(myString)))
	sqlRowsMock.ColTypes = append(sqlRowsMock.ColTypes, makeSQLColumnType("colName3", reflect.TypeOf(myUint64)))

	colNameToColTypeName := map[string]string{
		"colName1": "int(10) unsigned",
		"colName2": "text",
		"colName3": "bigint(20) unsigned",
	}

	arr, err := prepareArrayWithTypes(&sqlRowsMock, colNameToColTypeName, time.Local)
	require.NoError(t, err)

	require.Equal(t, len(arr), 3)
	require.Equal(t, "*int", fmt.Sprintf("%T", arr[0]))
	require.Equal(t, "*string", fmt.Sprintf("%T", arr[1]))
	require.Equal(t, "*uint64", fmt.Sprintf("%T", arr[2]))
}

func Test_prepareArrayWithTypes_01(t *testing.T) {
	var myInt int
	var myString string
	var myUint64 uint64

	var sqlRowsMock SQLRowsMock
	errorForSQLRows := "test"
	sqlRowsMock.err = &errorForSQLRows
	sqlRowsMock.ColTypes = append(sqlRowsMock.ColTypes, makeSQLColumnType("colName1", reflect.TypeOf(myInt)))
	sqlRowsMock.ColTypes = append(sqlRowsMock.ColTypes, makeSQLColumnType("colName2", reflect.TypeOf(myString)))
	sqlRowsMock.ColTypes = append(sqlRowsMock.ColTypes, makeSQLColumnType("colName3", reflect.TypeOf(myUint64)))

	colNameToColTypeName := map[string]string{
		"colName1": "int(10) unsigned",
		"colName2": "text",
		"colName3": "bigint(20) unsigned",
	}

	arr, err := prepareArrayWithTypes(&sqlRowsMock, colNameToColTypeName, time.Local)
	require.Error(t, err, "test")
	require.Equal(t, len(arr), 0)
}

func Test_pushDropAndCreateDDL(t *testing.T) {
	mockWrapper, err := makeTxMock()
	require.NoError(t, err)
	defer mockWrapper.Close()

	rows := sqlmock.NewRows([]string{"table_name", "ddl"}).
		AddRow("myTableName", "CREATE TABLE myTableName (id INT PRIMARY KEY)")

	mockWrapper.mock.ExpectQuery(
		"SHOW CREATE TABLE `db`.`myTable`;",
	).WillReturnRows(rows)
	mockWrapper.mock.ExpectQuery("SELECT @@SESSION.sql_mode").WillReturnRows(sqlmock.NewRows([]string{"mode"}).AddRow(""))

	var finalChangeItems []abstract.ChangeItem
	commitTime := time.Now()

	err = pushCreateTable(
		context.Background(),
		mockWrapper.tx,
		abstract.TableID{Namespace: "db", Name: "myTable"},
		commitTime,
		func(changeItems []abstract.ChangeItem) error {
			finalChangeItems = changeItems
			return nil
		},
	)
	require.NoError(t, err)

	expectedChangeItems := []abstract.ChangeItem{
		{
			CommitTime:   uint64(commitTime.UnixNano()),
			Schema:       "db",
			Table:        "myTableName",
			Kind:         abstract.DDLKind,
			ColumnValues: []interface{}{"CREATE TABLE IF NOT EXISTS myTableName (id INT PRIMARY KEY)"},
		},
	}
	require.Equal(t, finalChangeItems, expectedChangeItems)
}

func Test_readRowsAndPushByChunks_00(t *testing.T) {
	var myInt int
	var myString string
	var myUint64 uint64

	var sqlRowsMock SQLRowsMock
	sqlRowsMock.ExpectedCallsNext = 3
	sqlRowsMock.ColTypes = append(sqlRowsMock.ColTypes, makeSQLColumnType("colName1", reflect.TypeOf(myInt)))
	sqlRowsMock.ColTypes = append(sqlRowsMock.ColTypes, makeSQLColumnType("colName2", reflect.TypeOf(myString)))
	sqlRowsMock.ColTypes = append(sqlRowsMock.ColTypes, makeSQLColumnType("colName3", reflect.TypeOf(myUint64)))

	st := time.Now()
	table := abstract.TableDescription{Name: "myTableName", Schema: "myDatabaseName"}
	currTableSchema := abstract.NewTableSchema([]abstract.ColSchema{
		{ColumnName: "a", DataType: schema.TypeInt32.String()},
		{ColumnName: "b", DataType: schema.TypeString.String()},
		{ColumnName: "c", DataType: schema.TypeInt64.String()},
	})
	colNameToColTypeName := map[string]string{
		"colName1": "int(10) unsigned",
		"colName2": "text",
		"colName3": "bigint(20) unsigned",
	}

	pusherCalls := 0
	sourceStats, registry := newTestSourceStats()
	var bytesRead uint64

	err := readRowsAndPushByChunks(
		time.Local,
		&sqlRowsMock,
		st,
		table,
		currTableSchema,
		colNameToColTypeName,
		1,
		0,
		(&Storage{}).snapshotRowDecoder(),
		sourceStats,
		func(input []abstract.ChangeItem) error {
			pusherCalls++
			for _, item := range input {
				bytesRead += item.Size.Read
			}
			return nil
		})
	require.NoError(t, err)
	require.Equal(t, pusherCalls, 3)
	bytesMetric, ok := registry.GetCounter("publisher.data.bytes")
	require.True(t, ok)
	require.Equal(t, int64(bytesRead), bytesMetric.Value.Load())
	changeItemsMetric, ok := registry.GetCounter("publisher.data.changeitems")
	require.True(t, ok)
	require.Equal(t, int64(3), changeItemsMetric.Value.Load())
}

func TestReadRowsAndPushByChunksEmptyResultDoesNotChangeMetrics(t *testing.T) {
	var value int
	rows := &SQLRowsMock{
		ExpectedCallsNext: 0,
		ColTypes:          []*sql.ColumnType{makeSQLColumnType("value", reflect.TypeOf(value))},
	}
	table := abstract.TableDescription{Name: "table", Schema: "database"}
	tableSchema := abstract.NewTableSchema([]abstract.ColSchema{
		{ColumnName: "value", DataType: schema.TypeInt32.String()},
	})
	sourceStats, registry := newTestSourceStats()

	err := readRowsAndPushByChunks(
		time.Local,
		rows,
		time.Now(),
		table,
		tableSchema,
		map[string]string{"value": "int"},
		1,
		0,
		(&Storage{}).snapshotRowDecoder(),
		sourceStats,
		func(input []abstract.ChangeItem) error {
			require.Empty(t, input)
			return nil
		},
	)

	require.NoError(t, err)
	bytesMetric, ok := registry.GetCounter("publisher.data.bytes")
	require.True(t, ok)
	require.Zero(t, bytesMetric.Value.Load())
	changeItemsMetric, ok := registry.GetCounter("publisher.data.changeitems")
	require.True(t, ok)
	require.Zero(t, changeItemsMetric.Value.Load())
}

func Test_readRowsAndPushByChunks_01(t *testing.T) {
	var myInt int
	var myString string
	var myUint64 uint64

	var sqlRowsMock SQLRowsMock
	sqlRowsMock.ExpectedCallsNext = 3
	sqlRowsMock.ColTypes = append(sqlRowsMock.ColTypes, makeSQLColumnType("colName1", reflect.TypeOf(myInt)))
	sqlRowsMock.ColTypes = append(sqlRowsMock.ColTypes, makeSQLColumnType("colName2", reflect.TypeOf(myString)))
	sqlRowsMock.ColTypes = append(sqlRowsMock.ColTypes, makeSQLColumnType("colName3", reflect.TypeOf(myUint64)))

	st := time.Now()
	table := abstract.TableDescription{Name: "myTableName", Schema: "myDatabaseName"}
	currTableSchema := abstract.NewTableSchema([]abstract.ColSchema{
		{ColumnName: "a", DataType: schema.TypeInt32.String()},
		{ColumnName: "b", DataType: schema.TypeString.String()},
		{ColumnName: "c", DataType: schema.TypeInt64.String()},
	})
	colNameToColTypeName := map[string]string{
		"colName1": "int(10) unsigned",
		"colName2": "text",
		"colName3": "bigint(20) unsigned",
	}

	pusherCalls := 0

	err := readRowsAndPushByChunks(
		time.Local,
		&sqlRowsMock,
		st,
		table,
		currTableSchema,
		colNameToColTypeName,
		2,
		0,
		(&Storage{}).snapshotRowDecoder(),
		nil,
		func(input []abstract.ChangeItem) error {
			pusherCalls++
			return nil
		})
	require.NoError(t, err)
	require.Equal(t, pusherCalls, 2)
}

func Test_readRowsAndPushByChunks_BySize(t *testing.T) {
	var myInt int
	var myString string
	var myUint64 uint64

	var sqlRowsMock SQLRowsMock
	sqlRowsMock.rowsFunc = func() []interface{} {
		return []interface{}{
			123,
			strings.Repeat("_long-string_", 1024*1024), // ~15 MiB of data
			uint64(123),
		}
	}
	sqlRowsMock.ExpectedCallsNext = 3
	sqlRowsMock.ColTypes = append(sqlRowsMock.ColTypes, makeSQLColumnType("colName1", reflect.TypeOf(myInt)))
	sqlRowsMock.ColTypes = append(sqlRowsMock.ColTypes, makeSQLColumnType("colName2", reflect.TypeOf(myString)))
	sqlRowsMock.ColTypes = append(sqlRowsMock.ColTypes, makeSQLColumnType("colName3", reflect.TypeOf(myUint64)))

	st := time.Now()
	table := abstract.TableDescription{Name: "myTableName", Schema: "myDatabaseName"}
	currTableSchema := abstract.NewTableSchema([]abstract.ColSchema{
		{ColumnName: "a", DataType: schema.TypeInt32.String()},
		{ColumnName: "b", DataType: schema.TypeString.String()},
		{ColumnName: "c", DataType: schema.TypeInt64.String()},
	})
	colNameToColTypeName := map[string]string{
		"colName1": "int(10) unsigned",
		"colName2": "text",
		"colName3": "bigint(20) unsigned",
	}

	pusherCalls := 0
	sourceStats, _ := newTestSourceStats()

	err := readRowsAndPushByChunks(
		time.Local,
		&sqlRowsMock,
		st,
		table,
		currTableSchema,
		colNameToColTypeName,
		200,
		0,
		(&Storage{}).snapshotRowDecoder(),
		sourceStats,
		func(input []abstract.ChangeItem) error {
			pusherCalls++
			return nil
		})
	require.NoError(t, err)
	require.Equal(t, pusherCalls, 2)
}

func TestReadRowsAndPushByChunksCountsChangeItemsBeforePush(t *testing.T) {
	var value int
	rows := &SQLRowsMock{
		ExpectedCallsNext: 1,
		ColTypes:          []*sql.ColumnType{makeSQLColumnType("value", reflect.TypeOf(value))},
	}
	table := abstract.TableDescription{Name: "table", Schema: "database"}
	tableSchema := abstract.NewTableSchema([]abstract.ColSchema{
		{ColumnName: "value", DataType: schema.TypeInt32.String()},
	})
	sourceStats, registry := newTestSourceStats()
	expectedErr := xerrors.New("push failed")

	err := readRowsAndPushByChunks(
		time.Local,
		rows,
		time.Now(),
		table,
		tableSchema,
		map[string]string{"value": "int"},
		1,
		0,
		(&Storage{}).snapshotRowDecoder(),
		sourceStats,
		func(input []abstract.ChangeItem) error {
			return expectedErr
		},
	)

	require.ErrorIs(t, err, expectedErr)
	changeItemsMetric, ok := registry.GetCounter("publisher.data.changeitems")
	require.True(t, ok)
	require.Equal(t, int64(1), changeItemsMetric.Value.Load())
}

func TestReadMySQLVersionInTx(t *testing.T) {
	interrupted := &mysql.MySQLError{Number: mysql_driver.ER_QUERY_INTERRUPTED}
	for _, tc := range []struct {
		name     string
		firstErr error
		rowErr   error
		wantErr  error
	}{
		{name: "retry interrupted query", firstErr: interrupted},
		{name: "retry quota error", firstErr: &mysql.MySQLError{Number: mysql_driver.ER_USER_LIMIT_REACHED}},
		{name: "retry non-MySQL error", firstErr: xerrors.New("temporary error")},
		{name: "deadline during backoff", firstErr: interrupted, wantErr: context.DeadlineExceeded},
		{name: "bad connection", firstErr: driver.ErrBadConn, wantErr: driver.ErrBadConn},
		{name: "invalid connection", firstErr: mysql.ErrInvalidConn, wantErr: mysql.ErrInvalidConn},
		{name: "return row error without retry", rowErr: interrupted, wantErr: interrupted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				db, mock, err := sqlmock.New()
				require.NoError(t, err)
				defer db.Close()
				db.SetMaxOpenConns(1)
				mock.ExpectBegin()
				tx, err := db.Begin()
				require.NoError(t, err)
				defer func() { _ = tx.Rollback() }()

				if tc.firstErr != nil {
					mock.ExpectQuery("SHOW VARIABLES").WillReturnError(tc.firstErr)
				}
				if tc.wantErr == nil || tc.rowErr != nil {
					rows := sqlmock.NewRows([]string{"Variable_name", "Value"}).AddRow("version", "8.4.0")
					if tc.rowErr != nil {
						rows.RowError(0, tc.rowErr)
					}
					mock.ExpectQuery("SHOW VARIABLES").WillReturnRows(rows).RowsWillBeClosed()
				}
				mock.ExpectRollback()

				ctx := t.Context()
				const deadline = 100 * time.Millisecond
				if tc.wantErr != nil {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, deadline)
					defer cancel()
				}
				start := time.Now()
				flavor, version, err := readMySQLVersion(ctx, tx)
				require.ErrorIs(t, err, tc.wantErr)
				switch tc.wantErr {
				case nil:
					require.Equal(t, mysql_driver.MySQLFlavor, flavor)
					require.Equal(t, "8.4.0", version)
					require.Positive(t, time.Since(start))
				case context.DeadlineExceeded:
					require.Equal(t, deadline, time.Since(start))
				default:
					require.Zero(t, time.Since(start))
				}
				require.NoError(t, tx.Rollback())
				require.NoError(t, mock.ExpectationsWereMet())
			})
		})
	}
}

func TestCheckMySQLVersionRetriesThroughPool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		// Keep sqlmock registered while database/sql discards bad connections.
		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer conn.Close()
		// Exhaust database/sql's internal attempts so ErrBadConn reaches our retry loop.
		for i := 0; i < 3; i++ {
			mock.ExpectQuery("SHOW VARIABLES").WillReturnError(driver.ErrBadConn)
			mock.ExpectClose()
		}
		mock.ExpectQuery("SHOW VARIABLES").WillReturnError(xerrors.New("temporary error"))
		rows := sqlmock.NewRows([]string{"Variable_name", "Value"}).AddRow("version", "10.11-MariaDB")
		mock.ExpectQuery("SHOW VARIABLES").WillReturnRows(rows).RowsWillBeClosed()
		flavor, version, err := CheckMySQLVersion(&Storage{DB: db})
		require.NoError(t, err)
		require.Equal(t, mysql_driver.MariaDBFlavor, flavor)
		require.Equal(t, "10.11-mariadb", version)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestPushCreateTableOmitsIndexesAndForeignKeys(t *testing.T) {
	db, err := makeTxMock()
	require.NoError(t, err)
	defer db.Close()
	db.mock.ExpectQuery("SHOW CREATE TABLE").WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow("orders", "CREATE TABLE orders (id INT PRIMARY KEY, ref INT, UNIQUE KEY uq (id), KEY idx (ref), CONSTRAINT fk FOREIGN KEY (ref) REFERENCES parent(id))"))
	db.mock.ExpectQuery("SELECT @@SESSION.sql_mode").WillReturnRows(sqlmock.NewRows([]string{"mode"}).AddRow("ANSI_QUOTES"))
	var statement string
	err = pushCreateTable(context.Background(), db.tx, abstract.TableID{Namespace: "db", Name: "orders"}, time.Time{}, func(items []abstract.ChangeItem) error {
		statement = items[0].ColumnValues[0].(string)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, "CREATE TABLE IF NOT EXISTS orders (id INT PRIMARY KEY, ref INT, UNIQUE KEY uq (id))", statement)
	require.NoError(t, db.mock.ExpectationsWereMet())
}
