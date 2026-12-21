package async

import (
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/metrics/nop"
	"github.com/transferia/transferia/pkg/abstract/changeitem"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/errors/coded"
	"github.com/transferia/transferia/pkg/errors/codes"
	"github.com/transferia/transferia/pkg/providers/clickhouse/chrecipe"
	"github.com/transferia/transferia/pkg/providers/clickhouse/topology"
	"go.ytsaurus.tech/yt/go/schema"
)

type testCase struct {
	name         string
	item         changeitem.ChangeItem
	expectedCode coded.Code
}

var cases = []testCase{{
	name:         "BrokenDecimal",
	expectedCode: codes.DataValueError,
	item: changeitem.ChangeItem{
		Kind:         changeitem.InsertKind,
		Table:        "decimal",
		ColumnNames:  []string{"val"},
		ColumnValues: []any{"foo"},
		TableSchema: changeitem.NewTableSchema([]changeitem.ColSchema{{
			ColumnName: "val",
			DataType:   schema.TypeString.String(),
		}}),
	},
}, {
	name:         "BoolToDecimal",
	expectedCode: codes.UnsupportedConversion,
	item: changeitem.ChangeItem{
		Kind:         changeitem.InsertKind,
		Table:        "decimal",
		ColumnNames:  []string{"val"},
		ColumnValues: []any{true},
		TableSchema: changeitem.NewTableSchema([]changeitem.ColSchema{{
			ColumnName: "val",
			DataType:   schema.TypeBoolean.String(),
		}}),
	},
}}

var (
	target, _ = chrecipe.Target(chrecipe.WithDatabase("test"), chrecipe.WithInitFile("gotest/errors_test_init.sql"))
	transfer  = new(model.Transfer)
)

func TestCodedErrors(t *testing.T) {
	transfer.ID = "dttsample"
	target.Cleanup = model.DisabledCleanup
	for _, tc := range cases {
		t.Run(tc.name, testCodedError(tc))
	}
}

func TestRepeatedDistributedDDLError(t *testing.T) {
	db, queries, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	client := &shardClient{db: db, lgr: logger.Log, topology: topology.NewTopology("cluster", false)}
	ddl := func(distributed bool, cluster string) (string, error) {
		require.True(t, distributed)
		require.Equal(t, "cluster", cluster)
		return "CREATE TABLE test ON CLUSTER cluster (id UInt64) ENGINE = Memory", nil
	}
	queries.ExpectQuery("SELECT value FROM system.settings").WillReturnRows(sqlmock.NewRows([]string{"value"}).AddRow(180))
	queries.ExpectExec("CREATE TABLE").WillReturnResult(sqlmock.NewResult(0, 0))
	require.NoError(t, client.ExecDDL(ddl))
	for _, cause := range []*clickhouse.Exception{
		{Code: 225, Message: "ZooKeeper is unavailable"},
		{Code: 701, Message: "Requested cluster 'cluster' not found"},
	} {
		queries.ExpectQuery("SELECT value FROM system.settings").WillReturnRows(sqlmock.NewRows([]string{"value"}).AddRow(180))
		for i := 0; i < 4; i++ {
			queries.ExpectExec("CREATE TABLE").WillReturnError(cause)
		}
		err = client.ExecDDL(ddl)
		require.ErrorIs(t, err, cause)
		require.True(t, codes.ClickHouseDistributedDDLUnavailable.Contains(err))
	}
	require.NoError(t, queries.ExpectationsWereMet())
}

func testCodedError(tc testCase) func(t *testing.T) {
	return func(t *testing.T) {
		sink, err := NewSink(transfer, target, logger.Log, nop.Registry{}, nil)
		require.NoError(t, err)
		defer sink.Close()

		// in the sink. See comments in the sink itself.
		err = <-sink.AsyncPush([]changeitem.ChangeItem{{
			Kind:        changeitem.InitTableLoad,
			Schema:      tc.item.Schema,
			Table:       tc.item.Table,
			PartID:      tc.item.PartID,
			TableSchema: tc.item.TableSchema,
		}})
		require.NoError(t, err)

		err = <-sink.AsyncPush([]changeitem.ChangeItem{tc.item})
		var errCoded coded.CodedError
		require.ErrorAs(t, err, &errCoded)
		require.Equal(t, tc.expectedCode, errCoded.Code())
	}
}
