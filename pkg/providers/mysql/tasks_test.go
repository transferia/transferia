package mysql

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/errors/coded"
	"github.com/transferia/transferia/pkg/errors/codes"
	"github.com/transferia/transferia/pkg/util"
	"go.ytsaurus.tech/yt/go/schema"
)

func TestLoadMysqlSchemaRejectsUnknownPhase(t *testing.T) {
	transfer := &model.Transfer{
		Src: &MysqlSource{},
		Dst: &MysqlDestination{},
	}

	err := LoadMysqlSchema(transfer, new(model.TransferOperation), nil, MysqlSchemaPhase("unknown"))
	require.Error(t, err)
}

func TestMysqlSchemaLoadRequestForUpdateUsesPreStepsAndTableFilter(t *testing.T) {
	source := &MysqlSource{
		PreSteps: &MysqlDumpSteps{
			View:                  false,
			Routine:               false,
			Trigger:               false,
			Tables:                true,
			IndexesAndForeignKeys: util.TruePtr(),
		},
	}
	transfer := &model.Transfer{Src: source, Dst: &MysqlDestination{}}
	addedTables := []abstract.TableDescription{{Schema: "db", Name: "added"}}

	request, ok := mysqlSchemaLoadRequestForUpdate(transfer, addedTables)
	require.True(t, ok)
	require.Equal(t, MysqlSchemaPhasePre, request.phase)
	require.Same(t, source.PreSteps, request.steps)
	require.True(t, request.steps.IndexesAndForeignKeysEnabled())
	require.True(t, request.steps.AnyStepIsTrue())
	require.Len(t, request.tableFilter, 1)
	require.True(t, request.tableFilter.includes(abstract.TableID{Namespace: "db", Name: "added"}))
	require.False(t, request.tableFilter.includes(abstract.TableID{Namespace: "db", Name: "existing"}))
	require.NotNil(t, source.PostSteps)
}

func TestMysqlSchemaTransferDisablesTransactionPushOnCopy(t *testing.T) {
	destination := &MysqlDestination{PerTransactionPush: true}
	transfer := &model.Transfer{Src: &MysqlSource{}, Dst: destination}

	schemaTransfer, err := mysqlSchemaTransfer(transfer)
	require.NoError(t, err)
	require.NotSame(t, transfer, schemaTransfer)
	require.NotSame(t, transfer.Dst, schemaTransfer.Dst)
	require.True(t, destination.PerTransactionPush)
	require.False(t, schemaTransfer.Dst.(*MysqlDestination).PerTransactionPush)
}

func TestCloseMysqlSchemaSinksClosesAllAndAggregatesErrors(t *testing.T) {
	first := &schemaTestAsyncSink{closeErr: errors.New("first close failed"), closed: false}
	second := &schemaTestAsyncSink{closeErr: errors.New("second close failed"), closed: false}

	err := closeMysqlSchemaSinks([]abstract.AsyncSink{first, second})
	require.Error(t, err)
	require.ErrorContains(t, err, "first close failed")
	require.ErrorContains(t, err, "second close failed")
	require.True(t, first.closed)
	require.True(t, second.closed)
}

func TestCheckRestrictedColumnTypes(t *testing.T) {
	decimalCol := abstract.NewColSchema("decimal_col", schema.TypeFloat64, false)
	decimalCol.OriginalType = "mysql:decimal(10,2)"
	transfer := &model.Transfer{
		Src: &MysqlSource{},
		Dst: &model.MockDestination{},
	}

	tableMap := abstract.TableMap{
		abstract.TableID{Name: "test_table", Namespace: "test_schema"}: abstract.TableInfo{
			Schema: abstract.NewTableSchema([]abstract.ColSchema{
				decimalCol,
			}),
			IsView: false,
			EtaRow: 0,
		},
	}

	err := checkRestrictedColumnTypes(transfer, tableMap)
	var codedErr coded.CodedError
	require.ErrorAs(t, err, &codedErr)
	require.Equal(t, codedErr.Code(), codes.MySQLDecimalNotAllowed)
}

type schemaTestAsyncSink struct {
	closeErr error
	closed   bool
}

var _ abstract.AsyncSink = (*schemaTestAsyncSink)(nil)

func (s *schemaTestAsyncSink) AsyncPush(_ []abstract.ChangeItem) chan error {
	result := make(chan error, 1)
	result <- nil
	return result
}

func (s *schemaTestAsyncSink) Close() error {
	s.closed = true
	return s.closeErr
}
