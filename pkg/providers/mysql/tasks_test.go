package mysql

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/errors/coded"
	"github.com/transferia/transferia/pkg/errors/codes"
	"github.com/transferia/transferia/pkg/providers"
	"go.ytsaurus.tech/yt/go/schema"
)

func TestActivateRejectsUnknownStageBeforeCleanup(t *testing.T) {
	p := Provider{transfer: &model.Transfer{
		Type: abstract.TransferTypeSnapshotOnly,
		Src:  &MysqlSource{ObjectTransferSettings: MysqlObjectTransferSettings{View: "INVALID"}},
		Dst:  &MysqlDestination{},
	}}
	callbacks := providers.NopActivateCallback
	callbacks.Cleanup = func(abstract.TableMap) error {
		t.Fatal("cleanup called with invalid schema settings")
		return nil
	}
	require.ErrorContains(t, p.Activate(context.Background(), new(model.TransferOperation), nil, callbacks), "View")
}

func TestLoadMysqlSchemaRejectsInvalidSettings(t *testing.T) {
	src := new(MysqlSource)
	transfer := &model.Transfer{Src: src, Dst: &MysqlDestination{}}
	err := LoadMysqlSchema(transfer, new(model.TransferOperation), nil, "unknown")
	require.ErrorContains(t, err, "unknown MySQL schema phase")

	src.ObjectTransferSettings.IndexesAndForeignKeys = "INVALID"
	err = LoadMysqlSchema(transfer, new(model.TransferOperation), nil, MysqlSchemaPhasePre)
	require.ErrorContains(t, err, "IndexesAndForeignKeys")
}

func TestMysqlSchemaLoadRequestForUpdateUsesPrePhaseAndTableFilter(t *testing.T) {
	source := &MysqlSource{ObjectTransferSettings: MysqlObjectTransferSettings{
		Tables:                MysqlObjectTransferStagePre,
		View:                  MysqlObjectTransferStageNever,
		Routine:               MysqlObjectTransferStageNever,
		Trigger:               MysqlObjectTransferStageNever,
		IndexesAndForeignKeys: MysqlObjectTransferStagePre,
	}}
	transfer := &model.Transfer{Src: source, Dst: &MysqlDestination{}}
	addedTables := []abstract.TableDescription{{Schema: "db", Name: "added"}}

	request, ok, err := mysqlSchemaLoadRequestForUpdate(transfer, addedTables)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, MysqlSchemaPhasePre, request.phase)
	require.True(t, request.steps.Tables)
	require.Nil(t, source.PreSteps)
	require.True(t, request.steps.IndexesAndForeignKeys)
	require.True(t, request.steps.AnyStepIsTrue())
	require.Len(t, request.tableFilter, 1)
	require.True(t, request.tableFilter.includes(abstract.TableID{Namespace: "db", Name: "added"}))
	require.False(t, request.tableFilter.includes(abstract.TableID{Namespace: "db", Name: "existing"}))
	require.Nil(t, source.PostSteps)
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

func TestTrackedPositionKeepsLow32Bits(t *testing.T) {
	for _, tc := range []struct {
		offset   int64
		expected uint32
	}{
		{0, 0},
		{math.MaxUint32, math.MaxUint32},
		{math.MaxUint32 + 1, 0},
		{math.MaxUint32 + 2, 1},
		{-1, math.MaxUint32},
	} {
		state := &coordinator.MysqlBinlogPositionState{File: "bin.000001", Position: tc.offset}
		name, pos, err := parseTrackedPosition(&coordinator.TransferStateData{MysqlBinlogPosition: state})
		require.NoError(t, err)
		require.Equal(t, state.File, name)
		require.Equal(t, tc.expected, pos, "offset %d", tc.offset)
	}
}

func TestSnapshotActivationStopsOnIncludeError(t *testing.T) {
	transfer := &model.Transfer{
		Type: abstract.TransferTypeSnapshotOnly,
		Src: &MysqlSource{ObjectTransferSettings: MysqlObjectTransferSettings{
			Tables:                MysqlObjectTransferStageNever,
			IndexesAndForeignKeys: MysqlObjectTransferStageNever,
		}},
		Dst: &MysqlDestination{},
	}
	p := New(nil, nil, nil, transfer, nil).(*Provider)
	var calls []string
	failure := errors.New("invalid includes")
	callbacks := providers.ActivateCallbacks{
		Cleanup:       func(abstract.TableMap) error { calls = append(calls, "cleanup"); return nil },
		CheckIncludes: func(abstract.TableMap) error { calls = append(calls, "check"); return failure },
		Upload:        func(abstract.TableMap) error { calls = append(calls, "upload"); return nil },
	}
	err := p.Activate(context.Background(), new(model.TransferOperation), abstract.TableMap{}, callbacks)
	require.ErrorIs(t, err, failure)
	require.Equal(t, []string{"cleanup", "check"}, calls)
	require.False(t, p.CleanupSuitable(abstract.TransferTypeSnapshotOnly))
	require.True(t, p.CleanupSuitable(abstract.TransferTypeSnapshotAndIncrement))
	require.NoError(t, p.Deactivate(context.Background(), nil))
}
