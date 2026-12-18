package mysql

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
)

type failingCheckpointCoordinator struct {
	coordinator.Coordinator
	err error
}

var _ coordinator.Coordinator = (*failingCheckpointCoordinator)(nil)

func (c *failingCheckpointCoordinator) SetTransferState(string, map[string]*coordinator.TransferStateData) error {
	return c.err
}

func TestSyncBinlogPositionInTxMySQL(t *testing.T) {
	_, db := recipeTarget(t)
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	waits := db.Stats().WaitCount

	cp := coordinator.NewStatefulFakeClient()
	tracker := &Tracker{cp: cp, transferID: t.Name()}
	canceled, stop := context.WithCancel(ctx)
	stop()
	require.ErrorIs(t, SyncBinlogPositionInTx(canceled, tx, tracker), context.Canceled)
	state, err := cp.GetTransferState(t.Name())
	require.NoError(t, err)
	require.Empty(t, state)

	saveErr := xerrors.New("cannot save checkpoint")
	failing := &Tracker{cp: &failingCheckpointCoordinator{Coordinator: cp, err: saveErr}, transferID: t.Name()}
	require.ErrorIs(t, SyncBinlogPositionInTx(ctx, tx, failing), saveErr)
	require.NoError(t, SyncBinlogPositionInTx(ctx, tx, tracker))

	var mode, version, gtid string
	require.NoError(t, tx.QueryRowContext(ctx, "SELECT @@GLOBAL.GTID_MODE, VERSION(), @@GLOBAL.gtid_executed").Scan(&mode, &version, &gtid))
	if mode == "ON" {
		set, err := tracker.GetGtidset()
		require.NoError(t, err)
		require.Equal(t, gtid, set.String())
	} else {
		status := "SHOW MASTER STATUS"
		if strings.HasPrefix(version, "8.4") {
			status = "SHOW BINARY LOG STATUS"
		}
		var file, include, exclude, executed string
		var pos uint32
		require.NoError(t, tx.QueryRowContext(ctx, status).Scan(&file, &pos, &include, &exclude, &executed))
		name, offset, err := tracker.Get()
		require.NoError(t, err)
		require.Equal(t, file, name)
		require.Equal(t, pos, offset)
	}
	require.NoError(t, tx.Rollback())

	storage := &Storage{DB: db}
	file, pos, executed, err := GetLogFilePosition(storage)
	require.NoError(t, err)
	require.NotEmpty(t, file)
	require.Positive(t, pos)
	position, err := storage.Position(ctx)
	require.NoError(t, err)
	require.Equal(t, CalculateLSN(file, pos), position.LSN)
	require.Equal(t, executed, position.TxID)
	require.Equal(t, waits, db.Stats().WaitCount)
}

func TestSyncBinlogPositionInTxGTID(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectBegin()
	tx, err := db.Begin()
	require.NoError(t, err)
	const gtid = "24bc7850-2c16-11e6-a073-0242ac110002:1-5"
	mock.ExpectQuery("SHOW VARIABLES").WillReturnRows(sqlmock.NewRows([]string{"Variable_name", "Value"}).AddRow("version", "8.4.0"))
	mock.ExpectQuery("SHOW BINARY LOG STATUS").WillReturnRows(sqlmock.NewRows([]string{"File", "Position"}).AddRow([]byte("bin.000001"), 123))
	mock.ExpectQuery("select @@global.gtid_executed").WillReturnRows(sqlmock.NewRows([]string{"gtid_executed"}).AddRow(gtid))
	mock.ExpectQuery("SELECT @@GLOBAL.GTID_MODE").WillReturnRows(sqlmock.NewRows([]string{"GTID_MODE"}).AddRow("ON"))
	mock.ExpectRollback()

	tracker := &Tracker{cp: coordinator.NewStatefulFakeClient(), transferID: t.Name()}
	require.NoError(t, SyncBinlogPositionInTx(context.Background(), tx, tracker))
	set, err := tracker.GetGtidset()
	require.NoError(t, err)
	require.Equal(t, gtid, set.String())
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSyncBinlogPositionInTxNoMaster(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectBegin()
	tx, err := db.Begin()
	require.NoError(t, err)
	mock.ExpectQuery("SHOW VARIABLES").WillReturnRows(sqlmock.NewRows([]string{"Variable_name", "Value"}).AddRow("version", "5.7.40"))
	mock.ExpectQuery("show master status").WillReturnRows(sqlmock.NewRows([]string{"File", "Position"}))
	mock.ExpectRollback()

	cp := coordinator.NewStatefulFakeClient()
	tracker := &Tracker{cp: cp, transferID: t.Name()}
	err = SyncBinlogPositionInTx(context.Background(), tx, tracker)
	require.ErrorIs(t, err, NotMasterError{})
	require.Contains(t, err.Error(), "Binlog status query returned no rows")
	state, err := cp.GetTransferState(t.Name())
	require.NoError(t, err)
	require.Empty(t, state)
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}
