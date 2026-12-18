package mysql

import (
	"context"
	"database/sql"

	"github.com/transferia/transferia/internal/logger"
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
)

func GetLogFilePosition(storage *Storage) (string, uint64, string, error) {
	ctx := context.Background()
	tx, rollbacks, err := storage.getSnapshotQueryable(ctx)
	if err != nil {
		return "", 0, "", xerrors.Errorf("Can't get table read transaction: %w", err)
	}
	defer rollbacks.Do()
	coords, err := readBinlogCoordinates(ctx, tx, storage.ConnectionParams)
	if err != nil {
		return "", 0, "", err
	}
	return coords.file, coords.pos, coords.gtid, nil
}

type binlogCoordinates struct {
	file   string
	pos    uint64
	gtid   string
	flavor string
}

// DBLog holds metadata locks in the transaction that captured the schema.
// Even the version query must use that session: the transaction may already
// own the only connection in the pool.
func readBinlogCoordinates(ctx context.Context, tx Queryable, params *ConnectionParams) (*binlogCoordinates, error) {
	flavor, version, err := readMySQLVersion(ctx, tx)
	if err != nil {
		return nil, xerrors.Errorf("unable to check MySQL version: %w", err)
	}
	file, pos, err := readBinlogPosition(ctx, tx, version, params)
	if err != nil {
		return nil, xerrors.Errorf("unable to get binlog position: %w", err)
	}
	gtid, err := readGTID(ctx, tx, flavor)
	if err != nil {
		return nil, xerrors.Errorf("unable to get gtid: %w", err)
	}
	return &binlogCoordinates{file: file, pos: pos, gtid: gtid, flavor: flavor}, nil
}

// SyncBinlogPositionInTx lets DBLog save its starting position while tx still
// holds the metadata locks protecting the captured schema. It uses tx for all
// MySQL reads, including GTID mode, so it never waits for a second connection.
// The caller owns tx. Rolling it back does not undo the tracker write.
func SyncBinlogPositionInTx(ctx context.Context, tx *sql.Tx, tracker *Tracker) error {
	coords, err := readBinlogCoordinates(ctx, tx, nil)
	if err != nil {
		return xerrors.Errorf("failed to get log file position: %w", err)
	}
	enabled, err := isGtidModeEnabled(ctx, tx, coords.flavor)
	if err != nil {
		return xerrors.Errorf("failed to check GTID mode: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return xerrors.Errorf("cannot save starting binlog position: %w", err)
	}
	return checkpointFor(tracker, coords.flavor, enabled).saveInitial(coords.file, coords.pos, coords.gtid)
}

func SyncBinlogPosition(src *MysqlSource, id string, cp coordinator.Coordinator, registry core_metrics.Registry) error {
	storage, err := NewStorage(src.ToStorageParams(), registry)
	if err != nil {
		return xerrors.Errorf("failed to connect to the source database: %w", err)
	}
	defer func() { _ = storage.DB.Close() }()

	tracker, err := NewTracker(src, id, cp)
	if err != nil {
		return xerrors.Errorf("failed to create MySQL binlog tracker: %w", err)
	}

	logger.Log.Infof("sync binlog into %T", tracker)
	file, pos, gtid, err := GetLogFilePosition(storage)
	if err != nil {
		return xerrors.Errorf("failed to get log file position: %w", err)
	}

	checkpoint, err := detectCheckpoint(storage, tracker)
	if err != nil {
		return xerrors.Errorf("failed to detect binlog checkpoint type: %w", err)
	}
	return checkpoint.saveInitial(file, pos, gtid)
}
