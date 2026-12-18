package mysql

import (
	mysql_driver "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
)

// Reading a checkpoint and running the stream have different failure policies.
type resumeBinlog func(*Canal) error

type binlogCheckpoint interface {
	saveInitial(file string, offset uint64, gtid string) error
	readStart() (resumeBinlog, error)
	remove() error
}

type gtidCheckpoint struct {
	tracker *Tracker
	flavor  string
}

func newGtidCheckpoint(tracker *Tracker, flavor string) *gtidCheckpoint {
	return &gtidCheckpoint{tracker: tracker, flavor: flavor}
}

type fileCheckpoint struct {
	tracker *Tracker
}

func newFileCheckpoint(tracker *Tracker) *fileCheckpoint {
	return &fileCheckpoint{tracker: tracker}
}

var (
	_ binlogCheckpoint = (*gtidCheckpoint)(nil)
	_ binlogCheckpoint = (*fileCheckpoint)(nil)
)

func detectCheckpoint(storage *Storage, tracker *Tracker) (binlogCheckpoint, error) {
	flavor, _, err := CheckMySQLVersion(storage)
	if err != nil {
		return nil, xerrors.Errorf("unable to check MySQL version: %w", err)
	}
	enabled, err := IsGtidModeEnabled(storage, flavor)
	if err != nil {
		return nil, xerrors.Errorf("Unable to check gtid mode: %w", err)
	}
	return checkpointFor(tracker, flavor, enabled), nil
}

func checkpointFor(tracker *Tracker, flavor string, gtid bool) binlogCheckpoint {
	if gtid {
		return newGtidCheckpoint(tracker, flavor)
	}
	return newFileCheckpoint(tracker)
}

func (c gtidCheckpoint) saveInitial(_ string, _ uint64, gtid string) error {
	set, err := mysql_driver.ParseGTIDSet(c.flavor, gtid)
	if err != nil {
		return xerrors.Errorf("failed to parse gtidset: %w", err)
	}
	if err := c.tracker.StoreGtidset(set); err != nil {
		return xerrors.Errorf("failed to save GTIDSet in the tracker: %w", err)
	}
	return nil
}

func (c gtidCheckpoint) readStart() (resumeBinlog, error) {
	set, err := c.tracker.GetGtidset()
	if err != nil || set == nil {
		return nil, xerrors.Errorf("Cannot get gtidset: %w", err)
	}
	logger.Log.Infof("Init reader from gtidset: %v", set)
	return func(canal *Canal) error { return canal.StartFromGTID(set) }, nil
}

func (c gtidCheckpoint) remove() error {
	gtid, _ := c.tracker.GetGtidset()
	logger.Log.Infof("Last gtid: %v", gtid)
	if err := c.tracker.RemoveGtidset(); err != nil {
		return xerrors.Errorf("unable to remove gtidset tracker: %w", err)
	}
	return nil
}

func (c fileCheckpoint) saveInitial(file string, offset uint64, _ string) error {
	if err := c.tracker.Store(file, offset); err != nil {
		return xerrors.Errorf("failed to save binlog position in the tracker: %w", err)
	}
	return nil
}

func (c fileCheckpoint) readStart() (resumeBinlog, error) {
	name, pos, err := c.tracker.Get()
	if err != nil {
		return nil, xerrors.Errorf("failed to get binlog tracker: %w", err)
	}
	if name == "" && pos == 0 {
		return nil, xerrors.Errorf("MySQL tracker has no binlog position: %w", abstract.NewFatalError(xerrors.New("Binlog position not found in binlog tracker")))
	}
	logger.Log.Infof("Init reader from filename %v:%v", name, pos)
	position := mysql_driver.Position{Name: name, Pos: pos}
	return func(canal *Canal) error { return canal.RunFrom(position) }, nil
}

func (c fileCheckpoint) remove() error {
	file, pos, _ := c.tracker.Get()
	logger.Log.Infof("Last binlog position: %v:%v", file, pos)
	if err := c.tracker.Remove(); err != nil {
		return xerrors.Errorf("unable to remove binlog tracker: %w", err)
	}
	return nil
}
