package mysql

import (
	mysql_driver "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
)

const (
	gtidsetKey   = "gtidset"
	binlogPosKey = "binlog"
)

type Tracker struct {
	cp         coordinator.Coordinator
	transferID string
}

func (n *Tracker) StoreGtidset(gtidset mysql_driver.GTIDSet) error {
	logger.Log.Infof("track gtidset %v", gtidset.String())
	return n.cp.SetTransferState(n.transferID, map[string]*coordinator.TransferStateData{
		gtidsetKey: {
			MysqlGtid: &coordinator.MysqlGtidState{
				Gtid:   gtidset.String(),
				Flavor: string(getFlavor(gtidset)),
			},
		},
	})
}

func (n *Tracker) RemoveGtidset() error {
	return n.cp.RemoveTransferState(n.transferID, []string{gtidsetKey})
}

func getFlavor(gtidset mysql_driver.GTIDSet) MysqlFlavorType {
	switch gtidset.(type) {
	case *mysql_driver.MysqlGTIDSet:
		return MysqlFlavorTypeMysql
	case *mysql_driver.MariadbGTIDSet:
		return MysqlFlavorTypeMariaDB
	}
	return ""
}

func (n *Tracker) GetGtidset() (mysql_driver.GTIDSet, error) {
	res, err := n.cp.GetTransferStateByKeys(n.transferID, []string{gtidsetKey})
	if err != nil {
		return nil, xerrors.Errorf("unable to get transfer state: %w", err)
	}
	value, ok := res[gtidsetKey]
	if !ok {
		return nil, xerrors.Errorf("state not contains %s key", gtidsetKey)
	}
	return parseTrackedGTID(value)
}

func parseTrackedGTID(value *coordinator.TransferStateData) (mysql_driver.GTIDSet, error) {
	gtidsetV := value.GetMysqlGtid()
	if gtidsetV == nil {
		return nil, xerrors.Errorf("unexpected state type %v", value)
	}
	gtidset, err := mysql_driver.ParseGTIDSet(gtidsetV.Flavor, gtidsetV.Gtid)
	if err != nil {
		return nil, xerrors.Errorf("unable to parse gridset: %w", err)
	}
	return gtidset, nil
}

func (n *Tracker) Close() error {
	return nil
}

func (n *Tracker) Store(file string, pos uint64) error {
	logger.Log.Infof("track %v:%v", file, pos)
	return n.cp.SetTransferState(n.transferID, map[string]*coordinator.TransferStateData{
		binlogPosKey: {
			MysqlBinlogPosition: &coordinator.MysqlBinlogPositionState{
				File:     file,
				Position: int64(pos),
			},
		},
	})
}

func (n *Tracker) Remove() error {
	return n.cp.RemoveTransferState(n.transferID, []string{binlogPosKey})
}

func (n *Tracker) Get() (file string, pos uint32, err error) {
	res, err := n.cp.GetTransferStateByKeys(n.transferID, []string{binlogPosKey})
	if err != nil {
		return "", 0, xerrors.Errorf("unable to get transfer state: %w", err)
	}
	value, ok := res[binlogPosKey]
	if !ok {
		return "", 0, xerrors.Errorf("state not contains %s key", binlogPosKey)
	}
	return parseTrackedPosition(value)
}

func parseTrackedPosition(value *coordinator.TransferStateData) (string, uint32, error) {
	position := value.GetMysqlBinlogPosition()
	if position == nil {
		return "", 0, xerrors.Errorf("unexpected state type %v", value)
	}
	// Keep the low 32 bits for compatibility with existing binlog checkpoints.
	return position.File, uint32(position.Position), nil
}

func NewTracker(src *MysqlSource, transferID string, cp coordinator.Coordinator) (result *Tracker, err error) {
	connectionParams, err := NewConnectionParams(src.ToStorageParams())
	if err != nil {
		return nil, xerrors.Errorf("failed to create connection params: %w", err)
	}
	if src.TrackerDatabase != "" {
		connectionParams.Database = src.TrackerDatabase
	}
	return newTracker(transferID, cp), nil
}

func newTracker(transferID string, cp coordinator.Coordinator) *Tracker {
	return &Tracker{
		cp:         cp,
		transferID: transferID,
	}
}

// Recovery needs the exact stored offset before Get narrows it to uint32.
// Treat the returned coordinator state as read-only.
func (n *Tracker) positions() (*coordinator.MysqlGtidState, *coordinator.MysqlBinlogPositionState, error) {
	state, err := n.cp.GetTransferStateByKeys(n.transferID, []string{gtidsetKey, binlogPosKey})
	if err != nil {
		return nil, nil, xerrors.Errorf("unable to read MySQL checkpoints: %w", err)
	}
	var gtid *coordinator.MysqlGtidState
	if value, ok := state[gtidsetKey]; ok {
		gtid = value.GetMysqlGtid()
		if gtid == nil {
			return nil, nil, xerrors.Errorf("unexpected state type for %s", gtidsetKey)
		}
	}
	var position *coordinator.MysqlBinlogPositionState
	if value, ok := state[binlogPosKey]; ok {
		position = value.GetMysqlBinlogPosition()
		if position == nil {
			return nil, nil, xerrors.Errorf("unexpected state type for %s", binlogPosKey)
		}
	}
	return gtid, position, nil
}
