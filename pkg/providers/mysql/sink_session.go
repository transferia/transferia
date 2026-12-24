package mysql

import (
	mysql_driver "github.com/go-sql-driver/mysql"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/middlewares"
	"github.com/transferia/transferia/pkg/providers/mysql/internal/writeplan"
)

// The zero value uses the server's time zone and the standard write planner.
type sinkSession struct {
	forceUTC       bool
	plannerFactory writeplan.SnapshotPlannerFactory
}

func newSinkSession(forceUTC bool, plannerFactory writeplan.SnapshotPlannerFactory) sinkSession {
	return sinkSession{
		forceUTC:       forceUTC,
		plannerFactory: plannerFactory,
	}
}

func (s sinkSession) configure(config *mysql_driver.Config) error {
	config.MultiStatements = true
	config.MaxAllowedPacket = 0
	if !s.forceUTC {
		return nil
	}
	if config.Params == nil {
		config.Params = make(map[string]string)
	}
	config.Params["time_zone"] = "'+00:00'"
	return nil
}

func (d *MysqlDestination) writeSession(config middlewares.Config) sinkSession {
	if config.NoData || config.ReplicationStage {
		return newSinkSession(false, nil)
	}
	return d.snapshotSession
}

// The middleware factory reads PerTransactionPush before constructing the
// sink. Apply snapshot settings to a private destination before that point.
func snapshotWriteTransfer(transfer *model.Transfer, session sinkSession) *model.Transfer {
	dst, ok := transfer.Dst.(*MysqlDestination)
	if !ok {
		return transfer
	}
	snapshot := *transfer
	target := *dst
	target.PreSnapshotHacks()
	target.snapshotSession = session
	snapshot.Dst = &target
	return &snapshot
}
