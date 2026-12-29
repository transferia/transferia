package dblog

import (
	"context"
	"database/sql"

	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/providers/mysql/schemacopy"
)

// Preparation exposes the MySQL operations shared by a new snapshot and recovery.
// The snapshot decides which phases are still required on each attempt.
type Preparation interface {
	// CaptureStart reads the selected PRE definitions and then saves the starting
	// position, even for an empty plan. The caller holds metadata locks in tx
	// and ends tx before cleanup. Rollback cannot undo the coordinator write.
	CaptureStart(context.Context, *sql.Tx, []abstract.TableID, schemacopy.Plan) (*schemacopy.TableDDL, error)
	// Positions returns both raw checkpoints. A missing key yields nil.
	Positions() (*coordinator.MysqlGtidState, *coordinator.MysqlBinlogPositionState, error)
	RemovePositions() error

	ApplyPre(*model.TransferOperation, *schemacopy.TableDDL) error
	AfterSnapshot(*model.TransferOperation, abstract.TableMap) error
	Post(*model.TransferOperation) error
}
