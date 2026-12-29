package dblog

import (
	"context"
	"database/sql"

	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/providers"
	"github.com/transferia/transferia/pkg/providers/mysql/internal/writeplan"
	"github.com/transferia/transferia/pkg/providers/mysql/schemacopy"
	"go.ytsaurus.tech/library/go/core/log"
)

// Each call can see a fresh instance. Durable progress belongs to the coordinator.
// SnapshotOnly must finish POST during activation. It has no deactivation task.
type Snapshot interface {
	Activate(context.Context, *model.TransferOperation, abstract.TableMap, providers.ActivateCallbacks, schemacopy.Plan) error
	Deactivate(context.Context, *model.TransferOperation) error
	CleanupSource(context.Context) error
}

// SnapshotBackend provides the MySQL resources used by a snapshot.
type SnapshotBackend interface {
	OpenCatalog(context.Context) (Catalog, error)
	BinlogSettings(context.Context, *sql.Conn) (BinlogSettings, error)
	// OpenSnapshotReader binds one binlog attempt to ctx. Stop releases an
	// unused reader or requests a normal stop from inside AsyncPush. Run
	// waits for the last acknowledgement and checkpoint, then closes its sink.
	OpenSnapshotReader(ctx context.Context, options ReaderOptions) (abstract.Source, error)
	OpenSink(*model.TransferOperation, writeplan.SnapshotPlannerFactory) (abstract.AsyncSink, error)
}

// Runtime is scoped to one transfer. Treat the transfer and its endpoints
// as read-only.
type Runtime struct {
	Preparation
	SnapshotBackend
	Transfer        *model.Transfer
	Coordinator     coordinator.Coordinator
	Logger          log.Logger
	Registry        core_metrics.Registry
	TrackerDatabase string
	// Empty for a MySQL destination that preserves the source database.
	DestinationDatabase string
	Homogeneous         bool
	ChunkSize           uint64
}

type BinlogSettings struct {
	Flavor   string
	GTID     bool
	LogBin   bool
	Format   string
	RowImage string
}

// ReaderOptions belong to one attempt. Signal is matched before data filters.
// Include can only narrow the source selection. Check is required and runs
// before each reader is handed to the caller.
type ReaderOptions struct {
	Signal  abstract.TableID
	Include func(abstract.TableID) bool
	Check   func(BinlogSettings) error
	// PrepareDDL is required. It runs before enqueueing, potentially concurrently
	// with AsyncPush, and must not advance iterator state.
	PrepareDDL func(item abstract.ChangeItem, database string, tables []abstract.TableID) (abstract.ChangeItem, error)
}
