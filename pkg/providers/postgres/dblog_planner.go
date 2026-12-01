package postgres

import (
	"math"

	"github.com/jackc/pgconn"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/providers/postgres/dblog"
)

// NewDBLogPlanner uses the source schema and the WAL reader's connection settings.
func NewDBLogPlanner(storage *Storage, src *PgSource) *dblog.Planner {
	planner := &dblog.Planner{
		Conn:            storage.Conn,
		LoadTableSchema: storage.LoadSchemaForTable,
		ShardingKeys:    storage.explicitShardingKeys,
		PartCount:       nil,
		WALConfig: func() (*pgconn.Config, error) {
			config, err := MakeConnConfigFromSrc(logger.Log, src)
			if err != nil {
				return nil, err
			}
			wal := config.Config.Copy()
			if !src.UsePolling {
				wal.RuntimeParams["replication"] = "database"
			}
			return wal, nil
		},
	}
	if storage.Config.SnapshotDegreeOfParallelism > 1 {
		planner.PartCount = func(relationBytes uint64) (uint64, error) {
			if storage.Config.DesiredTableSize == 0 {
				return 0, xerrors.Errorf("desired table part size must be positive")
			}
			limit := min(uint64(storage.Config.SnapshotDegreeOfParallelism), math.MaxInt32)
			return CalculatePartCount(relationBytes, storage.Config.DesiredTableSize, limit), nil
		}
	}
	return planner
}
