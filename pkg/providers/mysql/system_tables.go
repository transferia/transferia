package mysql

import (
	"slices"

	"github.com/transferia/transferia/pkg/abstract"
)

/*
"__table_transfer_progress":

	{name VARCHAR(255), lsn BIGINT, status ENUM('SnapshotWait', 'SyncWait', 'InSync')}
	Table (in target-DB) needed for resolving data overlapping during SNAPSHOT_AND_INCREMENT transfers.

"__tm_keeper":

	{server_id VARCHAR(100), file VARCHAR(1000), pos INTEGER}
	Table for storing current position in binlog for each transfer (by unique server_id of endpoint).

"__tm_gtid_keeper":

	{server_id VARCHAR(100), host VARCHAR(100), gtid VARCHAR(1000), flavor VARCHAR(100)}
	Table for saving Global Transaction IDs.
*/
const (
	TableTransferProgress = "__table_transfer_progress"
	TableTmGtidKeeper     = "__tm_gtid_keeper"
	TableTmKeeper         = "__tm_keeper"
)

// Registration, table discovery and checksum use the same list of reserved names.
var reservedBinlogTables []string
var systemTables = append([]string{TableTransferProgress, TableTmGtidKeeper, TableTmKeeper}, reservedBinlogTables...)

// Both POST and the CDC key check rediscover objects independently of Storage.TableList.
func excludeReservedTables(objects abstract.Includeable, reserved []string) abstract.IncludeableFunc {
	return func(table abstract.TableID) bool {
		return !slices.Contains(reserved, table.Name) && objects.Include(table)
	}
}

func isSystemTable(name string) bool {
	return slices.Contains(systemTables, name)
}
