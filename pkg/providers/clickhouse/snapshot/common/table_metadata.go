package ch_eo_common

import "github.com/transferia/transferia/library/go/core/xerrors"

// TableMetadata contains the identity and physical part metadata of one table.
type TableMetadata struct {
	UUID         string
	RowCount     uint64
	PartitionIDs []string
}

func NewTableMetadata(tableUUID string) TableMetadata {
	return TableMetadata{UUID: tableUUID, RowCount: 0, PartitionIDs: nil}
}

func (m TableMetadata) Check(table OwnedTable, expectedRows uint64) error {
	if m.UUID != table.ExpectedTableUUID {
		return xerrors.Errorf("snapshot UUID changed on %s/%s: expected %s, found %s", table.CommandHostName, table.TableName, table.ExpectedTableUUID, m.UUID)
	}
	if m.RowCount != expectedRows {
		return newRowCountMismatch(table.CommandHostName, table.TableName, expectedRows, m.RowCount)
	}
	return nil
}
