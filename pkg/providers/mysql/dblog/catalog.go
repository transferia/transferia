package dblog

import (
	"context"
	"database/sql"
	"time"

	"github.com/transferia/transferia/pkg/abstract"
)

type ConstraintColumn struct {
	ColumnName      string
	ConstraintName  sql.NullString
	Position        int
	ReferencesTable bool
}

func NewConstraintColumn(column string, constraint sql.NullString, position int, referencesTable bool) ConstraintColumn {
	return ConstraintColumn{
		ColumnName:      column,
		ConstraintName:  constraint,
		Position:        position,
		ReferencesTable: referencesTable,
	}
}

// KeyPolicy is shared by table discovery, fresh schema reads and the binlog reader.
// Discovery includes unselected tables. Report a missing key as an empty list
// and validate required keys only after the transfer's filters have run.
type KeyPolicy interface {
	// SnapshotKey returns columns in index order and whether a synthetic key is allowed.
	SnapshotKey(abstract.TableID, []ConstraintColumn) ([]string, bool, error)
	NeedsConstraints(primaryKeySize int) bool
	// A nil key preserves the driver's original column order.
	BinlogKey(abstract.TableID, int, []ConstraintColumn) ([]string, error)
}

// Catalog owns its pool until Close. TableSchema refreshes one table.
// For a chunk, use the same connection for the fresh schema, session and SELECT.
// SELECT must return all columns in schema order, aliasing expressions
// to their column names. The caller closes the connection and result set
// and checks rows.Err.
type Catalog interface {
	Close()
	TableSchema(context.Context, abstract.TableDescription) (*abstract.TableSchema, error)
	// InferChunkSize uses the pool. Call it before pinning a connection when Runtime.ChunkSize is zero.
	InferChunkSize(context.Context, abstract.TableID) (uint64, error)
	Database() *sql.DB
	ReadLocation() *time.Location
	FreshTableSchema(context.Context, *sql.Conn, abstract.TableDescription) (*abstract.TableSchema, error)
	ConfigureReadSession(context.Context, *sql.Conn, *time.Location) error
	ReadRows(ctx context.Context, rows *sql.Rows, table abstract.TableDescription, schema *abstract.TableSchema,
		location *time.Location, batchSize uint64, lsn uint64, push abstract.Pusher) error
}
