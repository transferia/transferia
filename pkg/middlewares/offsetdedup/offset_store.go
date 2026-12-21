package offsetdedup

import (
	"context"

	"github.com/transferia/transferia/pkg/abstract"
)

// Position is a unique watermark within a partition.
// Offset alone is not enough: one queue message (or WAL record) may
// expand into several ChangeItems that share Offset and differ by Index.
type Position struct {
	Offset uint64
	Index  int
}

// Checkpoint contains the saved queue position and, for PostgreSQL, the
// transaction position if the writer already supports it.
type Checkpoint struct {
	Legacy *Position
	V2     *Position
}

// OffsetStore provides the last persisted checkpoint from sink's storage.
// The table is supplied lazily from the first ChangeItem in the stream. One
// OffsetDedup instance serves exactly one table in one partition.
// Both positions are nil on a fresh start.
type OffsetStore interface {
	LoadCheckpoint(ctx context.Context, partition abstract.Partition, tableID abstract.TableID) (Checkpoint, error)
}

// OffsetStoreBuilder is an optional capability of QueueToS3Sink
// implementations that persist a restart watermark (e.g. Iceberg AsyncSink).
type OffsetStoreBuilder interface {
	BuildOffsetStore() OffsetStore
}
