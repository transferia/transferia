package dblog

import (
	"context"

	"github.com/google/uuid"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	xmaps "golang.org/x/exp/maps"
)

// A snapshotChunk is ready for delivery only after its last H/T.
type snapshotChunk struct {
	rows     map[string]abstract.ChangeItem
	rowCount uint64 // original size for progress, before WAL reconciliation
	reread   bool   // WAL through H/T must precede a reread snapshot
}

// A point lookup runs before WAL reaches its L. A requested key can be
// absent from rows if it moved between the previous H and this L.
type pointLookup struct {
	keys map[string]string
	rows map[string]abstract.ChangeItem
}

// chunkConflictResolver follows a single snapshot page across all its watermark
// windows. It never publishes data or advances the snapshot cursor.
type chunkConflictResolver struct {
	chunk       snapshotChunk
	keyImages   ChangeKeyImages
	inWindow    bool
	pending     map[string]string // snapshot key -> SQL PK tuple for the next lookup
	lookup      *pointLookup      // result waiting for its L
	resumeReset bool              // reset S at most once per page
}

func newChunkConflictResolver(rows map[string]abstract.ChangeItem, keyImages ChangeKeyImages) chunkConflictResolver {
	return chunkConflictResolver{
		chunk:       snapshotChunk{rows: rows, rowCount: uint64(len(rows)), reread: false},
		keyImages:   keyImages,
		inWindow:    false,
		pending:     nil,
		lookup:      nil,
		resumeReset: false,
	}
}

// nextPage starts a new page only after the previous one was acknowledged.
// Legacy scans infer the end from the page size; part scans wait for T.
func (r *chunkConflictResolver) nextPage(ctx context.Context, iter *IncrementalIterator) (bool, error) {
	items, err := iter.Next(ctx)
	if err != nil {
		return false, xerrors.Errorf("read next DBLog chunk: %w", err)
	}
	rows, err := ResolveChunkMapFromArr(items, iter.pkColNames, iter.itemConverter, r.keyImages)
	if err != nil {
		return false, xerrors.Errorf("index next DBLog chunk by primary key: %w", err)
	}
	*r = newChunkConflictResolver(rows, r.keyImages)
	return !iter.IsPartScan && r.chunk.rowCount != iter.limit, nil
}

func (r *chunkConflictResolver) expectedUUID(iter *IncrementalIterator) uuid.UUID {
	if r.inWindow {
		return iter.HighWatermarkUUID
	}
	return iter.LowWatermarkUUID
}

func (r *chunkConflictResolver) expects(mark WatermarkType, partScan bool) bool {
	if !r.inWindow {
		return mark == LowWatermarkType
	}
	return mark == HighWatermarkType || (partScan && mark == TerminalHighWatermarkType)
}

func (r *chunkConflictResolver) onLow() {
	if r.lookup != nil {
		// Changes before L are already reflected in the point lookup.
		xmaps.Copy(r.chunk.rows, r.lookup.rows)
		r.lookup = nil
		r.chunk.reread = true
	}
	r.inWindow = true
}

// onHigh returns nil instead of a deliverable chunk when it opens another
// window for conflicting keys. Keep reconciling the rest of the page until L.
func (r *chunkConflictResolver) onHigh(ctx context.Context, iter *IncrementalIterator, mark WatermarkType) (*snapshotChunk, error) {
	r.inWindow = false
	if len(r.pending) == 0 {
		return &r.chunk, nil
	}
	iter.logger.Infof("DBLog rereading %d conflicting keys for %s", len(r.pending), iter.tableQuery.TableID.Fqtn())
	rows, err := iter.reread(ctx, xmaps.Values(r.pending), mark)
	if err != nil {
		return nil, xerrors.Errorf("read conflicting keys: %w", err)
	}
	fresh, err := ResolveChunkMapFromArr(rows, iter.pkColNames, iter.itemConverter, r.keyImages)
	if err != nil {
		return nil, xerrors.Errorf("index refreshed rows: %w", err)
	}
	for key := range fresh {
		if _, ok := r.pending[key]; !ok {
			return nil, xerrors.New("reread returned an unexpected snapshot key")
		}
	}
	r.lookup = &pointLookup{keys: r.pending, rows: fresh}
	r.pending = nil
	return nil, nil
}

func (r *chunkConflictResolver) onRow(ctx context.Context, iter *IncrementalIterator, item *abstract.ChangeItem) error {
	if !r.inWindow && r.lookup == nil {
		return nil
	}
	oldKey, newKey, err := resolveChangeKeyImages(item, iter.pkColNames, iter.itemConverter, r.keyImages)
	if err != nil {
		return xerrors.Errorf("resolve WAL key images: %w", err)
	}
	_, oldRow := r.chunk.rows[oldKey]
	_, newRow := r.chunk.rows[newKey]
	_, pending := r.pending[oldKey]
	var refreshing bool
	if lookup := r.lookup; lookup != nil {
		_, refreshing = lookup.keys[oldKey]
	}
	// Follow an uncommitted row even if it moved before the next L and the
	// point lookup has already returned no row for its former key.
	delete(r.chunk.rows, oldKey)
	delete(r.chunk.rows, newKey)
	delete(r.pending, oldKey)
	delete(r.pending, newKey)
	if item.Kind != abstract.UpdateKind || !(oldRow || newRow || pending || refreshing) {
		return nil
	}
	if oldKey != newKey {
		// Part routing emits a delete and an upsert. Legacy UPDATE can affect zero rows.
		if iter.IsPartScan {
			return nil
		}
		// A move may cross the previous S. Before acknowledging its WAL, make a
		// crash restart the scan from the beginning until pushChunk replaces S.
		if !r.resumeReset {
			if _, err := iter.signalTable.CreateWatermark(ctx, iter.tableQuery.TableID, SuccessWatermarkType, nil); err != nil {
				return xerrors.Errorf("reset snapshot resume cursor for key move: %w", err)
			}
			r.resumeReset = true
		}
	} else {
		if refreshing { // the new SELECT includes changes before L
			return nil
		}
		if _, missing := MissingWritableColumn(item); !missing {
			// The legacy sink otherwise treats an omitted generated column as TOAST.
			if !iter.IsPartScan && item.IsToasted() {
				item.Kind = abstract.InsertKind
				item.OldKeys = abstract.EmptyOldKeys()
			}
			return nil
		}
	}
	// Always look up the new key, never the old predicate of a moving UPDATE.
	image := *item
	image.Kind = abstract.InsertKind
	values, err := PKeysToStringArr(&image, iter.pkColNames, iter.itemConverter)
	if err != nil {
		return xerrors.Errorf("represent new snapshot key: %w", err)
	}
	if r.pending == nil {
		r.pending = make(map[string]string)
	}
	r.pending[newKey] = MakeSQLTuple(values)
	return nil
}
