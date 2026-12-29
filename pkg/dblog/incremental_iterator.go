package dblog

import (
	"context"
	"strings"

	"github.com/google/uuid"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/dblog/tablequery"
	"go.ytsaurus.tech/library/go/core/log"
)

// WatermarkedChunkReader reads a chunk on a connection that must first observe
// the low watermark committed by the iterator. Primary readers need only TableQueryable.
type WatermarkedChunkReader interface {
	LoadChunkAfterWatermark(ctx context.Context, query tablequery.TableQuery, lowWatermarkUUID uuid.UUID, push abstract.Pusher) error
}

type IncrementalIterator struct {
	logger log.Logger

	storage     tablequery.TableQueryable
	tableQuery  *tablequery.TableQuery
	signalTable SignalTable

	itemConverter ChangeItemConverter
	pkColNames    []string
	lowBound      []string
	limit         uint64
	baseFilter    abstract.WhereStatement

	// IsPartScan ends the last window with T so the snapshot reader can take over.
	IsPartScan bool

	LowWatermarkUUID  uuid.UUID
	HighWatermarkUUID uuid.UUID

	betweenMarksOpts []func()
}

func NewIncrementalIterator(
	logger log.Logger,
	storage tablequery.TableQueryable,
	tableQuery *tablequery.TableQuery,
	signalTable SignalTable,
	itemConverter ChangeItemConverter,
	pkColNames []string,
	lowBound []string,
	limit uint64,
	betweenMarksOpts ...func(),
) (*IncrementalIterator, error) {
	iter := &IncrementalIterator{
		logger:            logger,
		storage:           storage,
		tableQuery:        tableQuery,
		signalTable:       signalTable,
		itemConverter:     itemConverter,
		pkColNames:        pkColNames,
		lowBound:          lowBound,
		limit:             limit,
		baseFilter:        tableQuery.Filter,
		LowWatermarkUUID:  uuid.New(),
		HighWatermarkUUID: uuid.New(),
		betweenMarksOpts:  betweenMarksOpts,
		IsPartScan:        false,
	}

	return iter, nil
}

func (i *IncrementalIterator) Next(ctx context.Context) ([]abstract.ChangeItem, error) {
	keyColumns := i.tableQuery.QuotedPrimaryKey
	if keyColumns == nil {
		keyColumns = i.pkColNames
	}
	pkFilter := MakeNextWhereStatement(keyColumns, i.lowBound)
	i.tableQuery.Filter = abstract.FiltersIntersection(i.baseFilter, pkFilter)
	i.logger.Infof("IncrementalIterator::Next - i.tableQuery.Filter: %s", i.tableQuery.Filter)
	return i.readWindow(ctx, *i.tableQuery, "")
}

// reread opens a new window for the conflicting keys, not a new page. Neither
// the cursor nor the original H/T decision depends on how many rows still exist.
func (i *IncrementalIterator) reread(ctx context.Context, tuples []string, closingMark WatermarkType) ([]abstract.ChangeItem, error) {
	query := *i.tableQuery
	columns := query.QuotedPrimaryKey
	if columns == nil {
		for _, name := range i.pkColNames {
			columns = append(columns, `"`+strings.ReplaceAll(name, `"`, `""`)+`"`)
		}
	}
	keys := abstract.WhereStatement(MakeSQLTuple(columns) + " IN " + MakeSQLTuple(tuples))
	query.Filter = abstract.FiltersIntersection(i.baseFilter, keys)
	query.Offset, query.Limit = 0, uint64(len(tuples))
	return i.readWindow(ctx, query, closingMark)
}

func (i *IncrementalIterator) readWindow(ctx context.Context, query tablequery.TableQuery, closingMark WatermarkType) ([]abstract.ChangeItem, error) {
	lowWatermarkUUID, err := i.signalTable.CreateWatermark(ctx, i.tableQuery.TableID, LowWatermarkType, i.lowBound)
	if err != nil {
		return nil, xerrors.Errorf("Failed to create watermark when selecting chunk: %w", err)
	}

	i.logger.Infof("created low watermark, uuid: %s", lowWatermarkUUID.String())

	i.LowWatermarkUUID = lowWatermarkUUID

	chunk := make([]abstract.ChangeItem, 0, query.Limit)
	chunkPusher := func(items []abstract.ChangeItem) error {
		chunk = append(chunk, items...)

		return nil
	}

	if reader, ok := i.storage.(WatermarkedChunkReader); ok {
		err = reader.LoadChunkAfterWatermark(ctx, query, lowWatermarkUUID, chunkPusher)
	} else {
		err = i.storage.LoadQueryTable(ctx, query, chunkPusher)
	}
	if err != nil {
		return nil, xerrors.Errorf("unable to load table: %s, err: %w", i.tableQuery.TableID, err)
	}

	if closingMark == "" {
		if len(chunk) != 0 {
			lastKey, err := PKeysToStringArr(&chunk[len(chunk)-1], i.pkColNames, i.itemConverter)
			if err != nil {
				return nil, xerrors.Errorf("unable to get key value: %w", err)
			}
			i.lowBound = lastKey
		}
		closingMark = HighWatermarkType
		if i.IsPartScan && uint64(len(chunk)) < i.limit {
			closingMark = TerminalHighWatermarkType
		}
	}
	if len(chunk) != 0 {
		for _, opt := range i.betweenMarksOpts {
			opt()
		}
	}
	highWatermarkUUID, err := i.signalTable.CreateWatermark(ctx, i.tableQuery.TableID, closingMark, i.lowBound)
	if err != nil {
		return nil, xerrors.Errorf("create closing watermark: %w", err)
	}

	i.logger.Infof("created high watermark, uuid: %s", highWatermarkUUID.String())

	i.HighWatermarkUUID = highWatermarkUUID

	return chunk, nil
}
