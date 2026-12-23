package dblog

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/dblog"
	"github.com/transferia/transferia/pkg/dblog/tablequery"
	"go.ytsaurus.tech/library/go/core/log"
)

type queriableStorage interface {
	abstract.SizeableStorage
	tablequery.TableQueryable
}

var _ tablequery.TableQueryable = (*partQueryStorage)(nil)
var _ dblog.WatermarkedChunkReader = (*partQueryStorage)(nil)

type partQueryStorage struct {
	tablequery.TableQueryable
	lower, baseFilter abstract.WhereStatement
}

func newPartQueryStorage(storage tablequery.TableQueryable, part Part, filter abstract.WhereStatement) (tablequery.TableQueryable, error) {
	lowerPart, upperPart := part, part
	lowerPart.Upper, upperPart.Lower = nil, nil
	lower, err := lowerPart.Predicate()
	if err != nil {
		return nil, xerrors.Errorf("build lower bound: %w", err)
	}
	upper, err := upperPart.Predicate()
	if err != nil {
		return nil, xerrors.Errorf("build upper bound: %w", err)
	}
	return partQueryStorage{
		TableQueryable: storage,
		lower:          lower,
		baseFilter:     abstract.FiltersIntersection(upper, filter),
	}, nil
}

func (s partQueryStorage) LoadQueryTable(ctx context.Context, query tablequery.TableQuery, pusher abstract.Pusher) error {
	return s.TableQueryable.LoadQueryTable(ctx, s.applyPartFilter(query), pusher)
}

// Forward the watermark through the shard wrapper without changing its bounds.
func (s partQueryStorage) LoadChunkAfterWatermark(ctx context.Context, query tablequery.TableQuery, low uuid.UUID, pusher abstract.Pusher) error {
	reader, ok := s.TableQueryable.(dblog.WatermarkedChunkReader)
	if !ok {
		return s.LoadQueryTable(ctx, query, pusher)
	}
	if err := reader.LoadChunkAfterWatermark(ctx, s.applyPartFilter(query), low, pusher); err != nil {
		return xerrors.Errorf("read DBLog part after low watermark %s: %w", low, err)
	}
	return nil
}

func (s partQueryStorage) applyPartFilter(query tablequery.TableQuery) tablequery.TableQuery {
	// The iterator supplies only the cursor. With both lower bounds PostgreSQL
	// may rescan a composite index from the start of the part on every chunk.
	if query.Filter == dblog.AlwaysTrueWhereStatement || query.Filter == abstract.NoFilter {
		query.Filter = s.lower
	}
	query.Filter = abstract.FiltersIntersection(s.baseFilter, query.Filter)
	return query
}

type storageCallbacks struct {
	onProgressReset         func()
	chunkCompletionCallback func(uint64)
	betweenWatermarks       []func()
}

type Storage struct {
	logger log.Logger

	src       abstract.Source
	pgStorage queriableStorage
	conn      *pgxpool.Pool

	chunkSize uint64

	transferID   string
	represent    dblog.ChangeItemConverter
	keeperSchema string
	callbacks    storageCallbacks
	part         *Part
	partSignal   *PartSignalTable
}

// StorageOption configures optional DBLog callbacks.
type StorageOption func(*Storage)

// WithPart applies the range to snapshot reads and WAL. Table filters should only add scan restrictions.
func WithPart(part Part, signal *PartSignalTable) StorageOption {
	return func(s *Storage) {
		s.part = &part
		s.partSignal = signal
	}
}

// WithOnProgressReset sets the callback run when a table is read from the beginning.
func WithOnProgressReset(callback func()) StorageOption {
	return func(s *Storage) { s.callbacks.onProgressReset = callback }
}

// WithChunkCompletionCallback sets the callback run after a chunk is pushed and its watermark is saved.
func WithChunkCompletionCallback(callback func(uint64)) StorageOption {
	return func(s *Storage) { s.callbacks.chunkCompletionCallback = callback }
}

// WithBetweenWatermarks adds callbacks run between the low and high watermarks of non-empty chunks.
func WithBetweenWatermarks(callbacks ...func()) StorageOption {
	return func(s *Storage) { s.callbacks.betweenWatermarks = append(s.callbacks.betweenWatermarks, callbacks...) }
}

func NewStorage(
	logger log.Logger,
	src abstract.Source,
	pgStorage queriableStorage,
	conn *pgxpool.Pool,
	chunkSize uint64,
	transferID string,
	keeperSchema string,
	represent dblog.ChangeItemConverter,
	opts ...StorageOption,
) (abstract.Storage, error) {
	s := &Storage{
		logger:       log.With(logger, log.Any("component", "dblog")),
		src:          src,
		pgStorage:    pgStorage,
		conn:         conn,
		chunkSize:    chunkSize,
		transferID:   transferID,
		keeperSchema: keeperSchema,
		represent:    represent,
		part:         nil,
		partSignal:   nil,
		callbacks: storageCallbacks{
			onProgressReset:         nil,
			chunkCompletionCallback: nil,
			betweenWatermarks:       nil,
		},
	}
	for _, opt := range opts {
		opt(s)
	}
	if s.part != nil && s.partSignal == nil {
		return nil, xerrors.New("DBLog part requires its prepared signal table")
	}
	return s, nil
}

func (s *Storage) Close() {
	s.pgStorage.Close()
}

func (s *Storage) Ping() error {
	return s.pgStorage.Ping()
}

func (s *Storage) LoadTable(ctx context.Context, tableDescr abstract.TableDescription, pusher abstract.Pusher) error {
	var pkColNames []string
	var err error
	if s.part == nil {
		pkColNames, err = dblog.ResolvePrimaryKeyColumns(ctx, s.pgStorage, tableDescr.ID(), CheckTypeCompatibility)
		if err != nil {
			return xerrors.Errorf("unable to get primary key: %w", err)
		}
	} else {
		if tableDescr.ID() != s.part.Table {
			return xerrors.New("DBLog part does not belong to the requested table")
		}
		pkColNames = make([]string, len(s.part.PrimaryKey))
		for i, column := range s.part.PrimaryKey {
			pkColNames[i] = column.Schema.ColumnName
		}
	}

	chunkSize := s.chunkSize

	if chunkSize == 0 {
		chunkSize, err = dblog.InferChunkSize(s.pgStorage, tableDescr.ID(), dblog.DefaultChunkSizeInBytes)
		if err != nil {
			return xerrors.Errorf("unable to generate chunk size: %w", err)
		}
		s.logger.Infof("Storage.LoadTable - inferred chunkSize: %d", chunkSize)
	} else {
		s.logger.Infof("Storage.LoadTable - from config chunkSize: %d", chunkSize)
	}

	pgSignalTable := s.partSignal
	var walNormalize dblog.WALNormalize
	var keyImages dblog.ChangeKeyImages
	if s.part == nil {
		pgSignalTable, err = NewPgSignalTable(ctx, s.conn, s.logger, s.transferID, s.keeperSchema)
		if err != nil {
			return xerrors.Errorf("unable to create signal table: %w", err)
		}
	} else {
		completed, err := s.partSignal.IsComplete(ctx, tableDescr.ID())
		if err != nil {
			return xerrors.Errorf("read DBLog completion: %w", err)
		}
		if completed {
			return nil
		}
		filter, err := NewWALFilter([]Part{*s.part})
		if err != nil {
			return xerrors.Errorf("prepare DBLog part WAL filter: %w", err)
		}
		walNormalize = filter.Normalize
		if s.part.Mode == TableModeRanges {
			keyImages = filter.ResolveKeyImages
		}
	}

	tableQuery := tablequery.NewTableQuery(tableDescr.ID(), true, tableDescr.Filter, 0, chunkSize)
	var queryStorage tablequery.TableQueryable = s.pgStorage
	if s.part != nil {
		queryStorage, err = newPartQueryStorage(s.pgStorage, *s.part, tableQuery.Filter)
		if err != nil {
			return err
		}
		tableQuery.Filter = abstract.NoFilter
		for _, name := range pkColNames {
			tableQuery.QuotedPrimaryKey = append(tableQuery.QuotedPrimaryKey, pgx.Identifier{name}.Sanitize())
		}
	}
	s.logger.Infof("Storage.LoadTable - tableQuery: %v", tableQuery)
	lowBound, err := pgSignalTable.readLowBound(ctx, tableDescr.ID())
	if err != nil {
		return xerrors.Errorf("read DBLog chunk cursor: %w", err)
	}
	s.logger.Infof("Storage.LoadTable - lowBound: %v", lowBound)
	if len(lowBound) == 0 && s.callbacks.onProgressReset != nil {
		s.callbacks.onProgressReset()
	}

	iterator, err := dblog.NewIncrementalIterator(
		s.logger,
		queryStorage,
		tableQuery,
		pgSignalTable,
		s.represent,
		pkColNames,
		lowBound,
		chunkSize,
		s.callbacks.betweenWatermarks...,
	)
	if err != nil {
		return xerrors.Errorf("unable to build iterator, err: %w", err)
	}

	iterator.IsPartScan = s.part != nil
	items, err := iterator.Next(ctx)
	if err != nil {
		return xerrors.Errorf("failed to do initial iteration: %w", err)
	}

	s.logger.Infof("Storage.LoadTable - first iteration done, extacted items: %d", len(items))

	chunk, err := dblog.ResolveChunkMapFromArr(items, pkColNames, s.represent, keyImages)
	if err != nil {
		return xerrors.Errorf("failed to resolve chunk: %w", err)
	}

	asyncSink := dblog.NewIncrementalAsyncSink(
		ctx,
		s.logger,
		pgSignalTable,
		tableDescr.ID(),
		iterator,
		pkColNames,
		chunk,
		s.represent,
		func() { s.src.Stop() },
		pusher,
		s.callbacks.chunkCompletionCallback,
		walNormalize,
		keyImages,
	)

	err = s.src.Run(asyncSink)
	if s.part != nil && context.Cause(ctx) != nil {
		return xerrors.Errorf("DBLog part scan interrupted: %w", context.Cause(ctx))
	}
	if err != nil {
		s.src.Stop()
		return xerrors.Errorf("unable to run worker: %w", err)
	}
	if s.partSignal != nil {
		completed, err := s.partSignal.IsComplete(ctx, tableDescr.ID())
		if err != nil {
			return xerrors.Errorf("verify DBLog completion: %w", err)
		}
		if !completed {
			return xerrors.New("DBLog part stopped before durable scan completion")
		}
	}

	return nil
}

func (s *Storage) TableSchema(ctx context.Context, table abstract.TableDescription) (*abstract.TableSchema, error) {
	return s.pgStorage.TableSchema(ctx, table)
}

func (s *Storage) TableList(filter abstract.IncludeTableList) (abstract.TableMap, error) {
	return s.pgStorage.TableList(filter)
}

func (s *Storage) ExactTableRowsCount(table abstract.TableID) (uint64, error) {
	return s.pgStorage.ExactTableRowsCount(table)
}

func (s *Storage) EstimateTableRowsCount(table abstract.TableID) (uint64, error) {
	return s.pgStorage.EstimateTableRowsCount(table)
}

func (s *Storage) TableExists(table abstract.TableID) (bool, error) {
	return s.pgStorage.TableExists(table)
}
