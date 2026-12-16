package greenplum

import (
	"context"
	"net"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/transferia/transferia/internal/logger"
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/changeitem"
	"github.com/transferia/transferia/pkg/providers/greenplum/gpfdist"
	gpfdistbin "github.com/transferia/transferia/pkg/providers/greenplum/gpfdist/gpfdist_bin"
	"go.ytsaurus.tech/library/go/core/log"
	"golang.org/x/sync/errgroup"
)

var _ abstract.Storage = (*GpfdistStorage)(nil)

type GpfdistStorage struct {
	storage          *Storage
	src              *GpSource
	params           gpfdistbin.GpfdistParams
	tmpObjectsSuffix string
}

func NewGpfdistStorage(src *GpSource, mRegistry core_metrics.Registry, params gpfdistbin.GpfdistParams, tmpObjectsSuffix string) *GpfdistStorage {
	baseStorage := NewStorage(src, mRegistry)
	baseStorage.overridePostgresesCfg(pgStorageConfig{
		DisableCheckReplIdentity: true,
		DisableViewsExtraction:   true,
	})
	return &GpfdistStorage{
		storage:          baseStorage,
		src:              src,
		params:           params,
		tmpObjectsSuffix: tmpObjectsSuffix,
	}
}

func (s *GpfdistStorage) LoadTable(ctx context.Context, table abstract.TableDescription, pusher abstract.Pusher) error {
	rowsCount, err := s.ExactTableRowsCount(*abstract.NewTableID(table.Schema, table.Name))
	if err != nil {
		return xerrors.Errorf("unable to get table rows count: %w", err)
	}
	if rowsCount == 0 {
		return nil
	}
	schema, err := s.TableSchema(ctx, table)
	if err != nil {
		return xerrors.Errorf("unable to retrive table schema: %w", err)
	}

	conn, err := coordinatorConnFromStorage(s.storage)
	if err != nil {
		return xerrors.Errorf("unable to init coordinator conn: %w", err)
	}
	localAddr, err := localAddrFromStorage(s.storage)
	if err != nil {
		return xerrors.Errorf("unable to get local address: %w", err)
	}
	mode := gpfdistbin.ExportTable

	// Step 1. Run gpfdists and PipeReaders.
	if s.params.ThreadsCount <= 0 {
		return xerrors.Errorf("gpfdist parallel setting (%d) should be positive", s.params.ThreadsCount)
	}
	gpfdists := make([]*gpfdistbin.Gpfdist, s.params.ThreadsCount)
	locations := make([]string, s.params.ThreadsCount)
	pipeReaders := make([]*gpfdist.PipeReader, s.params.ThreadsCount)
	for i := range gpfdists {
		gpfdists[i], err = gpfdistbin.InitGpfdist(s.params, localAddr, mode, i)
		if err != nil {
			return xerrors.Errorf("unable to init gpfdist #%d: %w", i, err)
		}
		locations[i] = gpfdists[i].Location()
		// Async run PipesReader which will parse data from pipes and push it.
		pipeReaders[i] = gpfdist.NewPipeReader(gpfdists[i], itemTemplate(table, schema))
		go pipeReaders[i].Run(pusher)
	}
	logger.Log.Infof("%d gpfdists for storage initialized", len(gpfdists))

	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		for _, reader := range pipeReaders {
			if reader != nil {
				if _, err := reader.Close(ctx); err != nil {
					logger.Log.Warn("Unable to close pipe reader", log.Error(err))
				}
			}
		}
		for _, gpfd := range gpfdists {
			if err := gpfd.Stop(); err != nil {
				logger.Log.Error("Unable to stop gpfdist", log.Error(err))
			}
		}
	}()

	// Step 2. Run gpfdist export through external table.
	extRows, err := gpfdistbin.RunAndCommitExternalTableTransaction(
		ctx, mode.ToExternalTableMode(), table.ID(), schema, locations,
		conn, s.params.ServiceSchema, s.tmpObjectsSuffix,
	)
	if err != nil {
		return xerrors.Errorf("unable to create external table and insert rows: %w", err)
	}
	logger.Log.Info("Gpfdist storage external table transaction finished")

	// Step 3. Wait PipeReaders rows count is equal to external table rows count and close them.
	waitReadersCtx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	if err := waitPipeReaders(waitReadersCtx, pipeReaders, extRows); err != nil {
		return xerrors.Errorf("unable to wait pipe readers: %w", err)
	}

	logger.Log.Info("Gpfdist storage done loading table")
	return nil
}

func waitPipeReaders(ctx context.Context, pipeReaders []*gpfdist.PipeReader, extRows int64) error {
	// Wait until all data is transfered.
	if err := waitRowsCount(ctx, pipeReaders, extRows); err != nil {
		return xerrors.Errorf("unable to wait pipe readers rows count: %w", err)
	}
	// Needed number of rows transfered, close all readers and get final exact pipe rows count.
	pipeRows := atomic.Int64{}
	eg := errgroup.Group{}
	for _, pipeReader := range pipeReaders {
		eg.Go(func() error {
			beforeStop := time.Now()
			rows, err := pipeReader.Close(ctx)
			logger.Log.Infof("Pipe reader stopped in %s", time.Since(beforeStop))
			pipeRows.Add(rows)
			return err
		})
	}
	if err := eg.Wait(); err != nil {
		return xerrors.Errorf("unable to read pipes and push rows: %w", err)
	}
	if extRows != pipeRows.Load() {
		return xerrors.Errorf("to pipe pushed %d rows, to external table - %d", pipeRows.Load(), extRows)
	}
	return nil
}

func waitRowsCount(ctx context.Context, readers []*gpfdist.PipeReader, needRows int64) error {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
		sum := int64(0)
		for _, reader := range readers {
			cur, err := reader.Status()
			if err != nil {
				return xerrors.Errorf("pipe reader failed: %w", err)
			}
			sum += cur
		}
		if sum >= needRows {
			return nil
		}
	}
}

func itemTemplate(table abstract.TableDescription, schema *abstract.TableSchema) abstract.ChangeItem {
	return abstract.ChangeItem{
		ID:               uint32(0),
		LSN:              uint64(0),
		CommitTime:       uint64(time.Now().UTC().UnixNano()),
		Counter:          0,
		Kind:             abstract.InsertKind,
		Schema:           table.Schema,
		Table:            table.Name,
		PartID:           table.GeneratePartID(),
		ColumnNames:      schema.Columns().ColumnNames(),
		ColumnValues:     nil,
		TableSchema:      schema,
		OldKeys:          abstract.EmptyOldKeys(),
		Size:             abstract.EmptyEventSize(),
		TxID:             "",
		Query:            "",
		QueueMessageMeta: changeitem.QueueMessageMeta{TopicName: "", PartitionNum: 0, Offset: 0, Index: 0, SourcePositionV2: nil},
	}
}

func coordinatorConnFromStorage(storage *Storage) (*pgxpool.Pool, error) {
	coordinator, err := storage.PGStorage(context.Background(), Coordinator())
	if err != nil {
		return nil, err
	}
	return coordinator.Conn, nil
}

// localAddrFromStorage returns host for external connections (from GreenPlum VMs to Transfer VMs).
func localAddrFromStorage(storage *Storage) (net.IP, error) {
	var gpAddr *GpHP
	var err error
	if storage.config.MDBClusterID() != "" {
		if gpAddr, _, err = storage.ResolveDbaasMasterHosts(); err != nil {
			return nil, xerrors.Errorf("unable to resolve dbaas master host: %w", err)
		}
	} else {
		if gpAddr, err = storage.config.Connection.OnPremises.Coordinator.AnyAvailable(); err != nil {
			return nil, xerrors.Errorf("unable to get coordinator host: %w", err)
		}
	}
	return gpfdist.LocalAddrFromStorage(gpAddr.String())
}

func (s *GpfdistStorage) Close() { s.storage.Close() }

func (s *GpfdistStorage) Ping() error { return s.storage.Ping() }

func (s *GpfdistStorage) TableSchema(ctx context.Context, table abstract.TableDescription) (*abstract.TableSchema, error) {
	return s.storage.TableSchema(ctx, table)
}

func (s *GpfdistStorage) TableList(filter abstract.IncludeTableList) (abstract.TableMap, error) {
	return s.storage.TableList(filter)
}

func (s *GpfdistStorage) ExactTableRowsCount(table abstract.TableID) (uint64, error) {
	return s.storage.ExactTableRowsCount(table)
}

func (s *GpfdistStorage) EstimateTableRowsCount(table abstract.TableID) (uint64, error) {
	return s.storage.EstimateTableRowsCount(table)
}

func (s *GpfdistStorage) TableExists(table abstract.TableID) (bool, error) {
	return s.storage.TableExists(table)
}
