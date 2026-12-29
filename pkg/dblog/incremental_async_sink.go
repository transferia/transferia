package dblog

import (
	"context"

	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/util"
	"go.ytsaurus.tech/library/go/core/log"
	xmaps "golang.org/x/exp/maps"
)

// incrementalWindow tracks scan completion across snapshot pages.
type incrementalWindow struct {
	isLastIncrement bool
	partComplete    bool
	scanErr         error
}

// sinkHooks are the callbacks the sink uses to publish a closed chunk and the WAL around it.
type sinkHooks struct {
	stopCallback            func()
	outputPusher            abstract.Pusher
	chunkCompletionCallback func(uint64) // called after the chunk is pushed and its success watermark is saved; nil is ok
	// walNormalize rewrites one WAL segment after its original keys have removed snapshot rows.
	// It assigns part ownership and may drop or split an effect. Nil pushes the segment unchanged.
	walNormalize WALNormalize
}

type IncrementalAsyncSink struct {
	ctx    context.Context
	logger log.Logger

	signalTable SignalTable

	tableID       abstract.TableID // tableID of transferring table
	tableIterator *IncrementalIterator

	window           incrementalWindow
	conflictResolver chunkConflictResolver
	hooks            sinkHooks
}

func NewIncrementalAsyncSink(
	ctx context.Context,
	logger log.Logger,
	signalTable SignalTable,
	table abstract.TableID,
	tableIterator *IncrementalIterator,
	chunk map[string]abstract.ChangeItem,
	stopCallback func(),
	outputPusher abstract.Pusher,
	chunkCompletionCallback func(uint64),
	walNormalize WALNormalize,
	keyImages ChangeKeyImages,
) *IncrementalAsyncSink {
	return &IncrementalAsyncSink{
		ctx:           ctx,
		logger:        logger,
		signalTable:   signalTable,
		tableID:       table,
		tableIterator: tableIterator,
		window: incrementalWindow{
			isLastIncrement: false,
			partComplete:    false,
			scanErr:         nil,
		},
		conflictResolver: newChunkConflictResolver(chunk, keyImages),
		hooks: sinkHooks{
			stopCallback:            stopCallback,
			outputPusher:            outputPusher,
			chunkCompletionCallback: chunkCompletionCallback,
			walNormalize:            walNormalize,
		},
	}
}

func (s *IncrementalAsyncSink) Close() error {
	return nil
}

func (s *IncrementalAsyncSink) AsyncPush(items []abstract.ChangeItem) chan error {
	if s.window.partComplete || s.window.scanErr != nil {
		return util.MakeChanWithError(s.window.scanErr)
	}
	// Streaming can dispatch another batch before its ack loop sees this error.
	s.window.scanErr = s.applyBatch(items)
	return util.MakeChanWithError(s.window.scanErr)
}

func (s *IncrementalAsyncSink) applyBatch(items []abstract.ChangeItem) error {
	wal := items[:0]
	if s.tableIterator.IsPartScan {
		// Keep the original watermarks intact until the publisher confirms the part's batch.
		wal = make([]abstract.ChangeItem, 0, len(items))
	}
	sawFinalWatermark := false
	for _, item := range items {
		if item.Table == "__consumer_keeper" {
			continue
		}

		if ok, watermarkType := s.signalTable.IsWatermark(&item, s.tableID, s.conflictResolver.expectedUUID(s.tableIterator)); ok && !sawFinalWatermark {
			s.logger.Infof("watermark found: %s", watermarkType)

			if !s.conflictResolver.expects(watermarkType, s.tableIterator.IsPartScan) {
				continue
			}

			if watermarkType == LowWatermarkType {
				s.conflictResolver.onLow()
				continue
			}
			var err error
			wal, sawFinalWatermark, err = s.closeWindow(watermarkType, wal)
			if err != nil {
				return xerrors.Errorf("close snapshot window for %s: %w", s.tableID.Fqtn(), err)
			}
			if sawFinalWatermark && s.tableIterator.IsPartScan {
				break // Main delivers WAL after T.
			}
			continue
		}

		if abstract.IsSystemTable(item.Table) {
			s.logger.Infof("skipping push of system table event: %s", item.Table)
			continue
		}
		if item.TableID() == s.tableID && item.IsRowEvent() {
			if err := s.conflictResolver.onRow(s.ctx, s.tableIterator, &item); err != nil {
				return xerrors.Errorf("reconcile snapshot for %s with WAL at LSN %d: %w", s.tableID.Fqtn(), item.LSN, err)
			}
		}
		// Polling must be able to acknowledge WAL without waiting for H.
		wal = append(wal, item)
	}

	if err := s.pushWAL(wal); err != nil {
		return xerrors.Errorf("apply trailing WAL: %w", err)
	}
	if sawFinalWatermark {
		if s.tableIterator.IsPartScan {
			if _, err := s.signalTable.CreateWatermark(s.ctx, s.tableID, PartCompleteWatermarkType, nil); err != nil {
				return xerrors.Errorf("complete snapshot scan: %w", err)
			}
			s.window.partComplete = true
		}
		s.hooks.stopCallback()
	}

	return nil
}

// closeWindow returns the unflushed WAL and whether the scan is complete.
func (s *IncrementalAsyncSink) closeWindow(mark WatermarkType, wal []abstract.ChangeItem) ([]abstract.ChangeItem, bool, error) {
	iter := s.tableIterator
	chunk, err := s.conflictResolver.onHigh(s.ctx, iter, mark)
	if err != nil {
		return nil, false, xerrors.Errorf("reconcile snapshot at %s: %w", mark, err)
	}
	if chunk == nil {
		return wal, false, nil // another lookup is in flight
	}
	if chunk.reread && len(wal) != 0 {
		if err := s.pushWAL(wal); err != nil {
			return nil, false, xerrors.Errorf("apply WAL before refreshed snapshot: %w", err)
		}
		wal = nil
	}
	if err := s.pushChunk(chunk); err != nil {
		return nil, false, xerrors.Errorf("complete snapshot chunk: %w", err)
	}
	if mark == TerminalHighWatermarkType || s.window.isLastIncrement {
		return wal, true, nil
	}

	s.window.isLastIncrement, err = s.conflictResolver.nextPage(s.ctx, iter)
	return wal, false, err
}

func (s *IncrementalAsyncSink) pushChunk(chunk *snapshotChunk) error {
	if err := s.hooks.outputPusher(xmaps.Values(chunk.rows)); err != nil {
		return xerrors.Errorf("failed to push chunk: %w", err)
	}

	if _, err := s.signalTable.CreateWatermark(s.ctx, s.tableID, SuccessWatermarkType, s.tableIterator.lowBound); err != nil {
		return xerrors.Errorf("failed to create success watermark: %w", err)
	}

	if s.hooks.chunkCompletionCallback != nil {
		s.hooks.chunkCompletionCallback(chunk.rowCount)
	}

	return nil
}

func (s *IncrementalAsyncSink) pushWAL(items []abstract.ChangeItem) error {
	if s.hooks.walNormalize != nil && len(items) != 0 {
		var err error
		items, err = s.hooks.walNormalize(s.ctx, items)
		if err != nil {
			return xerrors.Errorf("normalize WAL ownership: %w", err)
		}
	}
	if s.tableIterator.IsPartScan && len(items) == 0 {
		return nil
	}
	return s.hooks.outputPusher(items)
}
