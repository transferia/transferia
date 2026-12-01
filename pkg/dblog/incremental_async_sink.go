package dblog

import (
	"context"

	"github.com/google/uuid"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/util"
	"go.ytsaurus.tech/library/go/core/log"
	xmaps "golang.org/x/exp/maps"
)

// incrementalWindow tracks the open watermark window and how a part scan stops.
type incrementalWindow struct {
	inWindow        bool
	isLastIncrement bool
	partComplete    bool
	partScanErr     error
}

// snapshotChunk is one snapshot page. WAL deletes remove its rows by primary key.
type snapshotChunk struct {
	primaryKey    []string
	rowCount      uint64
	rows          map[string]abstract.ChangeItem
	itemConverter ChangeItemConverter
	// keyImages returns both original primary-key images before WAL routing.
	// Those images index the snapshot chunk and remove its rows. Nil uses the default key encoding.
	keyImages ChangeKeyImages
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

	window incrementalWindow
	chunk  snapshotChunk
	hooks  sinkHooks
}

func NewIncrementalAsyncSink(
	ctx context.Context,
	logger log.Logger,
	signalTable SignalTable,
	table abstract.TableID,
	tableIterator *IncrementalIterator,
	primaryKey []string,
	chunk map[string]abstract.ChangeItem,
	itemConverter ChangeItemConverter,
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
			inWindow:        false,
			isLastIncrement: false,
			partComplete:    false,
			partScanErr:     nil,
		},
		chunk: snapshotChunk{
			primaryKey:    primaryKey,
			rowCount:      uint64(len(chunk)),
			rows:          chunk,
			itemConverter: itemConverter,
			keyImages:     keyImages,
		},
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

func (s *IncrementalAsyncSink) isExpectedWatermarkOfType(watermarkType WatermarkType) bool {
	if s.window.inWindow {
		return watermarkType == HighWatermarkType || (s.tableIterator.IsPartScan && watermarkType == TerminalHighWatermarkType)
	} else {
		return watermarkType == LowWatermarkType
	}
}

func (s *IncrementalAsyncSink) expectedUUID() uuid.UUID {
	if s.window.inWindow {
		return s.tableIterator.HighWatermarkUUID
	} else {
		return s.tableIterator.LowWatermarkUUID
	}
}

func (s *IncrementalAsyncSink) AsyncPush(items []abstract.ChangeItem) chan error {
	if s.window.partComplete || s.window.partScanErr != nil {
		return util.MakeChanWithError(s.window.partScanErr)
	}
	err := s.applyBatch(items)
	if s.tableIterator.IsPartScan {
		// Streaming can dispatch another batch before its ack loop sees this error.
		s.window.partScanErr = err
	}
	return util.MakeChanWithError(err)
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

		if ok, watermarkType := s.signalTable.IsWatermark(&item, s.tableID, s.expectedUUID()); ok && !sawFinalWatermark {
			s.logger.Infof("watermark found: %s", watermarkType)

			if !s.isExpectedWatermarkOfType(watermarkType) {
				continue
			}

			if s.window.inWindow {
				s.window.inWindow = false

				if err := s.pushChunk(); err != nil {
					return err
				}

				if watermarkType == TerminalHighWatermarkType || s.window.isLastIncrement {
					sawFinalWatermark = true
					if s.tableIterator.IsPartScan {
						break // Main delivers WAL after T.
					}
					continue
				}

				chunk, err := s.tableIterator.Next(s.ctx)
				if err != nil {
					return xerrors.Errorf("read next DBLog chunk: %w", err)
				}

				s.chunk.rows, err = ResolveChunkMapFromArr(chunk, s.chunk.primaryKey, s.chunk.itemConverter, s.chunk.keyImages)
				if err != nil {
					return xerrors.Errorf("index next DBLog chunk by primary key: %w", err)
				}

				s.chunk.rowCount = uint64(len(s.chunk.rows))
				if !s.tableIterator.IsPartScan {
					s.window.isLastIncrement = len(s.chunk.rows) != int(s.tableIterator.limit)
				}

			} else {
				s.window.inWindow = true
			}

		} else {
			if abstract.IsSystemTable(item.Table) {
				s.logger.Infof("skipping push of system table event: %s", item.Table)
				continue
			}

			wal = append(wal, item)
			if item.TableID() != s.tableID || !s.window.inWindow {
				continue
			}

			oldKey, newKey, err := resolveChangeKeyImages(&item, s.chunk.primaryKey, s.chunk.itemConverter, s.chunk.keyImages, s.tableIterator.IsPartScan)
			if err != nil {
				return xerrors.Errorf("resolve WAL key images: %w", err)
			}
			// Both original keys supersede snapshot rows, even when WAL routing drops an effect.
			delete(s.chunk.rows, oldKey)
			delete(s.chunk.rows, newKey)
		}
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

func (s *IncrementalAsyncSink) pushChunk() error {
	if err := s.hooks.outputPusher(xmaps.Values(s.chunk.rows)); err != nil {
		return xerrors.Errorf("failed to push chunk: %w", err)
	}

	if _, err := s.signalTable.CreateWatermark(s.ctx, s.tableID, SuccessWatermarkType, s.tableIterator.lowBound); err != nil {
		return xerrors.Errorf("failed to create success watermark: %w", err)
	}

	if s.hooks.chunkCompletionCallback != nil {
		s.hooks.chunkCompletionCallback(s.chunk.rowCount)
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
