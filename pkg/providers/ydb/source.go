package ydb

import (
	"context"
	"fmt"
	"path"
	"sync"
	"time"

	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/library/go/core/xerrors/multierr"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/format"
	"github.com/transferia/transferia/pkg/parsequeue"
	"github.com/transferia/transferia/pkg/parsers"
	"github.com/transferia/transferia/pkg/providers/ydb/cdc"
	ydbmetrics "github.com/transferia/transferia/pkg/providers/ydb/metrics"
	"github.com/transferia/transferia/pkg/stats"
	"github.com/transferia/transferia/pkg/util"
	"github.com/transferia/transferia/pkg/util/queues/sequencer"
	"github.com/transferia/transferia/pkg/util/throttler"
	ydb_go_sdk "github.com/ydb-platform/ydb-go-sdk/v3"
	ydb_table "github.com/ydb-platform/ydb-go-sdk/v3/table"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicreader"
	"go.ytsaurus.tech/library/go/core/log"
)

const (
	bufferFlushingInterval = time.Millisecond * 500
)

type Source struct {
	cfg *YdbSource

	logger  log.Logger
	metrics stats.RegisteredSourceStats

	once       sync.Once
	ctx        context.Context
	cancelFunc context.CancelFunc

	reader       *readerThreadSafe
	cdcParser    *cdc.Parser
	memThrottler throttler.Throttler
	ydbClient    *ydb_go_sdk.Driver

	sourceChecksMetrics *ydbmetrics.TopicChecks
}

func (s *Source) Run(sink abstract.AsyncSink) error {
	parseQ := parsequeue.NewWaitable(s.logger, s.cfg.ParseQueueParallelism, sink, s.parse, s.ack)

	runErr := s.run(parseQ)

	parseQ.Close()
	return multierr.Combine(runErr, parseQ.Error())
}

func (s *Source) Stop() {
	s.once.Do(func() {
		s.cancelFunc()
		s.metrics.Close()
		if err := s.reader.Close(context.Background()); err != nil {
			s.logger.Warn("unable to close reader", log.Error(err))
		}
		if err := s.ydbClient.Close(context.Background()); err != nil {
			s.logger.Warn("unable to close ydb client", log.Error(err))
		}
	})
}

func (s *Source) run(parseQ *parsequeue.WaitableParseQueue[[]batchWithSize]) error {
	defer func() {
		s.Stop()
	}()

	var bufSize uint64
	messagesCount := 0
	var buffer []batchWithSize
	var pendingID uint64

	lastPushTime := time.Now()
	for {
		select {
		case <-s.ctx.Done():
			return nil
		case <-parseQ.Done():
			return nil
		default:
		}

		if s.memThrottler.ExceededLimits() {
			time.Sleep(10 * time.Millisecond)
			continue
		}

		ydbBatch, err := func() (*topicreader.Batch, error) {
			currCtx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
			defer cancel()
			return s.reader.ReadMessageBatch(currCtx)
		}()
		if err != nil && !xerrors.Is(err, context.DeadlineExceeded) {
			return xerrors.Errorf("read returned error, err: %w", err)
		}
		s.sourceChecksMetrics.Probe()
		if ydbBatch != nil {
			pendingID++
			if len(ydbBatch.Messages) > 0 {
				s.metrics.StartWaitingForPositionConfirmation(stats.ExactKey(pendingID))
			}
			batch, err := newBatchWithSize(ydbBatch, pendingID)
			if err != nil {
				return xerrors.Errorf("unable to read message values: %w", err)
			}
			buffer = append(buffer, batch)

			bufSize += batch.totalSize
			s.memThrottler.AddInflight(batch.totalSize)
			messagesCount += len(ydbBatch.Messages)
		}

		if !s.memThrottler.ExceededLimits() && !(time.Since(lastPushTime) >= bufferFlushingInterval && bufSize > 0) {
			continue
		}

		// send into sink
		s.metrics.Size.Add(int64(bufSize))
		s.metrics.Count.Add(int64(messagesCount))
		s.logger.Info(fmt.Sprintf("begin to process batch: %v items with %v",
			messagesCount,
			format.SizeInt(int(bufSize))),
			log.String("offsets", sequencer.BuildMapTopicPartitionToOffsetsRange(batchesToQueueMessages(buffer))),
		)

		if err := parseQ.Add(buffer); err != nil {
			return xerrors.Errorf("unable to add buffer to parse queue: %w", err)
		}

		bufSize = 0
		messagesCount = 0
		buffer = nil
		lastPushTime = time.Now()
	}
}

func (s *Source) parse(buffer []batchWithSize) ([]abstract.ChangeItem, error) {
	rollbackOnError := util.Rollbacks{}
	defer rollbackOnError.Do()

	rollbackOnError.Add(func() {
		s.memThrottler.ReduceInflight(batchesSize(buffer))
	})

	st := time.Now()
	batches := make([]parsers.MessageBatch, len(buffer))
	for i := range buffer {
		batches[i] = buffer[i].messageBatch
	}
	items, err := s.cdcParser.Parse(s.ctx, batches, s.cfg.shouldFillMissingColumns())
	if err != nil {
		return nil, xerrors.Errorf("unable to parse CDC batches: %w", err)
	}
	rollbackOnError.Cancel()

	s.metrics.DecodeTime.RecordDuration(time.Since(st))
	s.metrics.ChangeItems.Add(int64(len(items)))

	return items, nil
}

func (s *Source) ack(buffer []batchWithSize, pushSt time.Time) error {
	defer s.memThrottler.ReduceInflight(batchesSize(buffer))

	pushed := sequencer.BuildMapTopicPartitionToOffsetsRange(batchesToQueueMessages(buffer))
	s.logger.Info("Got ACK from sink; commiting read messages to the source", log.Duration("delay", time.Since(pushSt)), log.String("pushed", pushed))

	// All these batches were delivered, even if committing the first one blocks.
	for _, batch := range buffer {
		s.metrics.RecordDelivery(stats.ExactKey(batch.pendingID))
	}
	for _, batch := range buffer {
		err := func() error {
			commitCtx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
			defer cancel()
			if err := s.reader.Commit(commitCtx, batch.ydbBatch); err != nil {
				if xerrors.Is(err, topicreader.ErrCommitToExpiredSession) {
					s.logger.Warn("failed to commit change items", log.Error(err))
					return nil
				}
				return err
			}
			return nil
		}()
		if err != nil {
			return xerrors.Errorf("failed to commit change items: %w", err)
		}
		// Async Commit only queues the offset. We stop tracking the delivered batch here even if
		// the session expired or the server ACK is still pending. The batch may be replayed.
		s.metrics.ConfirmPosition(stats.ExactKey(batch.pendingID))
	}

	s.metrics.PushTime.RecordDuration(time.Since(pushSt))
	s.logger.Info(
		fmt.Sprintf("Commit messages done in %v", time.Since(pushSt)),
		log.String("pushed", pushed),
	)

	return nil
}

func batchesToQueueMessages(batches []batchWithSize) []sequencer.QueueMessage {
	messages := make([]sequencer.QueueMessage, 0)
	for _, batch := range batches {
		for _, msg := range batch.ydbBatch.Messages {
			messages = append(messages, sequencer.QueueMessage{
				Topic:     msg.Topic(),
				Partition: int(msg.PartitionID()),
				Offset:    msg.Offset,
			})
		}
	}
	return messages
}

func batchesSize(buffer []batchWithSize) uint64 {
	var size uint64
	for _, batch := range buffer {
		size += batch.totalSize
	}

	return size
}

func discoverChangeFeedMode(ydbClient *ydb_go_sdk.Driver, tablePath, changeFeedName string) (ChangeFeedModeType, error) {
	var result ChangeFeedModeType
	err := ydbClient.Table().Do(context.Background(), func(ctx context.Context, s ydb_table.Session) error {
		desc, err := s.DescribeTable(ctx, tablePath)
		if err != nil {
			return xerrors.Errorf("failed to describe table '%s': %w", tablePath, err)
		}
		for _, feed := range desc.Changefeeds {
			if feed.Name == changeFeedName {
				result = MatchchangeFeedMode(feed.Mode)
				break
			}
		}
		if result == "" {
			return xerrors.Errorf("failed to find customFeed '%s' for table '%s'", changeFeedName, tablePath)
		}
		return nil
	}, ydb_table.WithIdempotent()) // User already created changefeed and specified its name, so we only try to get it's mode.
	if err != nil {
		return "", xerrors.Errorf("failed to define ChangeFeed Mode: %w", err)
	}
	return result, nil
}

func NewSource(transferID string, cfg *YdbSource, logger log.Logger, sourceStats *stats.SourceStats) (*Source, error) {
	clientCtx, cancelFunc := context.WithCancel(context.Background())
	var rb util.Rollbacks
	defer rb.Do()
	rb.Add(cancelFunc)

	sourceChecksMetrics := ydbmetrics.NewTopicChecks(sourceStats.SourceChecks())
	rb.Add(sourceStats.SourceChecks().Close)
	ydbClient, err := newYDBSourceDriver(clientCtx, cfg, sourceChecksMetrics.DriverOptions("")...)
	if err != nil {
		return nil, xerrors.Errorf("unable to create ydb, err: %w", err)
	}
	rb.Add(func() { _ = ydbClient.Close(context.Background()) })

	feedName := transferID
	if cfg.ChangeFeedCustomName != "" {
		feedName = cfg.ChangeFeedCustomName
	}

	commitMode := topicoptions.CommitModeSync
	switch cfg.CommitMode {
	case CommitModeAsync:
		commitMode = topicoptions.CommitModeAsync
	case CommitModeNone:
		commitMode = topicoptions.CommitModeNone
	case CommitModeSync:
		commitMode = topicoptions.CommitModeSync
	}

	reader, err := newReader(feedName, cfg.customConsumerOrDefault(), cfg.Database, cfg.Tables, ydbClient, commitMode, logger)
	if err != nil {
		return nil, xerrors.Errorf("failed to create stream reader: %w", err)
	}
	rb.Add(func() { _ = reader.Close(context.Background()) })

	cdcParser, err := cdc.NewParser(clientCtx, ydbClient.Table(), cfg.Database, feedName, cfg.Tables)
	if err != nil {
		return nil, xerrors.Errorf("unable to create CDC parser: %w", err)
	}

	src := &Source{
		cfg:          cfg,
		logger:       logger,
		metrics:      sourceStats.BuildRegisteredSourceStatsWithDeliveryTracking(),
		once:         sync.Once{},
		ctx:          clientCtx,
		cancelFunc:   cancelFunc,
		reader:       reader,
		cdcParser:    cdcParser,
		memThrottler: throttler.NewMemoryThrottler(uint64(cfg.BufferSize)),
		ydbClient:    ydbClient,

		sourceChecksMetrics: sourceChecksMetrics,
	}

	rb.Add(src.metrics.Close)

	if cfg.ChangeFeedCustomName != "" {
		src.cfg.ChangeFeedMode, err = discoverChangeFeedMode(ydbClient, path.Join(cfg.Database, cfg.Tables[0]), cfg.ChangeFeedCustomName)
		if err != nil {
			return nil, xerrors.Errorf("unable to define ChangeFeed Mode: %w", err)
		}
	}

	rb.Cancel()
	return src, nil
}
