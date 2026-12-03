package source

import (
	"context"
	"fmt"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/library/go/core/xerrors/multierr"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/parsequeue"
	s3_model "github.com/transferia/transferia/pkg/providers/s3/model"
	s3_pusher "github.com/transferia/transferia/pkg/providers/s3/pusher"
	s3_reader "github.com/transferia/transferia/pkg/providers/s3/reader"
	"github.com/transferia/transferia/pkg/providers/s3/reader/reader_error"
	"github.com/transferia/transferia/pkg/providers/s3/s3util/object_fetcher"
	"github.com/transferia/transferia/pkg/stats"
	"github.com/transferia/transferia/pkg/util"
	backoffutil "github.com/transferia/transferia/pkg/util/backoff"
	"go.ytsaurus.tech/library/go/core/log"
)

var _ abstract.Source = (*S3Source)(nil)

type S3Source struct {
	ctx           context.Context
	cancel        func()
	logger        log.Logger
	srcModel      *s3_model.S3Source
	transferID    string
	metrics       stats.RegisteredSourceStats
	reader        s3_reader.Reader
	objectFetcher object_fetcher.ObjectFetcher
	errCh         chan error
	pusher        s3_pusher.Pusher
	inflightLimit int64
	fetchInterval time.Duration
}

func (s *S3Source) Run(sink abstract.AsyncSink) error {
	parseQ := parsequeue.New(s.logger, 10, sink, s3_reader.ParsePassthroughChunk, s.ack)
	// Stop is idempotent. Both Run and the replication strategy may call it.
	defer s.Stop()
	monitorDone := make(chan struct{})
	go func() {
		select {
		case <-parseQ.Done():
			// Failed parseQ cannot ack already pushed chunks, it leads to blocking by s3 limits (inflight not being reduced).
			// Cancel the source so readers waiting for the inflight limit will not block and will fail (leading to replication retry).
			s.cancel()
		case <-monitorDone:
		}
	}()

	runErr := s.run(parseQ)
	close(monitorDone)

	parseQ.Close()
	return multierr.Combine(runErr, parseQ.Error())
}

func (s *S3Source) waitPusherEmpty() {
	for {
		if s.pusher.IsEmpty() || s.ctx.Err() != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (s *S3Source) sendSynchronizeEvent() error {
	err := s.pusher.Push(
		s.ctx,
		s3_pusher.Chunk{
			FilePath:  "",
			Completed: true,
			Offset:    0,
			Size:      0,
			Items:     []abstract.ChangeItem{abstract.MakeSynchronizeEvent()},
		},
	)
	if err != nil {
		return xerrors.Errorf("failed to push synchronize event: %w", err)
	}
	s.waitPusherEmpty()
	return nil
}

func (s *S3Source) newBackoffForFetchInterval() backoff.BackOff {
	if s.fetchInterval > 0 {
		s.logger.Infof("Using fixed fetch interval: %v", s.fetchInterval)
		return backoff.NewConstantBackOff(s.fetchInterval)
	}

	s.logger.Infof("Using exponential backoff timer")
	exponentialBackoff := backoffutil.NewExponentialBackOff()
	exponentialBackoff.InitialInterval = time.Second
	exponentialBackoff.MaxInterval = time.Minute * 10 // max delay between fetch objects
	exponentialBackoff.Multiplier = 1.5               // increase delay in 1.5 times when no files found
	exponentialBackoff.Reset()
	return exponentialBackoff
}

func (s *S3Source) run(parseQ *parsequeue.ParseQueue[s3_pusher.Chunk]) error {
	sourceCheckMetrics := s.metrics.SourceChecks().RegisterSource()
	defer s.metrics.Master.Set(0)

	fetchDelayTimer := s.newBackoffForFetchInterval()
	nextFetchDelay := fetchDelayTimer.NextBackOff()

	currPusher := s3_pusher.New(nil, parseQ, s.logger, s.inflightLimit)
	s.pusher = currPusher

	s.objectFetcher.RunBackgroundThreads(s.errCh)

	for {
		select {
		case <-s.ctx.Done():
			s.logger.Info("Stopping run")
			return nil
		case err := <-s.errCh:
			s.cancel() // after first error cancel ctx, so any other errors would be dropped, but not deadlocked
			return xerrors.Errorf("failed during run: %w", err)
		default:
		}
		s.metrics.Master.Set(1)

		if nextFetchDelay > 0 {
			s.logger.Infof("Waiting %v before fetching objects to reduce source load", nextFetchDelay)
			if !sourceCheckMetrics.WaitWithIdleProbe(s.ctx, nextFetchDelay, s.objectFetcher.CheckSource) {
				return nil
			}
		}

		objectList, err := s.objectFetcher.FetchObjects(s.reader, sourceCheckMetrics.RecordResponse)
		if err != nil {
			return xerrors.Errorf("failed to get list of new objects: %w", err)
		}

		if len(objectList) == 0 {
			if err := s.sendSynchronizeEvent(); err != nil {
				return xerrors.Errorf("failed to send synchronize event: %w", err)
			}
			nextFetchDelay = fetchDelayTimer.NextBackOff()
			s.logger.Infof("No new s3 files found, increasing fetch delay to %v", nextFetchDelay)

			continue
		}

		for _, object := range objectList {
			s.metrics.StartWaitingForPositionConfirmation(stats.ExactKey(object.FileName))
		}
		fetchDelayTimer.Reset()
		nextFetchDelay = fetchDelayTimer.NextBackOff()
		s.logger.Infof("New files found (%d), next fetch delay: %v", len(objectList), nextFetchDelay)

		err = util.ParallelDoWithContextAbort(s.ctx, len(objectList), int(s.srcModel.Concurrency), func(i int, ctx context.Context) error {
			singleObject := objectList[i].FileName
			readErr := s.reader.Read(ctx, singleObject, currPusher)
			err := reader_error.ApplyNoSuchFileHandleMode(s.logger, s.srcModel.NoSuchFileHandleMode, readErr)
			if readErr != nil && err == nil {
				// The missing-file policy discarded this object.
				s.metrics.ConfirmPosition(stats.ExactKey(singleObject))
			}
			return err
		})
		if err != nil {
			if _, ok := reader_error.AsReaderErrorNoFiles(err); ok {
				s.logger.Infof("S3 reader: no files for schema inference under prefix (idle backoff): %v", err)
				if err := s.sendSynchronizeEvent(); err != nil {
					return xerrors.Errorf("failed to send synchronize event: %w", err)
				}
				nextFetchDelay = fetchDelayTimer.NextBackOff()
				continue
			}
			return xerrors.Errorf("failed to read and push object: %w", err)
		}

		// reading did not result in issues but pushing might still fail

		s.waitPusherEmpty()
	}
}

func (s *S3Source) ack(chunk s3_pusher.Chunk, pushSt time.Time) error {
	// ack chunk and check if reading of file is done
	done, err := s.pusher.Ack(chunk)
	if err != nil {
		return xerrors.Errorf("chunk ack error: %w", err)
	}

	if done && chunk.FilePath != "" {
		// commit this file
		err = s.objectFetcher.Commit(chunk.FilePath)
		if err != nil {
			return xerrors.Errorf("file path commit error: %w", err)
		}
		s.metrics.ConfirmPosition(stats.ExactKey(chunk.FilePath))
	}

	s.logger.Debug(
		fmt.Sprintf("Commit read changes done in %v", time.Since(pushSt)),
		log.Int("committed", len(chunk.Items)),
	)
	s.metrics.PushTime.RecordDuration(time.Since(pushSt))

	return nil
}

func (s *S3Source) Stop() {
	s.cancel()
	s.metrics.Close()
}

func NewSource(
	srcModel *s3_model.S3Source,
	transferID string,
	logger log.Logger,
	sourceStats *stats.SourceStats,
	cp coordinator.Coordinator,
	runtimeParallelism abstract.ShardingTaskRuntime,
) (abstract.Source, error) {
	fetcher, ctx, cancel, currReader, currMetrics, err := object_fetcher.NewWrapped(
		context.Background(),
		logger,
		sourceStats,
		srcModel,
		transferID,
		cp,
		runtimeParallelism,
	)
	if err != nil {
		return nil, xerrors.Errorf("failed to create object fetcher, err: %w", err)
	}
	return &S3Source{

		ctx:           ctx,
		cancel:        cancel,
		logger:        logger,
		srcModel:      srcModel,
		transferID:    transferID,
		metrics:       currMetrics.BuildRegisteredSourceStats(),
		reader:        currReader,
		objectFetcher: fetcher,
		errCh:         make(chan error, 1),
		pusher:        nil,
		inflightLimit: srcModel.InflightLimit,
		fetchInterval: srcModel.FetchInterval,
	}, nil
}
