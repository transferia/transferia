package kinesis

import (
	"context"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	aws_credentials "github.com/aws/aws-sdk-go/aws/credentials"
	aws_session "github.com/aws/aws-sdk-go/aws/session"
	aws_kinesis "github.com/aws/aws-sdk-go/service/kinesis"
	"github.com/cenkalti/backoff/v4"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/library/go/core/xerrors/multierr"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/format"
	"github.com/transferia/transferia/pkg/parsequeue"
	"github.com/transferia/transferia/pkg/parsers"
	"github.com/transferia/transferia/pkg/providers/kinesis/consumer"
	"github.com/transferia/transferia/pkg/stats"
	"github.com/transferia/transferia/pkg/util/throttler"
	"go.ytsaurus.tech/library/go/core/log"
)

var (
	_ abstract.Source    = (*Source)(nil)
	_ abstract.Fetchable = (*Source)(nil)
)

type Source struct {
	cp      coordinator.Coordinator
	logger  log.Logger
	config  *KinesisSource
	metrics stats.RegisteredSourceStats
	parser  parsers.Parser

	inflightThrottler throttler.Throttler

	ctx      context.Context
	cancel   func()
	consumer *consumer.Consumer
}

func (s *Source) Fetch() ([]abstract.ChangeItem, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	stapErr := xerrors.New("stap")
	var res []abstract.ChangeItem
	err := s.consumer.Scan(ctx, func(data []*consumer.Record) error {
		parsed, err := s.parse(data)
		if err != nil {
			return xerrors.Errorf("Failed to parse data: %w", err)
		}

		if len(parsed) == 0 {
			return nil
		}
		res = append(res, parsed...)
		if len(res) >= 3 {
			return stapErr
		}
		return nil
	})
	if xerrors.Is(err, stapErr) {
		err = nil
	}
	return res, err
}

func (s *Source) Run(sink abstract.AsyncSink) error {
	parseQ := parsequeue.NewWaitable(s.logger, s.config.ParseQueueParallelism, sink, s.parse, s.ack)
	// Stop is idempotent. Both Run and the replication strategy may call it.
	defer s.Stop()

	runErr := s.run(parseQ)

	parseQ.Close()
	return multierr.Combine(runErr, parseQ.Error())
}

func (s *Source) run(parseQ *parsequeue.WaitableParseQueue[[]*consumer.Record]) error {
	for {
		s.metrics.Master.Set(1)
		s.waitLimits(parseQ.Done())

		err := s.consumer.Scan(s.ctx, func(data []*consumer.Record) error {
			if len(data) == 0 {
				return nil
			}

			last := data[len(data)-1]
			s.metrics.StartWaitingForPositionConfirmation(stats.OrderedPosition(last.ShardID, *last.SequenceNumber))
			if err := parseQ.Add(data); err != nil {
				return err
			}

			dataSize := 0
			for _, row := range data {
				dataSize += len(row.Data)
			}
			s.inflightThrottler.AddInflight(uint64(dataSize))

			return nil
		})
		if err != nil {
			return xerrors.Errorf("unable to scan: %w", err)
		}
	}
}

func (s *Source) Stop() {
	s.cancel()
	s.metrics.Close()
}

func (s *Source) ack(data []*consumer.Record, pushSt time.Time) error {
	offsets := map[string]string{}
	for _, r := range data {
		offsets[r.ShardID] = *r.SequenceNumber
	}
	for shardID, seqNo := range offsets {
		if err := s.consumer.SetCheckpoint(shardID, seqNo); err == nil {
			s.metrics.ConfirmPosition(stats.OrderedPosition(shardID, seqNo))
		}
	}

	dataSize := 0
	for _, row := range data {
		dataSize += len(row.Data)
	}
	s.inflightThrottler.ReduceInflight(uint64(dataSize))

	s.metrics.PushTime.RecordDuration(time.Since(pushSt))

	return nil
}

func (s *Source) parse(record []*consumer.Record) ([]abstract.ChangeItem, error) {
	var data []abstract.ChangeItem
	totalSize := 0
	for _, msg := range record {
		totalSize += len(msg.Data)
		s.metrics.Size.Add(int64(len(msg.Data)))
		s.metrics.Count.Inc()
		data = append(data, s.makeRawChangeItem(msg))
		msg.Data = nil
	}
	s.logger.Infof("begin transform for batches %v, total size: %v", len(data), format.SizeInt(totalSize))
	if s.parser != nil {
		// DO CONVERT
		st := time.Now()
		var converted []abstract.ChangeItem
		for _, row := range data {
			ci, part := s.changeItemAsMessage(row)
			converted = append(converted, s.parser.Do(ci, part)...)
		}
		s.logger.Infof("convert done in %v, %v rows -> %v rows", time.Since(st), len(data), len(converted))
		data = converted
		s.metrics.DecodeTime.RecordDuration(time.Since(st))
	}
	s.metrics.ChangeItems.Add(int64(len(data)))
	for _, ci := range data {
		if ci.IsRowEvent() {
			s.metrics.Parsed.Inc()
		}
	}
	return data, nil
}

func (s *Source) changeItemAsMessage(ci abstract.ChangeItem) (parsers.Message, abstract.Partition) {
	partition := uint32(ci.ColumnValues[1].(int))
	seqNo := ci.ColumnValues[2].(uint64)
	wTime := ci.ColumnValues[3].(time.Time)
	var data []byte
	switch v := ci.ColumnValues[4].(type) {
	case []byte:
		data = v
	case string:
		data = []byte(v)
	default:
		panic(fmt.Sprintf("should never happen, expect string or bytes, recieve: %T", ci.ColumnValues[4]))
	}
	return parsers.Message{
		Offset:     ci.LSN,
		SeqNo:      seqNo,
		Key:        nil,
		CreateTime: time.Unix(0, int64(ci.CommitTime)),
		WriteTime:  wTime,
		Value:      data,
		Headers:    nil,
	}, abstract.NewPartition(ci.Table, partition)
}

func (s *Source) makeRawChangeItem(msg *consumer.Record) abstract.ChangeItem {
	return abstract.MakeRawMessage(
		[]byte("stub"),
		s.config.Stream,
		*msg.ApproximateArrivalTimestamp,
		s.config.Stream,
		splitShard(msg.ShardID),
		hash(*msg.SequenceNumber),
		msg.Record.Data,
	)
}

func splitShard(shardID string) int {
	parts := strings.Split(shardID, "-")
	res, _ := strconv.Atoi(parts[1])
	return res
}

func hash(id string) int64 {
	algorithm := fnv.New64a()
	_, _ = algorithm.Write([]byte(id))
	return int64(algorithm.Sum64())
}

func (s *Source) waitLimits(parseQDone <-chan struct{}) {
	backoffTimer := backoff.NewExponentialBackOff()
	backoffTimer.Reset()
	backoffTimer.MaxElapsedTime = 0
	nextLogDuration := backoffTimer.NextBackOff()
	logTime := time.Now()

	for s.inflightThrottler.ExceededLimits() {
		select {
		case <-s.ctx.Done():
			s.logger.Warn("source stopped, stop wait for limits")
			return
		case <-parseQDone:
			s.logger.Warn("parse queue stopped, stop wait for limits")
			return
		default:
		}

		if time.Since(logTime) > nextLogDuration {
			logTime = time.Now()
			nextLogDuration = backoffTimer.NextBackOff()
			s.logger.Infof(
				"reader throttled for %v, limits: %v / %v",
				backoffTimer.GetElapsedTime(),
				format.SizeUInt64(s.inflightThrottler.InflightBytes()),
				format.SizeInt(s.config.BufferSize),
			)
		}
		time.Sleep(time.Millisecond * 20)
	}
}

func NewSource(
	transferID string,
	cp coordinator.Coordinator,
	cfg *KinesisSource,
	logger log.Logger,
	sourceStats *stats.SourceStats,
) (*Source, error) {
	cred := aws_credentials.AnonymousCredentials
	if cfg.AccessKey != "" {
		cred = aws_credentials.NewStaticCredentials(cfg.AccessKey, string(cfg.SecretKey), "")
	}
	awsCfg := aws.NewConfig().
		WithRegion(cfg.Region).
		WithLogLevel(3).
		WithCredentials(cred)
	if cfg.Endpoint != "" {
		awsCfg.WithEndpoint(cfg.Endpoint)
	}
	ksis := aws_kinesis.New(aws_session.Must(aws_session.NewSession(awsCfg)))

	store := consumer.NewCoordinatorStore(cp, transferID)
	c, err := consumer.New(
		cfg.Stream,
		consumer.WithStore(store),
		consumer.WithSourceChecks(sourceStats.SourceChecks()),
		consumer.WithClient(ksis),
		consumer.WithShardIteratorType(aws_kinesis.ShardIteratorTypeTrimHorizon),
	)
	if err != nil {
		return nil, xerrors.Errorf("unable to start consumer: %w", err)
	}

	var parser parsers.Parser
	if cfg.ParserConfig != nil {
		parser, err = parsers.NewParserFromMap(cfg.ParserConfig, false, logger, sourceStats)
		if err != nil {
			return nil, xerrors.Errorf("unable to make parser, err: %w", err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	return &Source{
		cp:                cp,
		logger:            logger,
		config:            cfg,
		metrics:           sourceStats.BuildRegisteredSourceStats(),
		parser:            parser,
		inflightThrottler: throttler.NewMemoryThrottler(uint64(cfg.BufferSize)),
		ctx:               ctx,
		cancel:            cancel,
		consumer:          c,
	}, nil
}
