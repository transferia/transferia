package mongo

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/providers/mongo/mongoerrors"
	"github.com/transferia/transferia/pkg/stats"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/library/go/core/log/nop"
)

func TestMongoFatalErrors(t *testing.T) {
	mustFatal := func(code int32) func(t *testing.T) {
		return func(t *testing.T) {
			{
				require.True(t, isFatalMongoCode(xerrors.Errorf("mongo err: %w", mongo.CommandError{Code: code})))
				require.True(t, isFatalMongoCode(mongo.CommandError{Code: code}))
				var commandErr error = &mongo.CommandError{Code: code}
				require.True(t, isFatalMongoCode(commandErr))
				require.True(t, isFatalMongoCode(xerrors.Errorf("mongo err: %w", commandErr)))
			}
		}
	}
	mustNotFatal := func(code int32) func(t *testing.T) {
		return func(t *testing.T) {
			{
				require.False(t, isFatalMongoCode(xerrors.Errorf("mongo err: %w", mongo.CommandError{Code: code})))
				require.False(t, isFatalMongoCode(mongo.CommandError{Code: code}))
				var commandErr error = &mongo.CommandError{Code: code}
				require.False(t, isFatalMongoCode(commandErr))
				require.False(t, isFatalMongoCode(xerrors.Errorf("mongo err: %w", commandErr)))
			}
		}
	}
	t.Run("ChangeStreamFatalErrorCode", mustFatal(mongoerrors.ChangeStreamFatalErrorCode))
	t.Run("ChangeStreamHistoryLostCode", mustFatal(mongoerrors.ChangeStreamHistoryLostCode))
	t.Run("any other code", mustNotFatal(123))
}

func TestSerialization(t *testing.T) {
	lastTS := map[ParallelizationUnit]primitive.Timestamp{}
	pu1 := MakeParallelizationUnitDatabase("techDB", "slot", "db")
	pu2 := MakeParallelizationUnitOplog("techDB", "slot")
	lastTS[pu1] = primitive.Timestamp{T: uint32(time.Now().Unix()), I: 0}
	lastTS[pu2] = primitive.Timestamp{T: uint32(time.Now().Unix()), I: 1}
	logger.Log.Info("timestamp", log.Any("lastTS", lastTSforJSON(lastTS)))
}

func TestUnparsedEventCheckpointsWhileWriterIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		registry := solomon.NewRegistry(nil)
		attemptMetrics := stats.NewReplicationAttemptMetrics(registry)
		stopMetrics := attemptMetrics.Start()
		defer stopMetrics()
		source := &mongoSource{
			logger:       &nop.Logger{},
			metrics:      attemptMetrics.BuildSourceStats(registry).BuildRegisteredSourceStats(),
			config:       &MongoSource{IsHomo: true},
			ctx:          t.Context(),
			changeEvents: make(chan *puChangeEvent),
			readTimer:    time.NewTimer(readTimeout),
		}
		defer source.metrics.Close()
		defer source.readTimer.Stop()
		source.writeWg.Add(1)
		go source.writeChanges()
		defer func() {
			close(source.changeEvents)
			source.writeWg.Wait()
		}()

		unit := &checkpointCapture{
			ParallelizationUnitOplog: MakeParallelizationUnitOplog("tech", "slot"),
			saved:                    make(chan primitive.Timestamp, 1),
		}
		pendingAge := registry.Gauge("replication.oldest_pending_age_sec").(*solomon.Gauge)

		// The second event arrives after the previous checkpoint and another idle period.
		for increment := uint32(1); increment <= 2; increment++ {
			position := primitive.Timestamp{T: 42, I: increment}
			event := &ChangeEvent{KeyChangeEvent: KeyChangeEvent{OperationType: "unsupported", ClusterTime: position}}
			event.pendingKeysForMetrics.Start(source.metrics)
			source.changeEvents <- &puChangeEvent{
				changeEvent:         changeEvent{event: event},
				parallelizationUnit: unit,
			}
			time.Sleep(2 * time.Second)
			require.Positive(t, pendingAge.Value().(float64))

			select {
			case saved := <-unit.saved:
				require.Equal(t, position, saved)
			case <-time.After(20 * time.Second):
				t.Fatalf("no checkpoint for discarded event at %v", position)
			}
			time.Sleep(2 * time.Second)
			require.Equal(t, float64(0), pendingAge.Value())
		}
	})
}

var _ ParallelizationUnit = (*checkpointCapture)(nil)

type checkpointCapture struct {
	ParallelizationUnitOplog
	saved chan primitive.Timestamp
}

func (u *checkpointCapture) SaveClusterTime(_ context.Context, _ *MongoClientWrapper, timestamp *primitive.Timestamp) error {
	u.saved <- *timestamp
	return nil
}
