package replicationstrategy

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/providers"
	"go.ytsaurus.tech/library/go/core/log"
)

type testSinkCoordinator struct {
	model.MockDestination
	run func(context.Context) error
}

func (c *testSinkCoordinator) GetProviderType() abstract.ProviderType { return "test-sink-coordinator" }
func (c *testSinkCoordinator) Type() abstract.ProviderType            { return c.GetProviderType() }
func (c *testSinkCoordinator) RunSinkCoordinator(ctx context.Context) error {
	return c.run(ctx)
}

func TestCoordinatedPartitionedStrategy(t *testing.T) {
	dst := &testSinkCoordinator{}
	providers.Register(dst.Type(), func(_ log.Logger, _ metrics.Registry, _ coordinator.Coordinator, transfer *model.Transfer, _ *model.TransferOperation) providers.Provider {
		return transfer.Dst.(*testSinkCoordinator)
	})
	cp := coordinator.NewStatefulFakeClient()
	registry := solomon.NewRegistry(solomon.NewRegistryOpts())
	newStrategy := func(t *testing.T, dst model.Destination, workerIndex int) Strategy {
		t.Helper()
		transfer := &model.Transfer{Dst: dst, ReplicationRuntime: fakeRuntime{workerIdx: workerIndex, workerNum: 2}}
		strategy, err := NewCoordinatedPartitionedStrategy(transfer, cp, registry, logger.Log, nil)
		require.NoError(t, err)
		return strategy
	}

	t.Run("ordinary destination", func(t *testing.T) {
		require.IsType(t, &PartitionedStrategy{}, newStrategy(t, &model.MockDestination{}, 0))
	})
	t.Run("secondary worker", func(t *testing.T) {
		require.IsType(t, &PartitionedStrategy{}, newStrategy(t, dst, 1))
	})

	commitErr := xerrors.New("commit failed")
	for _, tc := range []struct {
		name         string
		earlyExitErr error
	}{
		{"unexpected coordinator exit", nil},
		{"coordinator failure", commitErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srcCtx, stopSource := context.WithCancel(t.Context())
			defer stopSource()
			lister := &listerMock{listPartitionsF: func() ([]abstract.Partition, error) {
				return []abstract.Partition{{Topic: "test"}}, nil
			}}
			dst := &testSinkCoordinator{run: func(context.Context) error { return tc.earlyExitErr }}
			strategy := newStrategy(t, dst, 0).(*coordinatedPartitionedStrategy)
			strategy.newLister = func() (abstract.PartitionLister, error) { return lister, nil }
			strategy.newSource = func(abstract.Partition) (abstract.QueueToS3Source, error) {
				return &sourceMock{ctx: srcCtx, cancel: stopSource}, nil
			}
			strategy.newSink = newMockQueueToS3SinkFactory(nil)

			result := make(chan error, 1)
			go func() { result <- strategy.Run() }()
			select {
			case err := <-result:
				require.Error(t, err)
				if tc.earlyExitErr != nil {
					require.ErrorIs(t, err, tc.earlyExitErr)
				}
				require.True(t, lister.closed)
				require.ErrorIs(t, srcCtx.Err(), context.Canceled)
			case <-time.After(5 * time.Second):
				t.Fatal("coordinator exit did not stop the strategy")
			}
		})
	}

	cleanupErr := xerrors.New("close catalog failed")
	for _, tc := range []struct {
		name       string
		cleanupErr error
	}{
		{"stop without assigned partitions", nil},
		{"report coordinator cleanup failure", cleanupErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listed := make(chan struct{})
			started := make(chan struct{})
			canceled := make(chan struct{})
			finishCleanup := make(chan struct{})
			dst := &testSinkCoordinator{run: func(ctx context.Context) error {
				close(started)
				<-ctx.Done()
				close(canceled)
				<-finishCleanup
				if tc.cleanupErr != nil {
					return tc.cleanupErr
				}
				return ctx.Err()
			}}
			strategy := newStrategy(t, dst, 0).(*coordinatedPartitionedStrategy)
			strategy.newLister = newMockListerFactory(func() ([]abstract.Partition, error) {
				close(listed)
				return nil, nil
			})
			result := make(chan error, 1)
			go func() { result <- strategy.Run() }()
			select {
			case <-listed:
			case <-time.After(5 * time.Second):
				t.Fatal("strategy did not list partitions")
			}
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("main worker did not run its coordinator without assigned partitions")
			}
			require.NoError(t, strategy.Stop())
			select {
			case <-canceled:
			case <-time.After(5 * time.Second):
				t.Fatal("strategy did not cancel its coordinator")
			}
			select {
			case err := <-result:
				t.Fatalf("Run returned before coordinator cleanup: %v", err)
			default:
			}
			close(finishCleanup)
			select {
			case err := <-result:
				require.ErrorIs(t, err, tc.cleanupErr)
			case <-time.After(5 * time.Second):
				t.Fatal("strategy did not finish after coordinator cleanup")
			}
		})
	}
}
