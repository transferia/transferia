package replicationstrategy

import (
	"context"
	"errors"

	"github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/providers"
	"github.com/transferia/transferia/pkg/stats"
	"github.com/transferia/transferia/pkg/util"
	"go.ytsaurus.tech/library/go/core/log"
	"golang.org/x/sync/errgroup"
)

type coordinatedPartitionedStrategy struct {
	*PartitionedStrategy
	sinkCoordinator providers.AsyncSinkCoordinator
}

var _ Strategy = (*coordinatedPartitionedStrategy)(nil)

func (s *coordinatedPartitionedStrategy) Run() error {
	ctx, cancel := context.WithCancel(context.Background())
	var group errgroup.Group
	group.Go(func() error {
		err := s.sinkCoordinator.RunSinkCoordinator(ctx)
		if ctx.Err() != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
		if err == nil {
			err = xerrors.New("sink coordinator stopped unexpectedly")
		}
		// Wake the partition loop so it closes its runners and lister.
		util.TrySend(s.errCh, err)
		return xerrors.Errorf("sink coordinator stopped: %w", err)
	})

	err := s.PartitionedStrategy.Run()
	cancel()
	return errors.Join(err, group.Wait())
}

func NewCoordinatedPartitionedStrategy(
	transfer *model.Transfer,
	cp coordinator.Coordinator,
	registry metrics.Registry,
	logger log.Logger,
	attemptMetrics *stats.ReplicationAttemptMetrics,
) (Strategy, error) {
	strategy, err := NewPartitionedStrategy(transfer, cp, registry, logger, attemptMetrics)
	if err != nil {
		return nil, xerrors.Errorf("create partitioned strategy: %w", err)
	}
	if strategy.currWorkerIndex != 0 {
		return strategy, nil
	}
	sinkCoordinator, ok := providers.Destination[providers.AsyncSinkCoordinator](logger, registry, cp, transfer, nil)
	if !ok {
		return strategy, nil
	}
	return &coordinatedPartitionedStrategy{
		PartitionedStrategy: strategy,
		sinkCoordinator:     sinkCoordinator,
	}, nil
}
