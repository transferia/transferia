package postgres

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/errors/codes"
	blockagemetrics "github.com/transferia/transferia/pkg/stats/replication_blocked_since"
	mocksink "github.com/transferia/transferia/tests/helpers/mock_sink"
)

func TestRunPublisherStopsBeforeKeeperLock(t *testing.T) {
	worker := &Worker{src: &PgSource{}, keeper: &Keeper{CloseSign: make(chan bool)}}
	worker.keeper.Stop()
	require.NoError(t, worker.runPublisher(mocksink.NewMockAsyncSink(nil), false, nil))
}

func TestWaitForPublisherPreservesKeeperAndPublisherErrors(t *testing.T) {
	publisherFailure := xerrors.New("push failed")
	renewalFailure := xerrors.Errorf("renewal failed: %w", ErrConsumerLocked)
	for _, tc := range []struct {
		name               string
		dbLogSnapshot      bool
		lockErr            error
		publisherErr       error
		expected           error
		expectedKeeperCode bool
	}{
		{name: "lost lock", lockErr: renewalFailure, expected: ErrConsumerLocked, expectedKeeperCode: true},
		{name: "push error takes precedence", lockErr: renewalFailure, publisherErr: publisherFailure, expected: publisherFailure},
		{name: "other renewal error retains the existing retry", lockErr: publisherFailure},
		{name: "snapshot renewal failure", dbLogSnapshot: true, lockErr: publisherFailure, expected: publisherFailure},
		{name: "intentional stop"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			worker := &Worker{keeper: &Keeper{CloseSign: make(chan bool)}, logger: logger.Log, dbLogSnapshot: tc.dbLogSnapshot}
			lockResult := make(chan error, 1)
			if tc.lockErr != nil {
				lockResult <- tc.lockErr
			}
			close(worker.keeper.CloseSign)
			close(lockResult)
			publisher := make(chan error, 1)
			publisher <- tc.publisherErr
			close(publisher)

			err := worker.waitForPublisher(publisher, lockResult)
			if tc.expected == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.expected)
				require.Equal(t, tc.expectedKeeperCode, codes.PostgresKeeperLockLost.Contains(err))
				if tc.expectedKeeperCode {
					require.Equal(t, "read", blockagemetrics.FailureStage(err))
				}
				require.False(t, abstract.IsFatal(err))
			}
		})
	}
}
