package postgres

import (
	"io"
	"net"
	"os"
	"testing"

	"github.com/jackc/pgconn"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/errors"
	"github.com/transferia/transferia/pkg/errors/coded"
	"github.com/transferia/transferia/pkg/errors/codes"
	"github.com/transferia/transferia/pkg/providers/postgres/sequencer"
	blockagemetrics "github.com/transferia/transferia/pkg/stats/replication_blocked_since"
	mocksink "github.com/transferia/transferia/tests/helpers/mock_sink"
)

func TestRunPublisherStopsBeforeKeeperLock(t *testing.T) {
	worker := &Worker{src: &PgSource{}, keeper: &Keeper{CloseSign: make(chan bool)}}
	worker.keeper.Stop()
	require.NoError(t, worker.runPublisher(mocksink.NewMockAsyncSink(nil), false, nil))
}

func TestKeeperPermissionDenied(t *testing.T) {
	worker := &Worker{}
	for _, tc := range []struct {
		severity     string
		message      string
		expectedCode coded.Code
	}{
		{severity: "ERROR", message: "permission denied for table __consumer_keeper", expectedCode: codes.PostgresKeeperPermissionDenied},
		{severity: "FATAL", message: "permission denied for database test", expectedCode: codes.DatabaseAccessDenied},
	} {
		t.Run(tc.severity, func(t *testing.T) {
			cause := &pgconn.PgError{Code: "42501", Severity: tc.severity, Message: tc.message}
			err := worker.keeperFailure(xerrors.Errorf("unable to acquire consumer keeper lock: %w", cause))
			require.ErrorIs(t, err, cause)
			code := errors.ToTransferStatusMessage(err).Code
			require.Equal(t, tc.expectedCode, code)
			require.Equal(t, coded.User, coded.GetResponsibility(code))
			require.Equal(t, "read", blockagemetrics.FailureStage(err))
			require.False(t, abstract.IsFatal(err))
		})
	}
}

func TestPostgresReadConnectionLoss(t *testing.T) {
	pub := &replication{sequencer: sequencer.NewSequencer()}
	for _, cause := range []error{
		io.EOF,
		io.ErrUnexpectedEOF,
		&net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded},
		&net.OpError{Op: "write", Net: "tcp", Err: io.ErrUnexpectedEOF},
		&pgconn.PgError{Code: "08006", Message: "connection failure"},
	} {
		for _, snapshot := range []bool{false, true} {
			worker := &Worker{dbLogSnapshot: snapshot}
			err := worker.keeperFailure(xerrors.Errorf("keeper: %w", cause))
			require.ErrorIs(t, err, cause)
			require.Equal(t, codes.NetworkUnreachable, errors.ToTransferStatusMessage(err).Code)
			require.Equal(t, "read", blockagemetrics.FailureStage(err))
			require.False(t, abstract.IsFatal(err))
		}
		err := pub.walResult(cause, nil)
		require.ErrorIs(t, err, cause)
		require.Equal(t, codes.NetworkUnreachable, errors.ToTransferStatusMessage(err).Code)
		require.Equal(t, "read", blockagemetrics.FailureStage(err))
		pushErr := xerrors.New("push failed")
		combined := pub.walResult(cause, pushErr)
		require.ErrorIs(t, combined, cause)
		require.ErrorIs(t, combined, pushErr)
		require.False(t, codes.NetworkUnreachable.Contains(combined))
	}
	fatal := abstract.NewFatalError(&net.OpError{Op: "read", Net: "tcp", Err: io.EOF})
	err := pub.walResult(fatal, nil)
	require.ErrorIs(t, err, fatal)
	require.False(t, codes.NetworkUnreachable.Contains(err))

	codedErr := coded.New(codes.PostgresMasterUnavailable, io.EOF)
	err = pub.walResult(codedErr, nil)
	require.ErrorIs(t, err, codedErr)
	require.Equal(t, codes.PostgresMasterUnavailable, errors.ToTransferStatusMessage(err).Code)
}

func TestWALResultWithUnconfirmedOffsets(t *testing.T) {
	pub := &replication{sequencer: sequencer.NewSequencer()}
	items := []abstract.ChangeItem{{ID: 1, LSN: 42}}
	require.NoError(t, pub.sequencer.StartProcessing(items))

	err := pub.walResult(io.ErrUnexpectedEOF, nil)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Equal(t, codes.Unspecified, errors.ToTransferStatusMessage(err).Code)

	_, err = pub.sequencer.PushedOffsets([]uint64{42})
	require.NoError(t, err)
	err = pub.walResult(io.ErrUnexpectedEOF, nil)
	require.Equal(t, codes.NetworkUnreachable, errors.ToTransferStatusMessage(err).Code)
	require.Equal(t, "read", blockagemetrics.FailureStage(err))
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
