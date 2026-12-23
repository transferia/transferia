package ydb

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/errors/coded"
	error_codes "github.com/transferia/transferia/pkg/errors/codes"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"
)

func requireCode(t *testing.T, err error, expected coded.Code) {
	var ce coded.CodedError
	require.ErrorAs(t, err, &ce)
	require.Equal(t, expected, ce.Code())
}

func TestTopicDiscoveryAndMissingDatabase(t *testing.T) {
	missing := xerrors.New("Discovery for all topics failed. The last error was: no path")
	err := xerrors.Errorf("start reader: %w", missing)
	wrapped := WrapYDBError(err)
	requireCode(t, wrapped, error_codes.YDBNotFound)
	require.ErrorIs(t, wrapped, missing)
	unknown := xerrors.New("Discovery for all topics failed. The last error was: no path to host")
	require.Same(t, unknown, WrapYDBError(unknown))
	requireCode(t, WrapYDBError(grpc_status.Error(grpc_codes.NotFound, "database not found")), error_codes.YDBNotFound)
	for _, message := range []string{
		"operation/NOT_FOUND (code = 400140)",
		"operation/GENERIC_ERROR (code = 400080, issues = [{'Discovery for all topics failed. The last error was: no path'}])",
	} {
		cause := xerrors.New(message)
		wrapped := WrapYDBError(xerrors.Errorf("federation discovery failed: %w", cause))
		requireCode(t, wrapped, error_codes.YDBNotFound)
		require.ErrorIs(t, wrapped, cause)
		previous := grpc_status.Error(grpc_codes.Unavailable, "connection reset by peer")
		joined := errors.Join(xerrors.Errorf("non-retryable discovery error: %w", cause), previous)
		wrapped = WrapYDBError(xerrors.Errorf("open federated driver: %w", joined))
		requireCode(t, wrapped, error_codes.YDBNotFound)
		require.ErrorIs(t, wrapped, cause)
		require.ErrorIs(t, wrapped, previous)
	}
	unknown = xerrors.New("operation/GENERIC_ERROR (code = 400080, issues = [{'Discovery for all topics failed. The last error was: no path to host'}])")
	require.Same(t, unknown, WrapYDBError(unknown))
	legacy := coded.Errorf(error_codes.MissingData, "topic not found: %w", missing)
	require.Same(t, legacy, WrapYDBError(legacy))
}

func TestUnknownDatabaseDuringDiscovery(t *testing.T) {
	missing := grpc_status.Error(grpc_codes.Unauthenticated, "unauthenticated, unauthenticated, Unknown database")
	wrapped := xerrors.Errorf("cluster discovery failed: %w", missing)
	for _, err := range []error{missing, wrapped, errors.Join(grpc_status.Error(grpc_codes.Unavailable, "temporary unavailable"), wrapped)} {
		result := WrapYDBError(err)
		requireCode(t, result, error_codes.YDBDatabaseNotFound)
		require.ErrorIs(t, result, missing)
		requireCode(t, WrapUnknownDatabaseError(err), error_codes.YDBDatabaseNotFound)
		require.Equal(t, coded.User, coded.GetResponsibility(error_codes.YDBDatabaseNotFound))
	}
	for _, cause := range []error{
		grpc_status.Error(grpc_codes.Unauthenticated, "invalid token"),
		grpc_status.Error(grpc_codes.Unavailable, "Unknown database"),
		grpc_status.Error(grpc_codes.NotFound, "topic not found"),
		xerrors.New("no access"),
		xerrors.New("Unknown database"),
	} {
		wrapped := xerrors.Errorf("cluster discovery failed: %w", cause)
		result := WrapYDBError(wrapped)
		require.False(t, error_codes.YDBDatabaseNotFound.Contains(result))
		require.Same(t, wrapped, WrapUnknownDatabaseError(wrapped))
	}
}

func TestWrapYDBError(t *testing.T) {
	t.Run("nil, unknown and already coded errors are returned unchanged", func(t *testing.T) {
		require.NoError(t, WrapYDBError(nil))
		unknown := xerrors.New("unable to cast Decimal to string")
		require.Equal(t, unknown, WrapYDBError(unknown))
		alreadyCoded := xerrors.Errorf("driver: %w", coded.Errorf(error_codes.YDBNotFound, "cluster discovery failed: %w", unknown))
		require.Equal(t, alreadyCoded, WrapYDBError(alreadyCoded))
	})

	t.Run("transport unavailable", func(t *testing.T) {
		err := xerrors.Errorf("stream read table error: %w", grpc_status.Error(grpc_codes.Unavailable, "connection reset by peer"))
		requireCode(t, WrapYDBError(err), error_codes.YDBUnavailable)
	})

	t.Run("text-only cases", func(t *testing.T) {
		cases := map[string]coded.Code{
			"unable to describe path, path:notification_new, err:no access (address:...)":                                error_codes.YDBAccessDenied,
			"Cannot create YDB driver: cluster discovery failed (endpoint:\"ydb-ru.yandex.net:2135\")":                   error_codes.YDBConnectionFailed,
			"Cannot create YDB driver: failed to dial \"ydbproxy.ydb.cloud.yandex.net:2135\": context deadline exceeded": error_codes.YDBConnectionFailed,
			"Cannot create YDB driver: data source name '<invalid DSN>' wrong":                                           error_codes.YDBConnectionFailed,
		}
		for text, expected := range cases {
			requireCode(t, WrapYDBError(xerrors.New(text)), expected)
		}
	})
}
