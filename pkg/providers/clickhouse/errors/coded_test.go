package errors

import (
	"net"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/errors/coded"
	error_codes "github.com/transferia/transferia/pkg/errors/codes"
)

func TestClickHouseQueryPermissions(t *testing.T) {
	require.True(t, error_codes.ClickHouseDistributedDDLUnavailable.Contains(ForbiddenDistributedDDLError))
	cause := &clickhouse.Exception{Code: 497, Message: "Access denied"}
	err := WrapQueryError(xerrors.Errorf("create table: %w", cause))
	require.True(t, error_codes.DatabaseAccessDenied.Contains(err))
	require.ErrorIs(t, err, cause)
	for _, message := range []string{"", "Insert queries are prohibited", "Replicated DDL queries are disabled"} {
		err := xerrors.Errorf("query: %w", &clickhouse.Exception{Code: 392, Message: message})
		require.Same(t, err, WrapQueryError(err))
	}
	cause = &clickhouse.Exception{Code: 392, Message: "Distributed DDL is prohibited"}
	err = WrapQueryError(xerrors.Errorf("create table: %w", cause))
	require.True(t, error_codes.ClickHouseDistributedDDLUnavailable.Contains(err))
	require.ErrorIs(t, err, cause)

	// ZooKeeper can be unavailable during an ordinary insert as well.
	insertErr := xerrors.Errorf("insert: %w", &clickhouse.Exception{Code: 225, Message: "ZooKeeper is unavailable"})
	require.Same(t, insertErr, WrapQueryError(insertErr))
	missingCluster := &clickhouse.Exception{Code: 701, Message: "Requested cluster 'cluster' not found"}
	require.Same(t, missingCluster, WrapQueryError(missingCluster))
	require.False(t, IsDistributedDDLError(missingCluster))
}

func TestClickHouseInsertDataErrors(t *testing.T) {
	for _, tc := range []struct {
		code         int32
		message      string
		expectedCode coded.Code
	}{
		{691, "Unknown element 'x' for enum", "ch.unknown_enum_element"},
		{117, "Size of JSON object at position 42 is extremely large. Expected not greater than 10 bytes", "ch.json_object_too_large"},
		{72, "Unsigned type must not contain '-' symbol", "ch.negative_unsigned_value"},
		{117, "Cannot parse input: expected '{' before: invalid JSON", ""},
		{72, "Cannot parse number from String", ""},
		{117, "Unsigned type must not contain '-' symbol", ""},
	} {
		t.Run(tc.message, func(t *testing.T) {
			cause := &clickhouse.Exception{Code: tc.code, Message: tc.message}
			err := xerrors.Errorf("apply batch 0 failed: %w", cause)
			wrapped := WrapQueryError(err)
			if tc.expectedCode == "" {
				require.Same(t, err, wrapped)
				return
			}
			var classified coded.CodedError
			require.ErrorAs(t, wrapped, &classified)
			require.Equal(t, tc.expectedCode, classified.Code())
			require.Equal(t, coded.User, coded.GetResponsibility(classified.Code()))
			require.ErrorIs(t, wrapped, cause)
			require.Same(t, wrapped, WrapQueryError(wrapped))
		})
	}
}

func TestWrapConnectError(t *testing.T) {
	require.NoError(t, WrapConnectError(nil))

	unknown := xerrors.Errorf("query error: %w", &clickhouse.Exception{Code: 81, Message: "Database db does not exist"})
	require.Equal(t, unknown, WrapConnectError(unknown))

	dial := xerrors.Errorf("query error: %w", &net.OpError{Op: "dial", Net: "tcp", Err: xerrors.New("i/o timeout")})
	require.True(t, error_codes.Dial.Contains(WrapConnectError(dial)))
	dns := xerrors.Errorf("query error: %w", &net.DNSError{Err: "no such host", Name: "ch.example"})
	require.True(t, error_codes.Dial.Contains(WrapConnectError(dns)))

	auth := xerrors.Errorf("query error: %w", &clickhouse.Exception{Code: 516, Message: "Authentication failed"})
	require.True(t, error_codes.InvalidCredential.Contains(WrapConnectError(auth)))

	alreadyCoded := coded.Errorf(error_codes.ClickHouseSSLRequired, "ssl: %w", auth)
	require.Equal(t, alreadyCoded, WrapConnectError(alreadyCoded))
}
