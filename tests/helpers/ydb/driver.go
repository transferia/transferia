package ydb

import (
	"context"
	"net"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	ydb_go_sdk "github.com/ydb-platform/ydb-go-sdk/v3"
	ydb_credentials "github.com/ydb-platform/ydb-go-sdk/v3/credentials"
	"github.com/ydb-platform/ydb-go-sdk/v3/sugar"
)

func OpenDriver(ctx context.Context, t *testing.T, instance string, port int, database string, creds ydb_credentials.Credentials, opts ...ydb_go_sdk.Option) *ydb_go_sdk.Driver {
	t.Helper()
	dsn := sugar.DSN(net.JoinHostPort(instance, strconv.Itoa(port)), database)
	if creds != nil {
		opts = append(opts, ydb_go_sdk.WithCredentials(creds))
	}
	driver, err := ydb_go_sdk.Open(ctx, dsn, opts...)
	require.NoError(t, err)

	return driver
}
