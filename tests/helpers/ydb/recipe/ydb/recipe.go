package ydbrecipe

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	ydbhelpers "github.com/transferia/transferia/tests/helpers/ydb"
	ydbtopic "github.com/transferia/transferia/tests/helpers/ydb/topic"
	ydb_go_sdk "github.com/ydb-platform/ydb-go-sdk/v3"
	ydb_credentials "github.com/ydb-platform/ydb-go-sdk/v3/credentials"
)

func Driver(t *testing.T, opts ...ydb_go_sdk.Option) *ydb_go_sdk.Driver {
	instance, port, database, creds := InstancePortDatabaseCreds(t)
	return ydbhelpers.OpenDriver(context.Background(), t, instance, port, database, creds, opts...)
}

func InstancePortDatabaseCreds(t *testing.T) (string, int, string, ydb_credentials.Credentials) {
	parts := strings.Split(os.Getenv("YDB_ENDPOINT"), ":")
	require.Len(t, parts, 2)

	instance := parts[0]
	port, err := strconv.Atoi(parts[1])
	require.NoError(t, err)

	database := os.Getenv("YDB_DATABASE")
	if database == "" {
		database = "local"
	}

	var creds ydb_credentials.Credentials
	token := Token()
	if token != "" {
		creds = ydb_credentials.NewAccessTokenCredentials(token)
	}

	return instance, port, database, creds
}

func Token() string {
	return os.Getenv("YDB_TOKEN")
}

func CreateAndFillTopic(t *testing.T, topicName string, messages [][]byte) {
	t.Helper()
	driver := Driver(t)
	defer func() { require.NoError(t, driver.Close(context.Background())) }()
	ydbtopic.CreateAndFillTopic(t, topicName, messages, driver)
}
