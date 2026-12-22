package ydb

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/pkg/debezium"
	debeziumparameters "github.com/transferia/transferia/pkg/debezium/parameters"
	"github.com/transferia/transferia/pkg/parsers"
	"github.com/transferia/transferia/pkg/providers/ydb/cdc"
	"github.com/ydb-platform/ydb-go-sdk/v3/table/options"
	"github.com/ydb-platform/ydb-go-sdk/v3/table/types"
)

type cdcTableDescriberMock struct{}

var _ cdc.TableDescriber = (*cdcTableDescriberMock)(nil)

func (*cdcTableDescriberMock) DescribeTable(
	_ context.Context,
	_ string,
	_ ...options.DescribeTableOption,
) (*options.Description, error) {
	return &options.Description{
		Columns: []options.Column{
			{Name: "id", Type: types.TypeUint64},
			{Name: "value", Type: types.TypeInt64},
		},
		PrimaryKey: []string{"id"},
	}, nil
}

func TestCDCChangeItemIsCompatibleWithDebeziumEmitter(t *testing.T) {
	parser, err := cdc.NewParser(context.Background(), &cdcTableDescriberMock{}, "/local", "feed", []string{"table"})
	require.NoError(t, err)
	items, err := parser.Parse(context.Background(), []parsers.MessageBatch{{
		Topic:    "/local/table/feed",
		Messages: []parsers.Message{{Value: []byte(`{"key":[1],"update":{"value":2}}`)}},
	}}, false)
	require.NoError(t, err)
	require.Len(t, items, 1)
	emitter, err := debezium.NewMessagesEmitter(map[string]string{
		debeziumparameters.DatabaseDBName: "public",
		debeziumparameters.TopicPrefix:    "my_topic",
		debeziumparameters.SourceType:     "ydb",
	}, "1.1.2.Final", false, logger.Log)
	require.NoError(t, err)
	messages, err := emitter.EmitKV(&items[0], time.Time{}, false, nil)
	require.NoError(t, err)
	require.NotEmpty(t, messages)
}
