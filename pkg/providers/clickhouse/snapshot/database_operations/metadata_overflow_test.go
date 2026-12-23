package database_operations

import (
	"context"
	"testing"

	clickhouse_go "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/providers/clickhouse/conn"
	ch_eo_common "github.com/transferia/transferia/pkg/providers/clickhouse/snapshot/common"
)

func TestIntegrationSnapshotMetadataRejectsResultOverflow(test *testing.T) {
	fixture := newIntegrationDatabase(test)
	ctx := context.Background()
	node := fixture.tablesClient.NodesByShard()[0][0]
	prefix := fixture.table.TemporaryTablePrefix()
	partitionedName := prefix + "partitioned"
	partitionedTable := fixture.tablesClient.QualifiedTableName(partitionedName)
	for _, name := range []string{partitionedName, prefix + "empty"} {
		_, err := node.DB.ExecContext(ctx, "CREATE TABLE "+fixture.tablesClient.QualifiedTableName(name)+" (id UInt64) ENGINE = MergeTree PARTITION BY id ORDER BY id")
		require.NoError(test, err)
	}
	_, err := node.DB.ExecContext(ctx, "INSERT INTO "+partitionedTable+" SELECT number FROM numbers(8)")
	require.NoError(test, err)

	limitedCtx := clickhouse_go.Context(ctx, clickhouse_go.WithSettings(clickhouse_go.Settings{
		"max_result_rows":      1,
		"max_block_size":       1,
		"max_threads":          1,
		"result_overflow_mode": "break",
	}))
	test.Run("table_identities", func(test *testing.T) {
		identities, err := fixture.tablesClient.TableUUIDsByPrefix(limitedCtx, node.Host.Name, prefix)
		var serverError *clickhouse_go.Exception
		require.ErrorAs(test, err, &serverError)
		require.EqualValues(test, 396, serverError.Code) // TOO_MANY_ROWS_OR_BYTES
		require.Nil(test, identities)
	})
	test.Run("partition_metadata", func(test *testing.T) {
		// The identity lookup fits the limit; the partition lookup cannot.
		metadata, err := fixture.tablesClient.TableMetadataByPrefix(limitedCtx, node.Host.Name, partitionedName)
		var serverError *clickhouse_go.Exception
		require.ErrorAs(test, err, &serverError)
		require.EqualValues(test, 396, serverError.Code)
		require.Nil(test, metadata)
	})
	test.Run("group_by_limit", func(test *testing.T) {
		groupLimitedCtx := clickhouse_go.Context(ctx, clickhouse_go.WithSettings(clickhouse_go.Settings{
			"max_rows_to_group_by":   1,
			"max_threads":            1,
			"group_by_overflow_mode": "any",
		}))
		metadata, err := fixture.tablesClient.TableMetadataByPrefix(groupLimitedCtx, node.Host.Name, partitionedName)
		var serverError *clickhouse_go.Exception
		require.ErrorAs(test, err, &serverError)
		require.EqualValues(test, 158, serverError.Code) // TOO_MANY_ROWS
		require.Nil(test, metadata)
	})
	metadata, err := fixture.tablesClient.TableMetadataByPrefix(ctx, node.Host.Name, prefix)
	require.NoError(test, err)
	require.Len(test, metadata, 2)
	require.EqualValues(test, 8, metadata[partitionedName].RowCount)
	require.Len(test, metadata[partitionedName].PartitionIDs, 8)
}

func TestIntegrationSnapshotMetadataWithFixedGroupingSettings(test *testing.T) {
	fixture := newIntegrationDatabase(test)
	ctx := context.Background()
	node := fixture.tablesClient.NodesByShard()[0][0]
	prefix := fixture.table.TemporaryTablePrefix()
	name := prefix + "partitioned"
	_, err := node.DB.ExecContext(ctx, "CREATE TABLE "+fixture.tablesClient.QualifiedTableName(name)+" (id UInt64) ENGINE = MergeTree PARTITION BY id ORDER BY id")
	require.NoError(test, err)
	expectedUUID, err := fixture.tablesClient.TableUUID(ctx, node.Host.Name, name)
	require.NoError(test, err)
	require.NotEmpty(test, expectedUUID)

	config := *fixture.dstConfig
	config.User = "metadata_fixed_modes"
	params, err := config.ToSinkParams(new(model.Transfer))
	require.NoError(test, err)
	connection, err := conn.ConnectNative(node.Host, params)
	require.NoError(test, err)
	test.Cleanup(func() { require.NoError(test, connection.Close()) })
	client := ch_eo_common.NewClient(&config, fixture.logger, [][]ch_eo_common.Node{{ch_eo_common.NewNode(node.Host, connection, nil)}})

	// UUID discovery is also used to finish cleanup when no tables remain.
	identities, err := client.TableUUIDsByPrefix(ctx, node.Host.Name, prefix)
	require.NoError(test, err)
	require.Equal(test, map[string]string{name: expectedUUID}, identities)
	identities, err = client.TableUUIDsByPrefix(ctx, node.Host.Name, prefix+"missing")
	require.NoError(test, err)
	require.Empty(test, identities)

	// Grouping requires a complete result. A profile that forbids changing
	// its unsafe grouping mode must fail the partition metadata read.
	metadata, err := client.TableMetadataByPrefix(ctx, node.Host.Name, prefix)
	var serverError *clickhouse_go.Exception
	require.ErrorAs(test, err, &serverError)
	require.EqualValues(test, 452, serverError.Code) // SETTING_CONSTRAINT_VIOLATION
	require.Nil(test, metadata)
}
