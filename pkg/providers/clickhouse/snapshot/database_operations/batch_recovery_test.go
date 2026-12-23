package database_operations

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	conn_clickhouse "github.com/transferia/transferia/pkg/connection/clickhouse"
	"github.com/transferia/transferia/pkg/providers/clickhouse/httpclient"
	ch_eo_common "github.com/transferia/transferia/pkg/providers/clickhouse/snapshot/common"
	"github.com/transferia/transferia/pkg/providers/clickhouse/snapshot/part_uploader"
	"go.ytsaurus.tech/library/go/core/log"
)

// partialBatchHTTP applies the first action using the original SQL session and
// loses the response. Subsequent queries are forwarded to real ClickHouse.
type partialBatchHTTP struct {
	httpclient.HTTPClient
	attachInterrupted bool
	dropInterrupted   bool
}

var _ httpclient.HTTPClient = (*partialBatchHTTP)(nil)

func newPartialBatchHTTP(client httpclient.HTTPClient) *partialBatchHTTP {
	return &partialBatchHTTP{HTTPClient: client, attachInterrupted: false, dropInterrupted: false}
}

func (c *partialBatchHTTP) QueryStream(ctx context.Context, logger log.Logger, host *conn_clickhouse.Host, query any, params url.Values) (io.ReadCloser, error) {
	statement, _ := query.(string)
	first, _, batched := strings.Cut(statement, ", ")
	if batched && strings.HasPrefix(statement, "ALTER TABLE ") && strings.Contains(statement, " ATTACH PARTITION ") && !c.attachInterrupted {
		c.attachInterrupted = true
	} else if batched && strings.HasPrefix(statement, "DROP TABLE IF EXISTS ") && !c.dropInterrupted {
		c.dropInterrupted = true
		first += " SYNC"
	} else {
		return c.HTTPClient.QueryStream(ctx, logger, host, query, params)
	}
	body, err := c.HTTPClient.QueryStream(ctx, logger, host, first, params)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	response, err := io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(string(response)) != "" {
		return nil, fmt.Errorf("partial batch command failed: %s", response)
	}
	return nil, io.ErrUnexpectedEOF
}

func TestIntegrationPartialBatchesKeepExactlyOnce(test *testing.T) {
	fixture := newIntegrationDatabase(test)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	table := fixture.table
	const ddl = "CREATE TABLE events (id UInt64) ENGINE = MergeTree ORDER BY id"
	table.UseDefinition(ddl, false)
	node := fixture.tablesClient.NodesByShard()[0][0]
	table.AddReplica(node.Host.Name, 0, "")
	prefix := table.TemporaryTablePrefix()
	for index, partID := range []string{"first", "second", "third"} {
		attemptKey := ch_eo_common.Murmur128Hex(partID) + "_" + ch_eo_common.Murmur128Hex("attempt")
		name := prefix + attemptKey + "_ready"
		tableUUID := ch_eo_common.PartTableUUID(prefix, attemptKey, node.Host.Name)
		create, err := ch_eo_common.BuildCreateTableDDL(fixture.dstConfig.Database, name, tableUUID, ddl, "")
		require.NoError(test, err)
		_, err = node.DB.ExecContext(ctx, create)
		require.NoError(test, err)
		_, err = node.DB.ExecContext(ctx, "INSERT INTO "+fixture.tablesClient.QualifiedTableName(name)+" VALUES (?)", index+1)
		require.NoError(test, err)
	}
	require.NoError(test, table.CloseStaging(ctx))
	injection := newPartialBatchHTTP(node.HTTP)
	configureTestNodes(fixture, func(nodes [][]ch_eo_common.Node) [][]ch_eo_common.Node {
		nodes[0][0].HTTP = injection
		return nodes
	})
	operations := fixture.databaseOperations.ForTable(table.Snapshot(), testCheckpoint(table))
	parts, err := part_uploader.DiscoverReady(ctx, fixture.tablesClient, operations, fixture.dstConfig.Database, table.Snapshot())
	require.NoError(test, err)
	require.Len(test, parts, 3)
	require.NoError(test, fixture.buildCandidateTable(ctx, table, parts))
	require.True(test, injection.attachInterrupted)
	require.NoError(test, table.DecidePublication(ctx))
	operations = fixture.databaseOperations.ForTable(table.Snapshot(), testCheckpoint(table))
	require.NoError(test, operations.Publish(ctx))
	require.NoError(test, operations.DropPreviousTables(ctx))
	require.NoError(test, table.CompletePublication(ctx))

	operations = fixture.databaseOperations.ForTable(table.Snapshot(), testCheckpoint(table))
	require.ErrorIs(test, operations.DropTemporaryTables(ctx), io.ErrUnexpectedEOF)
	require.True(test, injection.dropInterrupted)
	require.Len(test, table.PendingTableUUIDs(), 1)
	recovered, err := fixture.store.LoadTable(ctx, table.StateKey())
	require.NoError(test, err)
	operations = fixture.databaseOperations.ForTable(recovered.Snapshot(), testCheckpoint(recovered))
	require.NoError(test, operations.DropTemporaryTables(ctx))
	require.Empty(test, recovered.PendingTableUUIDs())
	remaining, err := fixture.tablesClient.TableUUIDsByPrefix(ctx, node.Host.Name, prefix)
	require.NoError(test, err)
	require.Empty(test, remaining)
	rows, err := fixture.tablesClient.ReadStrings(ctx, node.Host.Name, "SELECT toString(id) FROM "+fixture.tablesClient.QualifiedTableName(table.DestinationTableName())+" ORDER BY id")
	require.NoError(test, err)
	require.Equal(test, []string{"1", "2", "3"}, rows)
}
