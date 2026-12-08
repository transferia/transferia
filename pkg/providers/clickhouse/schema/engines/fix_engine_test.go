package engines

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFixEngine(t *testing.T) {
	t.Run("check all conversion pairs", func(t *testing.T) {
		t.Run("MergeTree -> MergeTree", func(t *testing.T) {
			result, err := FixEngine(`MergeTree()`, false, false, "db", "table", "zkPath")
			require.NoError(t, err)
			require.Equal(t, `MergeTree()`, result)
		})
		t.Run("ReplicatedMergeTree -> MergeTree", func(t *testing.T) {
			result, err := FixEngine(`ReplicatedMergeTree()`, false, false, "db", "table", "zkPath")
			require.NoError(t, err)
			require.Equal(t, `MergeTree()`, result)
		})
		t.Run("ReplicatedMergeTree -> MergeTree", func(t *testing.T) {
			result, err := FixEngine(`ReplicatedMergeTree('a/b', '{replica}')`, false, false, "db", "table", "zkPath")
			require.NoError(t, err)
			require.Equal(t, `MergeTree()`, result)
		})
		t.Run("MergeTree -> ReplicatedMergeTree", func(t *testing.T) {
			result, err := FixEngine(`MergeTree()`, true, false, "db", "table", "zkPath")
			require.NoError(t, err)
			require.Equal(t, `ReplicatedMergeTree()`, result)
		})
	})

	t.Run("check all parameters after engine - saved", func(t *testing.T) {
		t.Run("MergeTree -> MergeTree", func(t *testing.T) {
			result, err := FixEngine(`MergeTree() ORDER BY id SETTINGS index_granularity = 8192`, false, false, "db", "table", "myZkPath")
			require.NoError(t, err)
			require.Equal(t, `MergeTree() ORDER BY id SETTINGS index_granularity = 8192`, result)
		})
		t.Run("MergeTree -> ReplicatedMergeTree", func(t *testing.T) {
			result, err := FixEngine(`MergeTree() ORDER BY id SETTINGS index_granularity = 8192`, true, false, "db", "table", "myZkPath")
			require.NoError(t, err)
			require.Equal(t, `ReplicatedMergeTree() ORDER BY id SETTINGS index_granularity = 8192`, result)
		})
		t.Run("ReplicatedMergeTree -> MergeTree", func(t *testing.T) {
			result, err := FixEngine(`ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}') ORDER BY id SETTINGS index_granularity = 8192`, false, false, "db", "table", "myZkPath")
			require.NoError(t, err)
			require.Equal(t, `MergeTree() ORDER BY id SETTINGS index_granularity = 8192`, result)
		})
		t.Run("ReplicatedMergeTree -> ReplicatedMergeTree", func(t *testing.T) {
			result, err := FixEngine(`ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}') ORDER BY id SETTINGS index_granularity = 8192`, true, false, "db", "table", "myZkPath")
			require.NoError(t, err)
			require.Equal(t, `ReplicatedMergeTree(myZkPath, '{replica}') ORDER BY id SETTINGS index_granularity = 8192`, result)
		})
	})

	t.Run("Replicated database - explicit zookeeper_path/replica_name must be omitted", func(t *testing.T) {
		t.Run("MergeTree -> ReplicatedMergeTree", func(t *testing.T) {
			result, err := FixEngine(`MergeTree() ORDER BY id`, true, true, "db", "table", "myZkPath")
			require.NoError(t, err)
			require.Equal(t, `ReplicatedMergeTree() ORDER BY id`, result)
		})
		t.Run("ReplacingMergeTree -> ReplicatedReplacingMergeTree keeps base params", func(t *testing.T) {
			result, err := FixEngine(`ReplacingMergeTree(ver) ORDER BY id`, true, true, "db", "table", "myZkPath")
			require.NoError(t, err)
			require.Equal(t, `ReplicatedReplacingMergeTree(ver) ORDER BY id`, result)
		})
		t.Run("ReplicatedReplacingMergeTree drops zk args, keeps base params", func(t *testing.T) {
			result, err := FixEngine(`ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}', ver) ORDER BY id`, true, true, "db", "table", "myZkPath")
			require.NoError(t, err)
			require.Equal(t, `ReplicatedReplacingMergeTree(ver) ORDER BY id`, result)
		})
		t.Run("already argless ReplicatedMergeTree stays unchanged", func(t *testing.T) {
			result, err := FixEngine(`ReplicatedMergeTree() ORDER BY id`, true, true, "db", "table", "myZkPath")
			require.NoError(t, err)
			require.Equal(t, `ReplicatedMergeTree() ORDER BY id`, result)
		})
	})
}

func TestFixEngineSummingMergeTree(t *testing.T) {
	const columns = "(clicks, impressions, cost, bid, impressions_in_top)"
	const suffix = " PARTITION BY date ORDER BY (advertiser_id, sales_campaign_id, partner_id, ssku)"
	const local = "SummingMergeTree(" + columns + ")"
	const implicit = "ReplicatedSummingMergeTree(" + columns + ")"
	const explicit = "ReplicatedSummingMergeTree('/old/path', '{replica}', " + columns + ")"
	const targetPath = "'/clickhouse/tables/{shard}/db.table_cdc'"
	const target = "ReplicatedSummingMergeTree(" + targetPath + ", '{replica}', " + columns + ")"

	for _, tc := range []struct {
		name, source, want       string
		replicated, replicatedDB bool
	}{
		{"explicit to local", explicit, local, false, false},
		{"implicit to local", implicit, local, false, false},
		{"replace path", explicit, target, true, false},
		{"omit path in replicated database", explicit, implicit, true, true},
		{"local to replicated", local, target, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := FixEngine(tc.source+suffix, tc.replicated, tc.replicatedDB, "db", "table", targetPath)
			require.NoError(t, err)
			require.Equal(t, tc.want+suffix, got)
		})
	}
}

func TestFixEngineReplacingWithImplicitReplicationParams(t *testing.T) {
	const source = "ReplicatedReplacingMergeTree(ver, is_deleted) ORDER BY id"
	got, err := FixEngine(source, false, false, "db", "table", "")
	require.NoError(t, err)
	require.Equal(t, "ReplacingMergeTree(ver, is_deleted) ORDER BY id", got)

	got, err = FixEngine(source, true, true, "db", "table", "")
	require.NoError(t, err)
	require.Equal(t, source, got)
}
