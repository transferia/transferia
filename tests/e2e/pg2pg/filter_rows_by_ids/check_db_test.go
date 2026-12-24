package filterrowsbyids

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	provider_postgres "github.com/transferia/transferia/pkg/providers/postgres"
	"github.com/transferia/transferia/pkg/providers/postgres/pgrecipe"
	"github.com/transferia/transferia/pkg/runtime/local"
	transformer_filter "github.com/transferia/transferia/pkg/transformer/registry/filter"
	transformer_filter_rows_by_ids "github.com/transferia/transferia/pkg/transformer/registry/filter_rows_by_ids"
	"github.com/transferia/transferia/pkg/worker/tasks"
	"github.com/transferia/transferia/tests/helpers/network"
	_ "github.com/transferia/transferia/tests/helpers/registration/postgres"
	"github.com/transferia/transferia/tests/helpers/storage"
	"github.com/transferia/transferia/tests/helpers/storage/storagecomparison"
	"github.com/transferia/transferia/tests/helpers/testmetrics"
	transferhelpers "github.com/transferia/transferia/tests/helpers/transfer"
	transformerhelpers "github.com/transferia/transferia/tests/helpers/transformer"
)

var (
	Source = pgrecipe.RecipeSource(pgrecipe.WithInitDir("init_source"))
	Target = pgrecipe.RecipeTarget()
)

func init() {
	_ = os.Setenv("YC", "1")                                                                                          // to not go to vanga
	transferhelpers.InitSrcDst(transferhelpers.TransferID, Source, Target, abstract.TransferTypeSnapshotAndIncrement) // to WithDefaults() & FillDependentFields(): IsHomo, helpers.TransferID, IsUpdateable
}

func TestGroup(t *testing.T) {
	defer func() {
		require.NoError(t, network.CheckConnections(
			network.LabeledPort{Label: "PG source", Port: Source.Port},
			network.LabeledPort{Label: "PG target", Port: Target.Port},
		))
	}()

	t.Run("FilterRowsByIds", func(t *testing.T) {
		t.Run("Replication", Replication)
	})
}

func runTransfer(t *testing.T, source *provider_postgres.PgSource, target *provider_postgres.PgDestination) *local.LocalWorker {
	transfer := transferhelpers.MakeTransfer(transferhelpers.TransferID, source, target, abstract.TransferTypeSnapshotAndIncrement)

	transformer, err := transformer_filter_rows_by_ids.NewFilterRowsByIDsTransformer(
		transformer_filter_rows_by_ids.Config{
			Tables: transformer_filter.Tables{
				IncludeTables: []string{"testtable"},
			},
			Columns: transformer_filter.Columns{
				IncludeColumns: []string{"id", "id2"},
			},
			AllowedIDs: []string{
				// should match with `id` value during initial copying
				"ID1",
				// should match with prefix of `id2` value during initial copying
				"ID2_2",
				// should match with `id` value during replicating
				"ID4",
			},
		},
		logger.Log,
	)
	require.NoError(t, err)
	transformerhelpers.AddTransformer(t, transfer, transformer)

	err = tasks.ActivateDelivery(context.TODO(), nil, coordinator.NewFakeClient(), *transfer, testmetrics.EmptyRegistry())
	require.NoError(t, err)

	localWorker := local.NewLocalWorker(coordinator.NewFakeClient(), transfer, testmetrics.EmptyRegistry(), logger.Log)
	localWorker.Start()
	return localWorker
}

func Replication(t *testing.T) {
	worker := runTransfer(t, Source, Target)
	defer func(worker *local.LocalWorker) {
		_ = worker.Stop()
	}(worker)

	// update while replicating
	{
		srcConn, err := provider_postgres.MakeConnPoolFromSrc(Source, logger.Log)
		require.NoError(t, err)
		defer srcConn.Close()

		_, err = srcConn.Exec(context.Background(),
			`update testtable set val = 1 where id = 'ID0'`)
		require.NoError(t, err)
		_, err = srcConn.Exec(context.Background(),
			`update testtable set val = 2 where id = 'ID1'`)
		require.NoError(t, err)
		_, err = srcConn.Exec(context.Background(),
			`update testtable set val = 3 where id = 'ID2'`)
		require.NoError(t, err)
		_, err = srcConn.Exec(context.Background(),
			`update testtable set val = 4 where id = 'ID3'`)
		require.NoError(t, err)
		_, err = srcConn.Exec(context.Background(),
			`insert into testtable (id, id2, val) values ('ID4', 'ID2_4_suffix', 4)`)
		require.NoError(t, err)
	}

	// check
	{
		require.NoError(t, storage.WaitDestinationEqualRowsCount("public", "testtable", storagecomparison.GetSampleableStorageByModel(t, Target), 2*time.Minute, 3))

		dstConn, err := provider_postgres.MakeConnPoolFromDst(Target, logger.Log)
		require.NoError(t, err)
		defer dstConn.Close()

		var val int

		err = dstConn.QueryRow(context.Background(), `SELECT val FROM testtable WHERE id = 'ID1'`).Scan(&val)
		require.NoError(t, err)
		require.Equal(t, 2, val)
		err = dstConn.QueryRow(context.Background(), `SELECT val FROM testtable WHERE id = 'ID2'`).Scan(&val)
		require.NoError(t, err)
		require.Equal(t, 3, val)
		err = dstConn.QueryRow(context.Background(), `SELECT val FROM testtable WHERE id = 'ID4'`).Scan(&val)
		require.NoError(t, err)
		require.Equal(t, 4, val)
	}
}
