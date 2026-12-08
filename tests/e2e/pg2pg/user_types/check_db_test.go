package usertypes

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/dblog/tablequery"
	provider_postgres "github.com/transferia/transferia/pkg/providers/postgres"
	"github.com/transferia/transferia/pkg/providers/postgres/pgrecipe"
	"github.com/transferia/transferia/pkg/storage_factory"
	"github.com/transferia/transferia/pkg/worker/tasks"
	"github.com/transferia/transferia/tests/helpers/delivery"
	"github.com/transferia/transferia/tests/helpers/network"
	_ "github.com/transferia/transferia/tests/helpers/registration/postgres"
	"github.com/transferia/transferia/tests/helpers/storage/storagecomparison"
	transferhelpers "github.com/transferia/transferia/tests/helpers/transfer"
)

var (
	Source = *pgrecipe.RecipeSource(pgrecipe.WithInitDir("init_source"))
	Target = *pgrecipe.RecipeTarget()
)

func init() {
	_ = os.Setenv("YC", "1") // to not go to vanga
}

func loadSnapshot(t *testing.T, sharded bool) {
	Source.PreSteps.Constraint = true
	Target.DisableSQLFallback = true
	transferhelpers.InitSrcDst(transferhelpers.TransferID, &Source, &Target, abstract.TransferTypeSnapshotOnly) // to WithDefaults() & FillDependentFields(): IsHomo, helpers.TransferID, IsUpdateable
	transfer := transferhelpers.MakeTransfer(transferhelpers.TransferID, &Source, &Target, abstract.TransferTypeSnapshotOnly)

	ctx := context.Background()
	srcConn, err := provider_postgres.MakeConnPoolFromSrc(&Source, logger.Log)
	require.NoError(t, err)
	defer srcConn.Close()
	dstConn, err := provider_postgres.MakeConnPoolFromDst(&Target, logger.Log)
	require.NoError(t, err)
	defer dstConn.Close()
	// Each mode must discover the source before pre-steps create destination types.
	_, err = dstConn.Exec(ctx, `DROP SCHEMA public CASCADE; CREATE SCHEMA public; DROP SCHEMA IF EXISTS "woshiPushiMushi" CASCADE`)
	require.NoError(t, err)
	var sourceOID, targetOID uint32
	require.NoError(t, srcConn.QueryRow(ctx, `SELECT 'public.udt'::regtype::oid`).Scan(&sourceOID))
	var missing bool
	require.NoError(t, dstConn.QueryRow(ctx, `SELECT to_regtype('public.udt') IS NULL`).Scan(&missing))
	require.True(t, missing, "pre-steps must create the destination type after source discovery")
	// Ensure that falling back to source OIDs cannot accidentally produce valid arrays.
	for i := 0; i < 100 && targetOID <= sourceOID; i++ {
		_, err = dstConn.Exec(ctx, `CREATE TYPE public.mapping_oid_padding AS ENUM ('unused')`)
		require.NoError(t, err)
		require.NoError(t, dstConn.QueryRow(ctx, `SELECT 'public.mapping_oid_padding'::regtype::oid`).Scan(&targetOID))
		_, err = dstConn.Exec(ctx, `DROP TYPE public.mapping_oid_padding`)
		require.NoError(t, err)
	}
	require.Greater(t, targetOID, sourceOID)

	if sharded {
		transferhelpers.WithLocalRuntime(transfer, 2, 1)
		worker := delivery.ActivateSharded(t, transfer, nil)
		defer worker.Close(t)
	} else {
		worker := delivery.Activate(t, transfer)
		defer worker.Close(t)
	}

	require.NoError(t, dstConn.QueryRow(ctx, `SELECT 'public.udt'::regtype::oid`).Scan(&targetOID))
	require.NotEqual(t, sourceOID, targetOID)
	require.NoError(t, storagecomparison.CompareStorages(t, Source, Target, storagecomparison.NewCompareStorageParams()))
}

func checkReplicationWorks(t *testing.T) {
	transferhelpers.InitSrcDst(transferhelpers.TransferID, &Source, &Target, abstract.TransferTypeSnapshotAndIncrement) // to WithDefaults() & FillDependentFields(): IsHomo, helpers.TransferID, IsUpdateable
	transfer := transferhelpers.MakeTransfer(transferhelpers.TransferID, &Source, &Target, abstract.TransferTypeSnapshotAndIncrement)

	worker := delivery.Activate(t, transfer)
	defer worker.Close(t)

	srcConn, err := provider_postgres.MakeConnPoolFromSrc(&Source, logger.Log)
	require.NoError(t, err)
	defer srcConn.Close()

	_, err = srcConn.Exec(context.Background(), `INSERT INTO testtable VALUES (2, 'choovuck', 'zhepa', 'EinScheissdreckWerdeIchTun', (2, '456')::udt, ARRAY [(3, 'foo1')::udt, (4, 'bar1')::udt])`)
	require.NoError(t, err)
	require.NoError(t, storagecomparison.WaitStoragesSynced(t, Source, Target, 50, storagecomparison.NewCompareStorageParams()))

	tag, err := srcConn.Exec(context.Background(), `UPDATE testtable SET fancy = 'zhopa', deuch = 'DuGehstMirAufDieEier', udt = (3, '789')::udt, udt_arr = ARRAY [(5, 'foo2')::udt, (6, 'bar2')::udt] where id = 2`)
	require.NoError(t, err)
	require.EqualValues(t, tag.RowsAffected(), 1)
	require.NoError(t, storagecomparison.WaitStoragesSynced(t, Source, Target, 50, storagecomparison.NewCompareStorageParams()))
}

func checkDirectReads(t *testing.T) {
	ctx := context.Background()
	transfer := transferhelpers.MakeTransfer(transferhelpers.TransferID, &Source, &Target, abstract.TransferTypeSnapshotOnly)
	table := abstract.TableDescription{Schema: "public", Name: "testtable"}
	for _, tc := range []struct {
		name string
		read func(*provider_postgres.Storage, abstract.Pusher) error
	}{
		{"table", func(storage *provider_postgres.Storage, push abstract.Pusher) error {
			return storage.LoadTable(ctx, table, push)
		}},
		{"query", func(storage *provider_postgres.Storage, push abstract.Pusher) error {
			return storage.LoadQueryTable(ctx, *tablequery.NewTableQuery(table.ID(), true, "", 0, 0), push)
		}},
		{"keys", func(storage *provider_postgres.Storage, push abstract.Pusher) error {
			return storage.LoadSampleBySet(table, []map[string]interface{}{{"id": int32(1)}}, push)
		}},
		{"bounds", func(storage *provider_postgres.Storage, push abstract.Pusher) error {
			return storage.LoadTopBottomSample(table, push)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry := solomon.NewRegistry(nil)
			storage, err := storage_factory.NewStorage(transfer, coordinator.NewFakeClient(), registry)
			require.NoError(t, err)
			defer storage.Close()
			pgStorage := storage.(*provider_postgres.Storage)
			require.NoError(t, pgStorage.PrepareTypeMapping(ctx))
			dstConn, err := provider_postgres.MakeConnPoolFromDst(&Target, logger.Log)
			require.NoError(t, err)
			defer dstConn.Close()
			_, err = dstConn.Exec(ctx, "TRUNCATE public.testtable")
			require.NoError(t, err)
			destination := Target
			destination.CopyUpload = true
			destination.DisableSQLFallback = true
			sink, err := provider_postgres.NewSink(logger.Log, transfer.ID, destination.ToSinkParams(), registry)
			require.NoError(t, err)
			defer func() { require.NoError(t, sink.Close()) }()
			require.NoError(t, tc.read(pgStorage, sink.Push))
			require.NoError(t, storagecomparison.CompareStorages(t, Source, Target, storagecomparison.NewCompareStorageParams()))
		})
	}
}

func TestUserTypes(t *testing.T) {
	defer func() {
		require.NoError(t, network.CheckConnections(
			network.LabeledPort{Label: "PG source", Port: Source.Port},
			network.LabeledPort{Label: "PG target", Port: Target.Port},
		))
	}()

	t.Run("single worker snapshot", func(t *testing.T) { loadSnapshot(t, false) })
	t.Run("sharded snapshot", func(t *testing.T) { loadSnapshot(t, true) })
	t.Run("sharded DBLog snapshot", func(t *testing.T) {
		Source.DBLogEnabled = true
		defer func() { Source.DBLogEnabled = false }()
		loadSnapshot(t, true)
	})
	t.Run("preview", func(t *testing.T) {
		source := Source
		source.IsHomo = false
		transfer := transferhelpers.MakeTransfer(transferhelpers.TransferID, &source, &model.MockDestination{}, abstract.TransferTypeSnapshotOnly)
		result := tasks.SniffSnapshotData(context.Background(), abstract.NewTestResult(), transfer)
		require.NoError(t, result.Err())
		table := abstract.TableID{Namespace: "public", Name: "testtable"}
		require.Contains(t, result.Schema, table)
		rows := result.Preview[table]
		require.Len(t, rows, 1)
		require.Equal(t, "chuvak", rows[0].AsMap()["charvar"])
		require.Equal(t, "zhopa", rows[0].AsMap()["fancy"])
	})
	t.Run("direct reads", checkDirectReads)
	checkReplicationWorks(t)
}
