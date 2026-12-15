package light

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	provider_mysql "github.com/transferia/transferia/pkg/providers/mysql"
	"github.com/transferia/transferia/pkg/providers/mysql/mysqlrecipe"
	"github.com/transferia/transferia/pkg/worker/tasks"
	"github.com/transferia/transferia/tests/helpers/mysql"
	"github.com/transferia/transferia/tests/helpers/network"
	_ "github.com/transferia/transferia/tests/helpers/registration/mysql"
	"github.com/transferia/transferia/tests/helpers/storage/storagecomparison"
	"github.com/transferia/transferia/tests/helpers/testmetrics"
	transferhelpers "github.com/transferia/transferia/tests/helpers/transfer"
)

var (
	TransferType = abstract.TransferTypeSnapshotOnly
	Source       = *mysql.RecipeMysqlSource()
	Target       = *mysql.RecipeMysqlTarget(mysqlrecipe.WithPrefix("TARGET_"))
)

func init() {
	_ = os.Setenv("YC", "1")                                                               // to not go to vanga
	transferhelpers.InitSrcDst(transferhelpers.TransferID, &Source, &Target, TransferType) // to WithDefaults() & FillDependentFields(): IsHomo, helpers.TransferID, IsUpdateable

	Source.ObjectTransferSettings.View = provider_mysql.MysqlObjectTransferStagePre
	Source.ObjectTransferSettings.Routine = provider_mysql.MysqlObjectTransferStagePre
	Source.ObjectTransferSettings.Trigger = provider_mysql.MysqlObjectTransferStagePost
}

func TestGroup(t *testing.T) {
	defer func() {
		require.NoError(t, network.CheckConnections(
			network.LabeledPort{Label: "Mysql source", Port: Source.Port},
			network.LabeledPort{Label: "Mysql target", Port: Target.Port},
		))
	}()

	t.Run("Main group", func(t *testing.T) {
		t.Run("Existence", Existence)
		t.Run("Schema phases", SchemaPhases)
		t.Run("Snapshot", Schema)
	})
}

func Existence(t *testing.T) {
	_, err := provider_mysql.NewStorage(Source.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	_, err = provider_mysql.NewStorage(Target.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
}

func SchemaPhases(t *testing.T) {
	source := Source
	source.IncludeTableRegex = []string{"^address$", "^city$", "^country$"}
	source.ObjectTransferSettings.View = provider_mysql.MysqlObjectTransferStageNever
	source.ObjectTransferSettings.Routine = provider_mysql.MysqlObjectTransferStageNever
	source.ObjectTransferSettings.Trigger = provider_mysql.MysqlObjectTransferStageNever
	transfer := transferhelpers.MakeTransfer(transferhelpers.TransferID, &source, &Target, TransferType)
	require.NoError(t, provider_mysql.LoadMysqlSchema(
		transfer,
		new(model.TransferOperation),
		testmetrics.EmptyRegistry(),
		provider_mysql.MysqlSchemaPhasePre,
	))

	targetStorage, err := provider_mysql.NewStorage(Target.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	defer targetStorage.Close()
	defer func() {
		require.NoError(t, cleanupSchemaPhaseTables(targetStorage))
	}()

	require.True(t, mysqlIndexExists(t, targetStorage, "address", "PRIMARY"))
	require.True(t, mysqlIndexExists(t, targetStorage, "address", "idx_fk_city_id"))
	require.True(t, mysqlForeignKeyExists(t, targetStorage, "address", "fk_address_city"))

	require.NoError(t, provider_mysql.LoadMysqlSchema(
		transfer,
		new(model.TransferOperation),
		testmetrics.EmptyRegistry(),
		provider_mysql.MysqlSchemaPhasePost,
	))
	require.True(t, mysqlIndexExists(t, targetStorage, "address", "idx_fk_city_id"))
	require.True(t, mysqlForeignKeyExists(t, targetStorage, "address", "fk_address_city"))

	// Legacy endpoints have no post objects, so the post phase is a no-op and retry-safe.
	require.NoError(t, provider_mysql.LoadMysqlSchema(
		transfer,
		new(model.TransferOperation),
		testmetrics.EmptyRegistry(),
		provider_mysql.MysqlSchemaPhasePost,
	))
}

func cleanupSchemaPhaseTables(storage *provider_mysql.Storage) error {
	ctx := context.Background()
	connection, err := storage.DB.Conn(ctx)
	if err != nil {
		return err
	}
	defer connection.Close()

	if _, err = connection.ExecContext(ctx, "SET FOREIGN_KEY_CHECKS=0"); err != nil {
		return err
	}
	_, dropErr := connection.ExecContext(ctx, fmt.Sprintf(
		"DROP TABLE IF EXISTS `%s`.`address`, `%s`.`city`, `%s`.`country`",
		Target.Database,
		Target.Database,
		Target.Database,
	))
	_, restoreErr := connection.ExecContext(ctx, "SET FOREIGN_KEY_CHECKS=1")
	if dropErr != nil {
		return dropErr
	}
	return restoreErr
}

func mysqlIndexExists(t *testing.T, storage *provider_mysql.Storage, table, index string) bool {
	t.Helper()
	var count int
	require.NoError(t, storage.DB.QueryRowContext(
		context.Background(),
		"SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema = ? AND table_name = ? AND index_name = ?",
		Target.Database,
		table,
		index,
	).Scan(&count))
	return count > 0
}

func mysqlForeignKeyExists(t *testing.T, storage *provider_mysql.Storage, table, constraint string) bool {
	t.Helper()
	var count int
	require.NoError(t, storage.DB.QueryRowContext(
		context.Background(),
		"SELECT COUNT(*) FROM information_schema.referential_constraints WHERE constraint_schema = ? AND table_name = ? AND constraint_name = ?",
		Target.Database,
		table,
		constraint,
	).Scan(&count))
	return count > 0
}

func Schema(t *testing.T) {
	transfer := transferhelpers.MakeTransfer(transferhelpers.TransferID, &Source, &Target, TransferType)
	require.NoError(t, tasks.ActivateDelivery(context.TODO(), nil, coordinator.NewFakeClient(), *transfer, testmetrics.EmptyRegistry()))
	require.NoError(t, storagecomparison.CompareStorages(t, Source, Target, storagecomparison.NewCompareStorageParams()))
}
