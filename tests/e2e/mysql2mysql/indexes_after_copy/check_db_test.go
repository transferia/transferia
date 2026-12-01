package indexes_after_copy

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/providers"
	provider_mysql "github.com/transferia/transferia/pkg/providers/mysql"
	"github.com/transferia/transferia/pkg/providers/mysql/mysqlrecipe"
	"github.com/transferia/transferia/pkg/util"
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
	transferhelpers.InitSrcDst(transferhelpers.TransferID, &Source, &Target, TransferType)
	Target.Cleanup = model.Drop
	Source.PreSteps.IndexesAndForeignKeys = util.FalsePtr()
	Source.PostSteps.IndexesAndForeignKeys = util.TruePtr()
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
		t.Run("Lifecycle ordering", LifecycleOrdering)
		t.Run("Snapshot", Snapshot)
	})
}

func LifecycleOrdering(t *testing.T) {
	storage, err := provider_mysql.NewStorage(Target.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	defer storage.Close()
	_, err = storage.DB.Exec("drop table if exists orders")
	require.NoError(t, err)

	transfer := transferhelpers.MakeTransfer(transferhelpers.TransferID, &Source, &Target, TransferType)
	provider := provider_mysql.New(logger.Log, testmetrics.EmptyRegistry(), coordinator.NewFakeClient(), transfer, new(model.TransferOperation))
	activator, ok := provider.(providers.Activator)
	require.True(t, ok)
	callbacks := providers.NopActivateCallback
	callbacks.Upload = func(_ abstract.TableMap) error {
		require.Equal(t, 0, targetIndexCount(t, "idx_user_id", "idx_created_at"))
		require.Equal(t, 1, targetIndexCount(t, "uq_order_no"))
		return nil
	}

	require.NoError(t, activator.Activate(context.Background(), new(model.TransferOperation), abstract.TableMap{}, callbacks))
	require.Equal(t, 3, targetIndexCount(t, "idx_user_id", "idx_created_at", "uq_order_no"))
}

func Existence(t *testing.T) {
	source, err := provider_mysql.NewStorage(Source.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	t.Cleanup(source.Close)
	target, err := provider_mysql.NewStorage(Target.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	t.Cleanup(target.Close)
}

func Snapshot(t *testing.T) {
	transfer := transferhelpers.MakeTransfer(transferhelpers.TransferID, &Source, &Target, TransferType)
	require.NoError(t, tasks.ActivateDelivery(context.Background(), nil, coordinator.NewFakeClient(), *transfer, testmetrics.EmptyRegistry()))
	require.NoError(t, storagecomparison.CompareStorages(t, Source, Target, storagecomparison.NewCompareStorageParams()))
	require.Equal(t, 3, targetIndexCount(t, "idx_user_id", "idx_created_at", "uq_order_no"))
}

func targetIndexCount(t *testing.T, indexNames ...string) int {
	t.Helper()
	storage, err := provider_mysql.NewStorage(Target.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	defer storage.Close()

	query := "select count(*) from information_schema.statistics where table_schema = ? and table_name = 'orders' and index_name in ("
	args := make([]any, 0, len(indexNames)+1)
	args = append(args, Target.Database)
	for i, indexName := range indexNames {
		if i > 0 {
			query += ","
		}
		query += "?"
		args = append(args, indexName)
	}
	query += ")"

	var count int
	require.NoError(t, storage.DB.QueryRow(query, args...).Scan(&count))
	return count
}
