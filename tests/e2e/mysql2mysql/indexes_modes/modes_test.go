package indexes_modes

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/providers"
	provider_mysql "github.com/transferia/transferia/pkg/providers/mysql"
	"github.com/transferia/transferia/pkg/providers/mysql/mysqlrecipe"
	"github.com/transferia/transferia/pkg/worker/tasks"
	"github.com/transferia/transferia/tests/helpers/delivery"
	"github.com/transferia/transferia/tests/helpers/mysql"
	"github.com/transferia/transferia/tests/helpers/network"
	_ "github.com/transferia/transferia/tests/helpers/registration/mysql"
	"github.com/transferia/transferia/tests/helpers/testmetrics"
	transferhelpers "github.com/transferia/transferia/tests/helpers/transfer"
	transformerhelpers "github.com/transferia/transferia/tests/helpers/transformer"
)

var (
	TransferType = abstract.TransferTypeSnapshotOnly
	Source       = *mysql.RecipeMysqlSource()
	Target       = *mysql.RecipeMysqlTarget(mysqlrecipe.WithPrefix("TARGET_"))
)

func init() {
	transferhelpers.InitSrcDst(transferhelpers.TransferID, &Source, &Target, TransferType)
	Target.Cleanup = model.Drop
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
		t.Run("Index and foreign key modes", IndexAndForeignKeyModes)
	})
}

func TestSchemaCopyRespectsDataObjects(t *testing.T) {
	source, err := provider_mysql.NewStorage(Source.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	t.Cleanup(source.Close)
	for _, view := range []string{"v_schema_selected", "v_schema_excluded"} {
		t.Cleanup(func() {
			_, err := source.DB.Exec("DROP VIEW IF EXISTS " + view)
			require.NoError(t, err)
		})
		_, err := source.DB.Exec("CREATE OR REPLACE VIEW " + view + " AS SELECT id, val FROM t_before")
		require.NoError(t, err)
	}
	for _, beforeData := range []bool{false, true} {
		for _, tc := range []struct {
			name            string
			objects         *model.DataObjects
			existingOmitted bool
			includesAll     bool
		}{
			{name: "selected with missing omitted tables", objects: &model.DataObjects{IncludeObjects: []string{Source.Database + ".t_before"}}, existingOmitted: false, includesAll: false},
			{name: "selected with existing omitted tables", objects: &model.DataObjects{IncludeObjects: []string{Source.Database + ".t_before"}}, existingOmitted: true, includesAll: false},
			{name: "nil objects", objects: nil, existingOmitted: false, includesAll: true},
			{name: "empty objects", objects: &model.DataObjects{IncludeObjects: nil}, existingOmitted: false, includesAll: true},
		} {
			t.Run(fmt.Sprintf("before=%t/%s", beforeData, tc.name), func(t *testing.T) {
				src := Source
				src.IncludeTableRegex = []string{"^(t_before|v_schema_selected)$", "^fk_same_name_parent$", "^fk_same_name_child$"}
				src.ObjectTransferSettings.View = provider_mysql.MysqlObjectTransferStagePost
				if beforeData {
					src.ObjectTransferSettings.View = provider_mysql.MysqlObjectTransferStagePre
				}
				src.ObjectTransferSettings.IndexesAndForeignKeys = src.ObjectTransferSettings.View
				for _, table := range []string{"fk_same_name_child", "fk_same_name_parent", "t_before", "t_after"} {
					resetTargetTable(t, table)
				}
				target, err := provider_mysql.NewStorage(Target.ToStorageParams(), testmetrics.EmptyRegistry())
				require.NoError(t, err)
				t.Cleanup(target.Close)
				_, err = target.DB.Exec("DROP VIEW IF EXISTS v_schema_selected, v_schema_excluded")
				require.NoError(t, err)
				t.Cleanup(func() {
					_, err := target.DB.Exec("DROP VIEW IF EXISTS v_schema_selected, v_schema_excluded")
					require.NoError(t, err)
				})
				if tc.existingOmitted {
					for _, ddl := range []string{
						"CREATE TABLE fk_same_name_parent (id INT PRIMARY KEY)",
						"CREATE TABLE fk_same_name_child (id INT PRIMARY KEY, parent_id INT, payload INT)",
						"INSERT INTO fk_same_name_child VALUES (1, 1, 777)",
					} {
						_, err = target.DB.Exec(ddl)
						require.NoError(t, err)
					}
				}
				transfer := makeTransfer(&src, abstract.TransferTypeSnapshotAndIncrement)
				transfer.DataObjects = tc.objects
				cp := coordinator.NewFakeClient()
				require.NoError(t, tasks.ActivateDelivery(context.Background(), nil, cp, *transfer, testmetrics.EmptyRegistry()))
				requireIndex(t, "t_before", "idx_before", beforeData)
				requireIndex(t, "fk_same_name_child", "idx_payload", tc.includesAll && beforeData)
				var viewCount int
				require.NoError(t, target.DB.QueryRow("SELECT COUNT(*) FROM information_schema.views WHERE table_schema = ? AND table_name = 'v_schema_selected'", Target.Database).Scan(&viewCount))
				require.Equal(t, beforeData && tc.includesAll, viewCount == 1)

				// Deactivation must apply the same selection; omitted tables must not gain indexes or FKs.
				provider := provider_mysql.New(logger.Log, testmetrics.EmptyRegistry(), cp, transfer, new(model.TransferOperation))
				deactivator, ok := provider.(providers.Deactivator)
				require.True(t, ok)
				require.NoError(t, deactivator.Deactivate(context.Background(), new(model.TransferOperation)))
				requireIndex(t, "t_before", "idx_before", true)
				requireIndex(t, "fk_same_name_child", "idx_payload", tc.includesAll)
				requireIndex(t, "fk_same_name_child", "PRIMARY", tc.includesAll || tc.existingOmitted)
				require.Equal(t, tc.includesAll, targetForeignKeyCount(t, "fk_same_name_child", "fk_same_name") == 1)
				requireIndex(t, "t_after", "PRIMARY", false)
				// Both schema phases must apply DataObjects to views as well as tables.
				require.NoError(t, target.DB.QueryRow("SELECT COUNT(*) FROM information_schema.views WHERE table_schema = ? AND table_name = 'v_schema_selected'", Target.Database).Scan(&viewCount))
				require.Equal(t, tc.includesAll, viewCount == 1)
				if tc.includesAll {
					var total int
					require.NoError(t, target.DB.QueryRow("SELECT SUM(val) FROM v_schema_selected").Scan(&total))
					require.Equal(t, 30, total)
				}
				require.NoError(t, target.DB.QueryRow("SELECT COUNT(*) FROM information_schema.views WHERE table_schema = ? AND table_name = 'v_schema_excluded'", Target.Database).Scan(&viewCount))
				require.Zero(t, viewCount)
				if tc.existingOmitted {
					var payload int
					require.NoError(t, target.DB.QueryRow("SELECT payload FROM fk_same_name_child WHERE id=1").Scan(&payload))
					require.Equal(t, 777, payload)
				}
			})
		}
	}
}

func Existence(t *testing.T) {
	source, err := provider_mysql.NewStorage(Source.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	t.Cleanup(source.Close)
	target, err := provider_mysql.NewStorage(Target.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	t.Cleanup(target.Close)
}

func IndexAndForeignKeyModes(t *testing.T) {
	for _, mode := range []struct {
		name  string
		stage provider_mysql.MysqlObjectTransferStage
	}{
		{name: "BEFORE_DATA", stage: provider_mysql.MysqlObjectTransferStagePre},
		{name: "AFTER_DATA", stage: provider_mysql.MysqlObjectTransferStagePost},
		{name: "NEVER", stage: provider_mysql.MysqlObjectTransferStageNever},
	} {
		t.Run(mode.name+"_unique_auto_increment_without_primary_key", func(t *testing.T) {
			src := Source
			src.IncludeTableRegex = []string{"v3_segment"}
			src.ObjectTransferSettings.IndexesAndForeignKeys = mode.stage

			resetTargetTable(t, "v3_segment")
			storage, err := provider_mysql.NewStorage(Target.ToStorageParams(), testmetrics.EmptyRegistry())
			require.NoError(t, err)
			defer storage.Close()

			for _, phase := range []provider_mysql.MysqlSchemaPhase{
				provider_mysql.MysqlSchemaPhasePre,
				provider_mysql.MysqlSchemaPhasePost,
				provider_mysql.MysqlSchemaPhasePost,
			} {
				loadSchema(t, &src, phase)
				requireIndex(t, "v3_segment", "PRIMARY", false)
				requireIndex(t, "v3_segment", "v3_segment_U", true)
				requireIndex(t, "v3_segment", "default_flag", mode.stage == provider_mysql.MysqlObjectTransferStagePre || phase == provider_mysql.MysqlSchemaPhasePost && mode.stage == provider_mysql.MysqlObjectTransferStagePost)

				var nonUnique int
				require.NoError(t, storage.DB.QueryRow(
					"select non_unique from information_schema.statistics where table_schema = ? and table_name = ? and index_name = ?",
					Target.Database, "v3_segment", "v3_segment_U",
				).Scan(&nonUnique))
				require.Zero(t, nonUnique)

				result, err := storage.DB.Exec("insert into v3_segment (default_flag) values (0)")
				require.NoError(t, err)
				id, err := result.LastInsertId()
				require.NoError(t, err)
				require.Positive(t, id)
				_, err = storage.DB.Exec("insert into v3_segment (id, default_flag) values (?, 0)", id)
				require.Error(t, err)
				require.True(t, provider_mysql.IsErrorCode(err, 1062), "expected duplicate entry error, got: %v", err)
			}
		})
	}

	t.Run("BeforeData_indexes_are_created_in_pre_phase", func(t *testing.T) {
		src := Source
		src.IncludeTableRegex = []string{"t_before"}
		src.ObjectTransferSettings.IndexesAndForeignKeys = provider_mysql.MysqlObjectTransferStagePre

		resetTargetTable(t, "t_before")
		loadSchema(t, &src, provider_mysql.MysqlSchemaPhasePre)
		requireIndex(t, "t_before", "idx_before", true)
		requireIndex(t, "t_before", "PRIMARY", true)
	})

	t.Run("BeforeData_activate_creates_indexes", func(t *testing.T) {
		src := Source
		src.IncludeTableRegex = []string{"t_before"}
		src.ObjectTransferSettings.IndexesAndForeignKeys = provider_mysql.MysqlObjectTransferStagePre

		resetTargetTable(t, "t_before")
		activateDelivery(t, &src, abstract.TransferTypeSnapshotOnly)
		requireIndex(t, "t_before", "idx_before", true)
		requireIndex(t, "t_before", "PRIMARY", true)
	})

	t.Run("AfterData_indexes_are_created_only_in_post_phase", func(t *testing.T) {
		src := Source
		src.IncludeTableRegex = []string{"t_after"}
		src.ObjectTransferSettings.IndexesAndForeignKeys = provider_mysql.MysqlObjectTransferStagePost

		resetTargetTable(t, "t_after")
		loadSchema(t, &src, provider_mysql.MysqlSchemaPhasePre)
		requireIndex(t, "t_after", "idx_after", false)
		requireIndex(t, "t_after", "PRIMARY", true)

		loadSchema(t, &src, provider_mysql.MysqlSchemaPhasePost)
		requireIndex(t, "t_after", "idx_after", true)
		requireIndex(t, "t_after", "PRIMARY", true)
	})

	t.Run("AfterData_foreign_key_is_created_after_secondary_indexes", func(t *testing.T) {
		src := Source
		src.IncludeTableRegex = []string{"subscriber", "er_iap_appstore_transaction", "er_iap_appstore_subscription"}
		src.ObjectTransferSettings.IndexesAndForeignKeys = provider_mysql.MysqlObjectTransferStagePost

		resetTargetTable(t, "er_iap_appstore_subscription")
		resetTargetTable(t, "er_iap_appstore_transaction")
		resetTargetTable(t, "subscriber")

		loadSchema(t, &src, provider_mysql.MysqlSchemaPhasePre)
		requireIndex(t, "er_iap_appstore_transaction", "PRIMARY", true)
		requireIndex(t, "er_iap_appstore_transaction", "er_iap_appstore_transaction_FI_2", true)
		requireIndex(t, "er_iap_appstore_transaction", "er_iap_appstore_transaction_FI_1", false)
		requireIndex(t, "er_iap_appstore_subscription", "er_iap_appstore_transaction_FI_1", true)
		requireIndex(t, "er_iap_appstore_subscription", "er_iap_subscription_FI_1", false)
		require.Equal(t, 0, targetForeignKeyCount(t, "er_iap_appstore_subscription", "er_iap_appstore_subscription_FK_2"))

		loadSchema(t, &src, provider_mysql.MysqlSchemaPhasePost)
		requireIndex(t, "er_iap_appstore_transaction", "er_iap_appstore_transaction_FI_1", true)
		requireIndex(t, "er_iap_appstore_subscription", "er_iap_subscription_FI_1", true)
		require.Equal(t, 1, targetForeignKeyCount(t, "er_iap_appstore_subscription", "er_iap_appstore_subscription_FK_2"))
		loadSchema(t, &src, provider_mysql.MysqlSchemaPhasePost)
		require.Equal(t, 1, targetForeignKeyCount(t, "er_iap_appstore_subscription", "er_iap_appstore_subscription_FK_2"))

		storage, err := provider_mysql.NewStorage(Target.ToStorageParams(), testmetrics.EmptyRegistry())
		require.NoError(t, err)
		defer storage.Close()
		_, err = storage.DB.Exec("insert into subscriber (id) values (1)")
		require.NoError(t, err)
		_, err = storage.DB.Exec("insert into er_iap_appstore_transaction (transaction_id, subscriber_id) values (100, 1)")
		require.NoError(t, err)
		_, err = storage.DB.Exec("insert into er_iap_appstore_subscription (subscriber_id, transaction_id) values (1, 100)")
		require.NoError(t, err)
		_, err = storage.DB.Exec("insert into er_iap_appstore_subscription (subscriber_id, transaction_id) values (1, 200)")
		require.Error(t, err)
		require.True(t, provider_mysql.IsErrorCode(err, 1452), "expected foreign key violation, got: %v", err)
	})

	t.Run("Indexes_and_foreign_keys_are_configured_together", func(t *testing.T) {
		for _, testCase := range []struct {
			name    string
			enabled bool
			stage   provider_mysql.MysqlObjectTransferStage
		}{
			{name: "enabled", enabled: true, stage: provider_mysql.MysqlObjectTransferStagePre},
			{name: "disabled", enabled: false, stage: provider_mysql.MysqlObjectTransferStageNever},
		} {
			t.Run(testCase.name, func(t *testing.T) {
				src := Source
				src.IncludeTableRegex = []string{"fk_same_name_parent", "fk_same_name_child"}
				src.ObjectTransferSettings.IndexesAndForeignKeys = testCase.stage

				resetTargetTable(t, "fk_same_name_child")
				resetTargetTable(t, "fk_same_name_parent")
				loadSchema(t, &src, provider_mysql.MysqlSchemaPhasePre)

				requireIndex(t, "fk_same_name_child", "fk_same_name", testCase.enabled)
				requireIndex(t, "fk_same_name_child", "idx_payload", testCase.enabled)
				expectedForeignKeys := 0
				if testCase.enabled {
					expectedForeignKeys = 1
				}
				require.Equal(t, expectedForeignKeys, targetForeignKeyCount(t, "fk_same_name_child", "fk_same_name"))
			})
		}
	})

	t.Run("Never_indexes_are_not_created", func(t *testing.T) {
		src := Source
		src.IncludeTableRegex = []string{"t_never"}
		src.ObjectTransferSettings.IndexesAndForeignKeys = provider_mysql.MysqlObjectTransferStageNever

		resetTargetTable(t, "t_never")
		loadSchema(t, &src, provider_mysql.MysqlSchemaPhasePre)
		requireIndex(t, "t_never", "idx_never", false)

		loadSchema(t, &src, provider_mysql.MysqlSchemaPhasePost)
		requireIndex(t, "t_never", "idx_never", false)
		requireIndex(t, "t_never", "PRIMARY", true)
	})

	t.Run("Never_activate_does_not_create_indexes", func(t *testing.T) {
		src := Source
		src.IncludeTableRegex = []string{"t_never"}
		src.ObjectTransferSettings.IndexesAndForeignKeys = provider_mysql.MysqlObjectTransferStageNever

		resetTargetTable(t, "t_never")
		activateDelivery(t, &src, abstract.TransferTypeSnapshotOnly)
		requireIndex(t, "t_never", "idx_never", false)
		requireIndex(t, "t_never", "PRIMARY", true)
	})

	t.Run("Update_uses_pre_steps_only_for_added_tables", func(t *testing.T) {
		src := Source
		src.IncludeTableRegex = []string{"t_before", "t_after"}
		src.ObjectTransferSettings.IndexesAndForeignKeys = provider_mysql.MysqlObjectTransferStagePost

		resetTargetTable(t, "t_before")
		resetTargetTable(t, "t_after")
		transfer := makeTransfer(&src, abstract.TransferTypeSnapshotAndIncrement)
		provider := provider_mysql.New(logger.Log, testmetrics.EmptyRegistry(), coordinator.NewFakeClient(), transfer, new(model.TransferOperation))
		updater, ok := provider.(providers.Updater)
		require.True(t, ok)
		require.NoError(t, updater.Update(context.Background(), []abstract.TableDescription{{Schema: src.Database, Name: "t_after"}}))

		requireIndex(t, "t_after", "PRIMARY", true)
		requireIndex(t, "t_after", "idx_after", false)
		requireIndex(t, "t_before", "PRIMARY", false)
	})

	t.Run("AfterData_snapshot_only_activate_restores_indexes_and_post_triggers", func(t *testing.T) {
		src := Source
		src.IncludeTableRegex = []string{"t_trigger"}
		src.ObjectTransferSettings.IndexesAndForeignKeys = provider_mysql.MysqlObjectTransferStagePost
		src.ObjectTransferSettings.Trigger = provider_mysql.MysqlObjectTransferStagePost

		resetTargetTable(t, "t_trigger")
		activateDelivery(t, &src, abstract.TransferTypeSnapshotOnly)
		requireIndex(t, "t_trigger", "idx_trigger_val", true)
		require.Equal(t, 1, targetTriggerCount(t, "tr_t_trigger_after_insert"))
	})

	t.Run("AfterData_snapshot_and_increment_activate_defers_post_objects", func(t *testing.T) {
		src := Source
		src.IncludeTableRegex = []string{"t_trigger"}
		src.ObjectTransferSettings.IndexesAndForeignKeys = provider_mysql.MysqlObjectTransferStagePost
		src.ObjectTransferSettings.Trigger = provider_mysql.MysqlObjectTransferStagePost

		resetTargetTable(t, "t_trigger")
		transfer := makeTransfer(&src, abstract.TransferTypeSnapshotAndIncrement)
		cp := coordinator.NewFakeClient()
		require.NoError(t, tasks.ActivateDelivery(context.Background(), nil, cp, *transfer, testmetrics.EmptyRegistry()))
		requireIndex(t, "t_trigger", "idx_trigger_val", false)
		require.Equal(t, 0, targetTriggerCount(t, "tr_t_trigger_after_insert"))

		provider := provider_mysql.New(logger.Log, testmetrics.EmptyRegistry(), cp, transfer, new(model.TransferOperation))
		deactivator, ok := provider.(providers.Deactivator)
		require.True(t, ok)
		require.NoError(t, deactivator.Deactivate(context.Background(), new(model.TransferOperation)))
		requireIndex(t, "t_trigger", "idx_trigger_val", true)
		require.Equal(t, 1, targetTriggerCount(t, "tr_t_trigger_after_insert"))
	})

	t.Run("AfterSnapshot_trigger_with_indexes_after_data", func(t *testing.T) {
		src := Source
		src.IncludeTableRegex = []string{"t_trigger"}
		src.ObjectTransferSettings.Trigger = provider_mysql.MysqlObjectTransferStageAfterSnapshot
		src.ObjectTransferSettings.IndexesAndForeignKeys = provider_mysql.MysqlObjectTransferStagePost

		resetTargetTable(t, "t_trigger")
		activateDelivery(t, &src, abstract.TransferTypeSnapshotAndIncrement)
		require.Equal(t, 1, targetTriggerCount(t, "tr_t_trigger_after_insert"))
		requireIndex(t, "t_trigger", "idx_trigger_val", false)
	})

	t.Run("Cleanup_drop_is_safe_for_foreign_keys", func(t *testing.T) {
		src := Source
		src.IncludeTableRegex = []string{"fk_same_name_parent", "fk_same_name_child"}
		src.ObjectTransferSettings.IndexesAndForeignKeys = provider_mysql.MysqlObjectTransferStagePre

		resetTargetTable(t, "fk_same_name_child")
		resetTargetTable(t, "fk_same_name_parent")
		activateDelivery(t, &src, abstract.TransferTypeSnapshotOnly)
		activateDelivery(t, &src, abstract.TransferTypeSnapshotOnly)
		require.Equal(t, 1, targetForeignKeyCount(t, "fk_same_name_child", "fk_same_name"))
	})
}

func makeTransfer(src *provider_mysql.MysqlSource, transferType abstract.TransferType) *model.Transfer {
	return transferhelpers.MakeTransfer(transferhelpers.TransferID, src, &Target, transferType)
}

func loadSchema(t *testing.T, src *provider_mysql.MysqlSource, phase provider_mysql.MysqlSchemaPhase) {
	t.Helper()
	require.NoError(t, provider_mysql.LoadMysqlSchema(
		makeTransfer(src, TransferType), new(model.TransferOperation), testmetrics.EmptyRegistry(), phase,
	))
}

func activateDelivery(t *testing.T, src *provider_mysql.MysqlSource, transferType abstract.TransferType) {
	t.Helper()
	transfer := makeTransfer(src, transferType)
	require.NoError(t, tasks.ActivateDelivery(context.Background(), nil, coordinator.NewFakeClient(), *transfer, testmetrics.EmptyRegistry()))
}

func targetIndexCount(t *testing.T, table, index string) int {
	t.Helper()
	storage, err := provider_mysql.NewStorage(Target.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	defer storage.Close()

	var count int
	require.NoError(t, storage.DB.QueryRow(
		"select count(*) from information_schema.statistics where table_schema = ? and table_name = ? and index_name = ?",
		Target.Database, table, index,
	).Scan(&count))
	return count
}

func targetTriggerCount(t *testing.T, trigger string) int {
	t.Helper()
	storage, err := provider_mysql.NewStorage(Target.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	defer storage.Close()

	var count int
	require.NoError(t, storage.DB.QueryRow(
		"select count(*) from information_schema.triggers where trigger_schema = ? and trigger_name = ?",
		Target.Database, trigger,
	).Scan(&count))
	return count
}

func targetForeignKeyCount(t *testing.T, table, constraint string) int {
	t.Helper()
	storage, err := provider_mysql.NewStorage(Target.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	defer storage.Close()

	var count int
	require.NoError(t, storage.DB.QueryRow(
		"select count(*) from information_schema.referential_constraints where constraint_schema = ? and table_name = ? and constraint_name = ?",
		Target.Database, table, constraint,
	).Scan(&count))
	return count
}

func resetTargetTable(t *testing.T, table string) {
	t.Helper()
	storage, err := provider_mysql.NewStorage(Target.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	defer storage.Close()

	_, err = storage.DB.Exec(fmt.Sprintf("drop table if exists `%s`.`%s`", Target.Database, table))
	require.NoError(t, err)
}

func requireIndex(t *testing.T, table, index string, expected bool) {
	t.Helper()
	if expected {
		require.Equal(t, 1, targetIndexCount(t, table, index), "index %s must exist on target table %s", index, table)
	} else {
		require.Equal(t, 0, targetIndexCount(t, table, index), "index %s must not exist on target table %s", index, table)
	}
}

func TestAfterSnapshotReplication(t *testing.T) {
	src := Source
	src.ObjectTransferSettings.IndexesAndForeignKeys = provider_mysql.MysqlObjectTransferStageAfterSnapshot
	src.IncludeTableRegex = []string{"fk_same_name_parent", "fk_same_name_child"}
	resetTargetTable(t, "fk_same_name_child")
	resetTargetTable(t, "fk_same_name_parent")
	source, err := provider_mysql.NewStorage(src.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	defer source.Close()
	target, err := provider_mysql.NewStorage(Target.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	defer target.Close()
	// The seed guarantees a snapshot row on which to make a concurrent source write.
	_, err = source.DB.Exec("INSERT INTO fk_same_name_parent VALUES (730)")
	require.NoError(t, err)
	defer func() {
		_, err := source.DB.Exec("DELETE FROM fk_same_name_parent WHERE id IN (730,731)")
		require.NoError(t, err)
	}()
	src.ConsistentSnapshot = true
	transfer := makeTransfer(&src, abstract.TransferTypeSnapshotAndIncrement)
	var insertOnce sync.Once
	var insertErr error
	transformerhelpers.AddTransformer(t, transfer, transformerhelpers.NewSimpleTransformer(t,
		func(_ *testing.T, items []abstract.ChangeItem) abstract.TransformerResult {
			for _, item := range items {
				if item.IsRowEvent() && item.Table == "fk_same_name_parent" {
					insertOnce.Do(func() { _, insertErr = source.DB.Exec("INSERT INTO fk_same_name_parent VALUES (731)") })
					if insertErr != nil {
						return abstract.TransformerResult{Errors: []abstract.TransformerError{{Input: item, Error: insertErr}}}
					}
				}
			}
			return abstract.TransformerResult{Transformed: items}
		}, func(table abstract.TableID, _ abstract.TableColumns) bool { return table.Name == "fk_same_name_parent" }))
	worker := delivery.ActivateWithoutStart(t, transfer)
	defer worker.Close(t)
	requireIndex(t, "fk_same_name_child", "idx_payload", true)
	require.Equal(t, 1, targetForeignKeyCount(t, "fk_same_name_child", "fk_same_name"))
	var count int
	require.NoError(t, source.DB.QueryRow("SELECT COUNT(*) FROM fk_same_name_parent WHERE id=731").Scan(&count))
	require.Equal(t, 1, count)
	require.NoError(t, target.DB.QueryRow("SELECT COUNT(*) FROM fk_same_name_parent WHERE id=731").Scan(&count))
	require.Zero(t, count)
	worker.Restart(t, transfer)
	require.Eventually(t, func() bool {
		var id int
		return target.DB.QueryRow("SELECT id FROM fk_same_name_parent WHERE id=731").Scan(&id) == nil && id == 731
	}, time.Minute, 100*time.Millisecond)
	// A dropped secondary index makes an unintended second schema copy observable.
	_, err = target.DB.Exec("ALTER TABLE fk_same_name_child DROP INDEX idx_payload")
	require.NoError(t, err)
	delivery.Deactivate(t, transfer, worker)
	requireIndex(t, "fk_same_name_child", "idx_payload", false)
}

func TestManualUploadCreatesBaseTable(t *testing.T) {
	src := Source
	src.ObjectTransferSettings.IndexesAndForeignKeys = provider_mysql.MysqlObjectTransferStageAfterSnapshot
	src.IncludeTableRegex = []string{"t_before"}
	resetTargetTable(t, "t_before")
	transfer := makeTransfer(&src, abstract.TransferTypeSnapshotAndIncrement)
	table := abstract.TableDescriptionFromID(abstract.TableID{Namespace: src.Database, Name: "t_before"})
	spec := tasks.UploadSpec{Tables: []abstract.TableDescription{table}}
	require.NoError(t, tasks.Upload(context.Background(), coordinator.NewFakeClient(), *transfer, nil, spec, testmetrics.EmptyRegistry()))
	requireIndex(t, "t_before", "PRIMARY", true)
	requireIndex(t, "t_before", "idx_before", false)
}

var _ coordinator.Coordinator = (*activationStatusRecorder)(nil)

type activationStatusRecorder struct {
	coordinator.Coordinator
	statuses []model.TransferStatus
}

func (r *activationStatusRecorder) SetStatus(id string, status model.TransferStatus) error {
	r.statuses = append(r.statuses, status)
	return r.Coordinator.SetStatus(id, status)
}

func TestAfterSnapshotRetry(t *testing.T) {
	src := Source
	src.ObjectTransferSettings.IndexesAndForeignKeys = provider_mysql.MysqlObjectTransferStageAfterSnapshot
	src.IncludeTableRegex = []string{"fk_same_name_parent", "fk_same_name_child"}
	resetTargetTable(t, "fk_same_name_child")
	resetTargetTable(t, "fk_same_name_parent")
	loadSchema(t, &src, provider_mysql.MysqlSchemaPhasePre)
	target, err := provider_mysql.NewStorage(Target.ToStorageParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	defer target.Close()

	// Simulate a partially applied schema with an incompatible target definition.
	_, err = target.DB.Exec("ALTER TABLE fk_same_name_child ADD INDEX fk_same_name (parent_id), MODIFY COLUMN payload TEXT NOT NULL")
	require.NoError(t, err)
	dst := Target
	dst.Cleanup = model.DisabledCleanup
	transfer := transferhelpers.MakeTransfer(transferhelpers.TransferID, &src, &dst, abstract.TransferTypeSnapshotAndIncrement)
	task := new(model.TransferOperation)
	cp := &activationStatusRecorder{Coordinator: coordinator.NewFakeClient()}
	err = tasks.ActivateDelivery(context.Background(), task, cp, *transfer, testmetrics.EmptyRegistry())
	require.ErrorContains(t, err, "finalize snapshot schema")
	require.NotContains(t, cp.statuses, model.Running)
	require.Equal(t, 0, targetForeignKeyCount(t, "fk_same_name_child", "fk_same_name"))

	_, err = target.DB.Exec("ALTER TABLE fk_same_name_child MODIFY COLUMN payload INT NOT NULL")
	require.NoError(t, err)
	for range 2 {
		require.NoError(t, provider_mysql.LoadMysqlSchema(transfer, task, testmetrics.EmptyRegistry(), provider_mysql.MysqlSchemaPhaseAfterSnapshot))
		requireIndex(t, "fk_same_name_child", "idx_payload", true)
		require.Equal(t, 1, targetForeignKeyCount(t, "fk_same_name_child", "fk_same_name"))
	}
	activateDelivery(t, &src, abstract.TransferTypeSnapshotOnly)
	requireIndex(t, "fk_same_name_child", "idx_payload", true)
	require.Equal(t, 1, targetForeignKeyCount(t, "fk_same_name_child", "fk_same_name"))
}
