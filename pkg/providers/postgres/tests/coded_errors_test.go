package tests

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/errors/coded"
	error_codes "github.com/transferia/transferia/pkg/errors/codes"
	"github.com/transferia/transferia/pkg/middlewares"
	provider_postgres "github.com/transferia/transferia/pkg/providers/postgres"
	"github.com/transferia/transferia/pkg/providers/postgres/pgrecipe"
	"github.com/transferia/transferia/pkg/sink_factory"
	_ "github.com/transferia/transferia/tests/helpers/registration/postgres"
)

func TestCodedErrors_DropTableWithDependencies(t *testing.T) {
	target := pgrecipe.RecipeTarget(pgrecipe.WithPrefix(""))
	time.Sleep(10 * time.Second)
	storage, err := provider_postgres.NewStorage(target.ToStorageParams())
	require.NoError(t, err)

	ctx := context.Background()

	// Создаем таблицу с зависимостями
	_, err = storage.Conn.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS parent_table (
			id SERIAL PRIMARY KEY,
			name VARCHAR(255)
		);
	`)
	require.NoError(t, err)

	// Создаем дочернюю таблицу с внешним ключом
	_, err = storage.Conn.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS child_table (
			id SERIAL PRIMARY KEY,
			parent_id INTEGER REFERENCES parent_table(id),
			description TEXT
		);
	`)
	require.NoError(t, err)
	//
	//// Создаем представление, которое зависит от таблицы
	//_, err = storage.Conn.Exec(ctx, `
	//	CREATE OR REPLACE VIEW parent_view AS
	//	SELECT * FROM parent_table;
	//`)
	//require.NoError(t, err)

	// Отправляем ChangeItem для выполнения cleanup
	changeItem := abstract.ChangeItem{
		Kind:   abstract.DropTableKind,
		Table:  "parent_table",
		Schema: "public",
	}
	transfer := &model.Transfer{
		Dst: target,
	}
	sink, err := sink_factory.ConstructBaseSink(
		transfer,
		&model.TransferOperation{},
		logger.Log,
		solomon.NewRegistry(solomon.NewRegistryOpts()),
		coordinator.NewFakeClient(),
		middlewares.Config{},
	)
	require.NoError(t, err)
	err = sink.Push([]abstract.ChangeItem{changeItem})
	require.Error(t, err)
	var codedErr coded.CodedError
	require.ErrorAs(t, err, &codedErr)
	require.Equal(t, error_codes.PostgresDropTableWithDependencies, codedErr.Code())
}

func TestCodedErrors_KeeperPermissionDenied(t *testing.T) {
	ctx := context.Background()
	target := pgrecipe.RecipeTarget(pgrecipe.WithPrefix(""))
	admin, err := provider_postgres.NewStorage(target.ToStorageParams())
	require.NoError(t, err)
	t.Cleanup(admin.Close)
	execAll(t, admin.Conn, "CREATE ROLE keeper_limited LOGIN PASSWORD 'keeper_limited'")
	t.Cleanup(func() { execAll(t, admin.Conn, "DROP ROLE keeper_limited") })
	target.User = "keeper_limited"
	target.Password = model.SecretString("keeper_limited")
	config, err := provider_postgres.MakeConnConfigFromStorage(logger.Log, target.ToStorageParams())
	require.NoError(t, err)
	conn, err := provider_postgres.NewPgConnPool(config, logger.Log)
	require.NoError(t, err)
	defer conn.Close()

	// A missing schema also requires CREATE on the database.
	keeper, err := provider_postgres.NewKeeper(conn, logger.Log, "keeper_permissions")
	require.Nil(t, keeper)
	requireCodedError(t, err, error_codes.PostgresKeeperPermissionDenied)
	execAll(t, admin.Conn, "CREATE SCHEMA keeper_permissions")
	t.Cleanup(func() { execAll(t, admin.Conn, "DROP SCHEMA keeper_permissions CASCADE") })
	execAll(t, admin.Conn, "GRANT USAGE ON SCHEMA keeper_permissions TO keeper_limited")

	keeper, err = provider_postgres.NewKeeper(conn, logger.Log, "keeper_permissions")
	require.Nil(t, keeper)
	requireCodedError(t, err, error_codes.PostgresKeeperPermissionDenied)
	require.Equal(t, coded.User, coded.GetResponsibility(error_codes.PostgresKeeperPermissionDenied))
	require.False(t, abstract.IsFatal(err))

	_, err = admin.Conn.Exec(ctx, "GRANT CREATE ON SCHEMA keeper_permissions TO keeper_limited")
	require.NoError(t, err)
	keeper, err = provider_postgres.NewKeeper(conn, logger.Log, "keeper_permissions")
	require.NoError(t, err)
	keeper.Stop()
}
