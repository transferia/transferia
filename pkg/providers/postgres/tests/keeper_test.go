package tests

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	provider_postgres "github.com/transferia/transferia/pkg/providers/postgres"
	"github.com/transferia/transferia/pkg/providers/postgres/pgrecipe"
)

func TestKeeperReportsLostLock(t *testing.T) {
	ctx := context.Background()
	target := pgrecipe.RecipeTarget(pgrecipe.WithPrefix(""))
	storage, err := provider_postgres.NewStorage(target.ToStorageParams())
	require.NoError(t, err)
	defer storage.Close()
	keeper, err := provider_postgres.NewKeeper(storage.Conn, logger.Log, "keeper_renewal")
	require.NoError(t, err)
	defer execAll(t, storage.Conn, "DROP SCHEMA keeper_renewal CASCADE")
	defer keeper.Stop()

	lock, err := keeper.Lock("consumer")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var exists bool
		err := storage.Conn.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM keeper_renewal.__consumer_keeper WHERE consumer = 'consumer')").Scan(&exists)
		return err == nil && exists
	}, 5*time.Second, 50*time.Millisecond)
	_, err = storage.Conn.Exec(ctx, "UPDATE keeper_renewal.__consumer_keeper SET locked_by = 'another worker', locked_till = now() + interval '30 seconds' WHERE consumer = 'consumer'")
	require.NoError(t, err)

	select {
	case err := <-lock:
		require.ErrorIs(t, err, provider_postgres.ErrConsumerLocked)
	case <-time.After(5 * time.Second):
		t.Fatal("keeper did not report the lost lock")
	}
}
