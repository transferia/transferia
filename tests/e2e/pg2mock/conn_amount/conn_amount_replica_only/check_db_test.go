package main

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgconn"
	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	provider_postgres "github.com/transferia/transferia/pkg/providers/postgres"
	"github.com/transferia/transferia/pkg/providers/postgres/pgrecipe"
	"github.com/transferia/transferia/tests/helpers/delivery"
	mocksink "github.com/transferia/transferia/tests/helpers/mock_sink"
	"github.com/transferia/transferia/tests/helpers/network"
	_ "github.com/transferia/transferia/tests/helpers/registration/postgres"
	"github.com/transferia/transferia/tests/helpers/storage"
	"github.com/transferia/transferia/tests/helpers/testenv"
	"github.com/transferia/transferia/tests/helpers/transfer"
)

func limitedSource(user string) *provider_postgres.PgSource {
	return pgrecipe.RecipeSource(
		pgrecipe.WithPrefix(""),
		pgrecipe.WithInitDir("init_source"),
		pgrecipe.WithEdit(func(pg *provider_postgres.PgSource) {
			pg.User = user
			pg.Password = "aA_12345"
		}),
	)
}

func TestPoolWithOneFreeConnection(t *testing.T) {
	cfg, err := pgxpool.ParseConfig("")
	require.NoError(t, err)
	cfg.ConnConfig, err = provider_postgres.MakeConnConfigFromSrc(logger.Log, limitedSource("pool_test"))
	require.NoError(t, err)

	// PostgreSQL may still count the closed probe when the pool first connects.
	var attempts atomic.Int32
	cfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
		if attempts.Add(1) == 1 {
			return &pgconn.PgError{Severity: "FATAL", Code: "53300"}
		}
		return nil
	}
	pool, err := provider_postgres.NewPgConnPoolConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.NoError(t, pool.Ping(t.Context()))
}

func TestConnLimitReplication(t *testing.T) {
	source := limitedSource("conn_test")

	defer require.NoError(t, network.CheckConnections(
		network.LabeledPort{Label: "PG source", Port: source.Port},
	))

	tableRowCounts := make(map[string]int)
	rwMutex := sync.RWMutex{}
	pushCallback := func(items []abstract.ChangeItem) error {
		for _, changeItem := range items {
			if changeItem.IsRowEvent() {
				rwMutex.Lock()
				tableRowCounts[changeItem.Table]++
				rwMutex.Unlock()
			}
		}
		return nil
	}
	sinker := mocksink.NewMockSink(pushCallback)
	target := model.MockDestination{
		SinkerFactory: func() abstract.Sinker { return sinker },
		Cleanup:       model.DisabledCleanup,
	}
	transfer := transferhelpers.MakeTransfer("fake", source, &target, abstract.TransferTypeIncrementOnly)
	transfer.Runtime = &abstract.LocalRuntime{ShardingUpload: abstract.ShardUploadParams{JobCount: 1, ProcessCount: 4}}
	worker := delivery.Activate(t, transfer)
	defer worker.Close(t)
	ctx := context.Background()

	writerString := fmt.Sprintf(
		"host=localhost port=%d dbname=%s user=writer password=aA_12345",
		testenv.GetIntFromEnv("PG_LOCAL_PORT"),
		os.Getenv("PG_LOCAL_DATABASE"),
	)
	srcConn, err := pgx.Connect(ctx, writerString)
	require.NoError(t, err)
	defer srcConn.Close(ctx)

	counter := 0
	start := time.Now()
	ticker := time.NewTicker(time.Millisecond * 100)
	for tickTime := range ticker.C {
		if tickTime.Sub(start) > time.Second*30 {
			ticker.Stop()
			break
		}
		_, err = srcConn.Exec(ctx, `INSERT INTO public.test1 (value) VALUES (12345678);`) //nolint
		require.NoError(t, err)
		counter++
	}
	err = storage.WaitCond(time.Second*30, func() bool {
		rwMutex.RLock()
		res := tableRowCounts["test1"] == counter
		rwMutex.RUnlock()
		return res
	})
	require.NoError(t, err)
	require.Equal(t, counter, tableRowCounts["test1"])
}
