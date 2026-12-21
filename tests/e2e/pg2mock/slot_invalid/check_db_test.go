package main

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgproto3/v2"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/errors/coded"
	"github.com/transferia/transferia/pkg/errors/codes"
	provider_postgres "github.com/transferia/transferia/pkg/providers/postgres"
	"github.com/transferia/transferia/pkg/providers/postgres/pgrecipe"
	"github.com/transferia/transferia/tests/helpers/delivery"
	mocksink "github.com/transferia/transferia/tests/helpers/mock_sink"
	"github.com/transferia/transferia/tests/helpers/network"
	proxy "github.com/transferia/transferia/tests/helpers/proxies/pg_proxy"
	_ "github.com/transferia/transferia/tests/helpers/registration/postgres"
	transferhelpers "github.com/transferia/transferia/tests/helpers/transfer"
)

func TestPollingFailsOnSlotInvalidation(t *testing.T) {
	t.Setenv("YC", "1") // avoid trying to talk to production control plane

	source := pgrecipe.RecipeSource(
		pgrecipe.WithInitDir("init_source"),
		pgrecipe.WithEdit(func(pg *provider_postgres.PgSource) {
			pg.DBTables = []string{"public.__test1"}
			pg.UsePolling = true
		}),
	)

	originalPort := source.Port
	listenPort := originalPort + 1
	listenAddr := net.JoinHostPort(source.Hosts[0], strconv.Itoa(listenPort))
	postgresAddr := net.JoinHostPort(source.Hosts[0], strconv.Itoa(originalPort))

	slotProxy := proxy.NewProxy(listenAddr, postgresAddr)
	slotProxy.AddErrorHandler(
		"pg_logical_slot_peek_binary_changes",
		&pgproto3.ErrorResponse{
			Severity: "ERROR",
			Code:     "55000",
			Message:  "replication slot invalidated by test proxy",
		},
	)
	slotProxy.Start()
	waitForProxy(t, listenAddr)

	defer func() {
		require.NoError(
			t,
			network.CheckConnections(
				network.LabeledPort{Label: "PG source proxy", Port: listenPort},
			),
		)
	}()
	defer slotProxy.Close()

	source.Port = listenPort

	transfer := transferhelpers.MakeTransfer(
		transferhelpers.GenerateTransferID(t.Name()),
		source,
		&model.MockDestination{
			SinkerFactory: func() abstract.Sinker {
				return mocksink.NewMockSink(
					func([]abstract.ChangeItem) error { return nil },
				)
			},
			Cleanup: model.DisabledCleanup,
		},
		abstract.TransferTypeIncrementOnly,
	)

	fatalErrCh := make(chan error, 1)

	worker := delivery.Activate(t, transfer, func(err error) {
		fatalErrCh <- err
	})
	defer func() {
		require.NoError(t, worker.CloseWithErr())
	}()

	select {
	case err := <-fatalErrCh:
		require.Error(t, err)
		require.True(t, abstract.IsFatal(err))
		require.Contains(t, err.Error(), "55000")
	case <-time.After(30 * time.Second):
		t.Fatal("timeout waiting for fatal polling error")
	}
}

func TestPollingMissingTableSchema(t *testing.T) {
	t.Setenv("YC", "1")
	source := pgrecipe.RecipeSource(pgrecipe.WithInitDir("init_source"), pgrecipe.WithEdit(func(pg *provider_postgres.PgSource) {
		pg.UsePolling = true
		pg.IgnoreUnknownTables = false
	}))
	storage, err := provider_postgres.NewStorage(source.ToStorageParams(nil))
	require.NoError(t, err)
	defer storage.Close()
	ctx := context.Background()
	_, err = storage.Conn.Exec(ctx, "CREATE TABLE public.schema_test (id integer PRIMARY KEY)")
	require.NoError(t, err)
	defer func() {
		_, err := storage.Conn.Exec(ctx, "DROP TABLE IF EXISTS public.schema_test, public.schema_test_renamed")
		require.NoError(t, err)
	}()
	inserted := make(chan struct{}, 1)
	sink := mocksink.NewMockSink(func(items []abstract.ChangeItem) error {
		for _, item := range items {
			if item.Table == "schema_test" && item.Kind == abstract.InsertKind {
				select {
				case inserted <- struct{}{}:
				default:
				}
			}
		}
		return nil
	})
	transfer := transferhelpers.MakeTransfer(transferhelpers.GenerateTransferID(t.Name()), source, &model.MockDestination{
		SinkerFactory: func() abstract.Sinker { return sink },
		Cleanup:       model.DisabledCleanup,
	}, abstract.TransferTypeIncrementOnly)
	fatalErrCh := make(chan error, 1)
	worker := delivery.Activate(t, transfer, func(err error) { fatalErrCh <- err })
	defer func() { require.NoError(t, worker.CloseWithErr()) }()
	_, err = storage.Conn.Exec(ctx, "INSERT INTO public.schema_test VALUES (1)")
	require.NoError(t, err)
	select {
	case <-inserted:
	case err := <-fatalErrCh:
		t.Fatalf("replication failed before the schema changed: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("timeout waiting for the first replicated row")
	}
	// DELETE does not reload the table schema, so the renamed table reaches the missing-schema branch.
	_, err = storage.Conn.Exec(ctx, "ALTER TABLE public.schema_test RENAME TO schema_test_renamed")
	require.NoError(t, err)
	_, err = storage.Conn.Exec(ctx, "DELETE FROM public.schema_test_renamed WHERE id = 1")
	require.NoError(t, err)
	select {
	case err := <-fatalErrCh:
		require.True(t, abstract.IsFatal(err))
		require.True(t, codes.PostgresTableSchemaUnavailable.Contains(err), "%v", err)
		description, ok := coded.GetShortDescription(codes.PostgresTableSchemaUnavailable)
		require.True(t, ok)
		require.Contains(t, description, "службу поддержки")
		require.NotContains(t, description, "активируйте")
	case <-time.After(30 * time.Second):
		t.Fatal("timeout waiting for the missing schema error")
	}
}

func waitForProxy(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("proxy %s is not ready", addr)
}
