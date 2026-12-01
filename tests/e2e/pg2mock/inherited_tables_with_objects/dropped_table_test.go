package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	provider_postgres "github.com/transferia/transferia/pkg/providers/postgres"
	"github.com/transferia/transferia/pkg/runtime/local"
	"github.com/transferia/transferia/pkg/worker/tasks"
	mocksink "github.com/transferia/transferia/tests/helpers/mock_sink"
	"github.com/transferia/transferia/tests/helpers/testmetrics"
	transferhelpers "github.com/transferia/transferia/tests/helpers/transfer"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	ya_zap "go.ytsaurus.tech/library/go/core/log/zap"
)

func TestReplicationKeepsSkippingChildAfterRecreation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	source := SourceCollapse
	source.SlotID = "testslot_dropped_inherited_table"
	source.DBTables = []string{"public.wal_drop_parent"}
	conn, err := provider_postgres.MakeConnPoolFromSrc(&source, logger.Log)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	t.Cleanup(func() {
		_, err := conn.Exec(context.Background(), `DROP TABLE IF EXISTS public.wal_drop_parent CASCADE`)
		require.NoError(t, err)
	})
	_, err = conn.Exec(ctx, `
		CREATE TABLE public.wal_drop_parent (id integer PRIMARY KEY, payload text NOT NULL);
		CREATE TABLE public.wal_drop_removed (PRIMARY KEY (id)) INHERITS (public.wal_drop_parent);
		CREATE TABLE public.wal_drop_retained (PRIMARY KEY (id)) INHERITS (public.wal_drop_parent);
	`)
	require.NoError(t, err)

	receivedRows := make(chan abstract.ChangeItem, 2)
	sink := mocksink.NewMockSink(func(items []abstract.ChangeItem) error {
		for _, item := range items {
			if !item.IsRowEvent() || item.IsSystemTable() {
				continue
			}
			select {
			case receivedRows <- item:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	transfer := transferhelpers.MakeTransfer(source.SlotID, &source, &model.MockDestination{
		SinkerFactory: func() abstract.Sinker { return sink },
		Cleanup:       model.DisabledCleanup,
	}, abstract.TransferTypeIncrementOnly)
	cp := coordinator.NewStatefulFakeClient()
	registry := testmetrics.EmptyRegistry()
	require.NoError(t, tasks.ActivateDelivery(ctx, nil, cp, *transfer, registry))
	t.Cleanup(func() {
		require.NoError(t, tasks.Deactivate(context.Background(), cp, *transfer, model.TransferOperation{}, registry))
	})
	logCore, observedLogs := observer.New(zap.DebugLevel)
	worker := local.NewLocalWorker(cp, transfer, registry, ya_zap.NewWithCore(logCore))
	t.Cleanup(func() { require.NoError(t, worker.Stop()) })

	// Commit the changes and the drop separately before starting the WAL reader.
	_, err = conn.Exec(ctx, `INSERT INTO public.wal_drop_removed VALUES (1, 'dropped'), (2, 'also dropped')`)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `DROP TABLE public.wal_drop_removed`)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `INSERT INTO public.wal_drop_retained VALUES (3, 'retained')`)
	require.NoError(t, err)

	var hasDroppedTableChangeInWAL bool
	err = conn.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM pg_logical_slot_peek_changes($1, NULL, NULL)
			WHERE data::jsonb @> '{"change":[{"kind":"insert","schema":"public","table":"wal_drop_removed"}]}'::jsonb
		)`, source.SlotID).Scan(&hasDroppedTableChangeInWAL)
	require.NoError(t, err)
	require.True(t, hasDroppedTableChangeInWAL, "the slot must still contain a change for the dropped table")

	workerResult := make(chan error, 1)
	go func() { workerResult <- worker.Run() }()
	requireReplicatedPayload := func(payload string) {
		t.Helper()
		select {
		case err := <-workerResult:
			t.Fatalf("replication stopped before delivering %q: %v", payload, err)
		case row := <-receivedRows:
			require.Equal(t, *abstract.NewTableID("public", "wal_drop_parent"), row.TableID())
			require.Equal(t, abstract.InsertKind, row.Kind)
			require.Contains(t, row.ColumnValues, payload)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %q", payload)
		}
	}
	requireReplicatedPayload("retained")

	_, err = conn.Exec(ctx, `
		CREATE TABLE public.wal_drop_removed (PRIMARY KEY (id)) INHERITS (public.wal_drop_parent);
		INSERT INTO public.wal_drop_removed VALUES (4, 'recreated');
		INSERT INTO public.wal_drop_retained VALUES (5, 'retained after recreation');
	`)
	require.NoError(t, err)
	requireReplicatedPayload("retained after recreation")

	parentLookupQueries := observedLogs.FilterMessage("Query").
		FilterField(zap.Any("args", []any{"public", "wal_drop_removed"})).
		Filter(func(entry observer.LoggedEntry) bool {
			query, _ := entry.ContextMap()["sql"].(string)
			return strings.Contains(query, "pg_catalog.pg_inherits")
		})
	require.Equal(t, 1, parentLookupQueries.Len(), "the dropped child should require only one metadata lookup across WAL batches")
}
