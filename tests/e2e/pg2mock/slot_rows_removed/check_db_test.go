package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/test/yatest"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/providers/postgres"
	"github.com/transferia/transferia/pkg/util"
	"github.com/transferia/transferia/tests/helpers/delivery"
	mocksink "github.com/transferia/transferia/tests/helpers/mock_sink"
	_ "github.com/transferia/transferia/tests/helpers/registration/postgres"
	transferhelpers "github.com/transferia/transferia/tests/helpers/transfer"
)

func TestReplicationResumesAfterRowsRemoved(t *testing.T) {
	t.Setenv("YC", "1")
	binDir := yatest.WorkPath("pgsql/bin")
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	dataRoot := t.TempDir()
	primaryDir := filepath.Join(dataRoot, "primary")
	standbyDir := filepath.Join(dataRoot, "standby")
	runPostgresCommand(t, ctx, binDir, "initdb", "-D", primaryDir, "-U", "postgres", "-A", "trust", "--no-locale", "--encoding=UTF8")
	config := "\nlisten_addresses = '127.0.0.1'\nunix_socket_directories = ''\nwal_level = logical\nautovacuum = off\nhot_standby_feedback = off\n"
	configFile, err := os.OpenFile(filepath.Join(primaryDir, "postgresql.conf"), os.O_APPEND|os.O_WRONLY, 0)
	require.NoError(t, err)
	_, writeErr := configFile.WriteString(config)
	require.NoError(t, configFile.Close())
	require.NoError(t, writeErr)

	primaryPort, err := util.GetFreePort()
	require.NoError(t, err)
	primary := startPostgres(t, ctx, binDir, primaryDir, primaryPort)
	_, err = primary.Exec(ctx, `CREATE EXTENSION pg_tm_aux;
CREATE TABLE events (id integer PRIMARY KEY, value text NOT NULL);
CREATE TABLE catalog_churn (old_name integer);`)
	require.NoError(t, err)
	runPostgresCommand(t, ctx, binDir, "pg_basebackup", "-h", "127.0.0.1", "-p", fmt.Sprint(primaryPort), "-U", "postgres", "-D", standbyDir, "-R", "-X", "stream", "-c", "fast")
	standbyPort, err := util.GetFreePort()
	require.NoError(t, err)
	standby := startPostgres(t, ctx, binDir, standbyDir, standbyPort)

	source := &postgres.PgSource{
		Hosts:    []string{"127.0.0.1"},
		Port:     primaryPort,
		Database: "postgres",
		User:     "postgres",
		DBTables: []string{"public.events"},
	}
	receivedEvents := make(chan abstract.ChangeItem, 8)
	target := &model.MockDestination{
		Cleanup: model.DisabledCleanup,
		SinkerFactory: func() abstract.Sinker {
			return mocksink.NewMockSink(func(items []abstract.ChangeItem) error {
				for _, item := range items {
					if item.Table == "events" && item.Kind == abstract.InsertKind {
						receivedEvents <- item
					}
				}
				return nil
			})
		},
	}
	transferID := transferhelpers.GenerateTransferID(t.Name())
	transfer := transferhelpers.MakeTransfer(transferID, source, target, abstract.TransferTypeIncrementOnly)
	standbySlotCreationErr := make(chan error, 1)
	go func() {
		_, err := standby.Exec(ctx, `SELECT pg_create_logical_replication_slot($1, 'wal2json')`, source.SlotID)
		standbySlotCreationErr <- err
	}()
	// A logical slot on an idle standby waits for a running-transactions snapshot from the primary.
	snapshotTicker := time.NewTicker(time.Second)
	defer snapshotTicker.Stop()
waitForStandbySlot:
	for {
		select {
		case err := <-standbySlotCreationErr:
			require.NoError(t, err)
			snapshotTicker.Stop()
			break waitForStandbySlot
		case <-snapshotTicker.C:
			_, err := primary.Exec(ctx, `SELECT pg_log_standby_snapshot()`)
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatalf("waiting for logical slot on standby: %v", ctx.Err())
		}
	}

	// The primary slot starts after the catalog change, so it does not retain the old tuple for the standby slot.
	_, err = primary.Exec(ctx, `ALTER TABLE catalog_churn RENAME COLUMN old_name TO new_name`)
	require.NoError(t, err)
	fatalErrors := make(chan error, 2)
	transferCoordinator := delivery.NewFakeCPErrRepl(func(err error) { fatalErrors <- err })
	worker, err := delivery.ActivateWithCP(transfer, transferCoordinator, true)
	require.NoError(t, err)
	defer worker.Close(t)
	for id := 1; id <= 3; id++ {
		_, err = primary.Exec(ctx, `INSERT INTO events VALUES ($1, 'before failover')`, id)
		require.NoError(t, err)
		waitForEvent(t, ctx, receivedEvents, fatalErrors, id, "before failover")
	}
	worker.Close(t)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var active bool
		require.NoError(c, primary.QueryRow(ctx, `SELECT active FROM pg_replication_slots WHERE slot_name = $1`, source.SlotID).Scan(&active))
		require.False(c, active)
	}, 30*time.Second, 200*time.Millisecond)
	_, err = primary.Exec(ctx, `INSERT INTO events VALUES (4, 'pending at failover')`)
	require.NoError(t, err)

	_, err = primary.Exec(ctx, `VACUUM pg_catalog.pg_attribute`)
	require.NoError(t, err)
	var primaryFlushLSN string
	require.NoError(t, primary.QueryRow(ctx, `SELECT pg_current_wal_flush_lsn()::text`).Scan(&primaryFlushLSN))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var invalidationReason string
		var replayedThroughFlushLSN bool
		err := standby.QueryRow(ctx, `SELECT COALESCE(invalidation_reason, ''),
			COALESCE(pg_last_wal_replay_lsn() >= $2::text::pg_lsn, false)
			FROM pg_replication_slots WHERE slot_name = $1`, source.SlotID, primaryFlushLSN).Scan(&invalidationReason, &replayedThroughFlushLSN)
		require.NoError(c, err)
		require.Equal(c, "rows_removed", invalidationReason)
		require.True(c, replayedThroughFlushLSN)
	}, 30*time.Second, 200*time.Millisecond)
	var promoted bool
	require.NoError(t, standby.QueryRow(ctx, `SELECT pg_promote(true, 30)`).Scan(&promoted))
	require.True(t, promoted)
	// A slot created at the current LSN after restart would skip this event.
	_, err = standby.Exec(ctx, `INSERT INTO events VALUES (5, 'after failover')`)
	require.NoError(t, err)

	promotedSource := *source
	promotedSource.Port = standbyPort
	promotedTransfer := transferhelpers.MakeTransfer(transferID, &promotedSource, target, abstract.TransferTypeIncrementOnly)
	tracker := postgres.NewTracker(transferID, transferCoordinator)
	checkpoint, err := tracker.GetLsn()
	require.NoError(t, err)
	require.NotNil(t, checkpoint)
	require.NotEmpty(t, checkpoint.CommittedLsn)
	require.NoError(t, tracker.RemoveLsn())
	worker.Restart(t, promotedTransfer)
	select {
	case err := <-fatalErrors:
		require.ErrorContains(t, err, "no saved restart_lsn")
	case <-ctx.Done():
		t.Fatalf("waiting for rejection of recovery without restart_lsn: %v", ctx.Err())
	}
	var invalidationReason string
	require.NoError(t, standby.QueryRow(ctx, `SELECT invalidation_reason FROM pg_replication_slots WHERE slot_name = $1`, source.SlotID).Scan(&invalidationReason))
	require.Equal(t, "rows_removed", invalidationReason)
	require.NoError(t, tracker.StoreLsn(checkpoint.SlotID, checkpoint.CommittedLsn))
	slotPIDQuery := `SELECT s.active_pid FROM pg_replication_slots s
JOIN pg_stat_activity a ON a.pid = s.active_pid
WHERE s.slot_name = $1 AND s.invalidation_reason IS NULL AND a.backend_type = 'walsender'`
	worker.Restart(t, promotedTransfer)
	var replicationPID int
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.NoError(c, standby.QueryRow(ctx, slotPIDQuery, source.SlotID).Scan(&replicationPID))
	}, 30*time.Second, 20*time.Millisecond)
	waitForEvent(t, ctx, receivedEvents, fatalErrors, 4, "pending at failover")
	waitForEvent(t, ctx, receivedEvents, fatalErrors, 5, "after failover")
	require.Never(t, func() bool {
		var currentPID int
		err := standby.QueryRow(ctx, slotPIDQuery, source.SlotID).Scan(&currentPID)
		return err != nil || currentPID != replicationPID
	}, 5*time.Second, 100*time.Millisecond, "replication connection must survive keeper renewals")
	_, err = standby.Exec(ctx, `INSERT INTO events VALUES (6, 'after keeper renewal')`)
	require.NoError(t, err)
	waitForEvent(t, ctx, receivedEvents, fatalErrors, 6, "after keeper renewal")
}

func waitForEvent(t *testing.T, ctx context.Context, receivedEvents <-chan abstract.ChangeItem, fatalErrors <-chan error, id int, value string) {
	t.Helper()
	for {
		select {
		case item := <-receivedEvents:
			row := item.AsMap()
			if !assert.ObjectsAreEqualValues(id, row["id"]) {
				continue
			}
			require.Equal(t, value, row["value"])
			return
		case err := <-fatalErrors:
			t.Fatalf("replication failed before delivering event %d (%s): %v", id, value, err)
		case <-ctx.Done():
			t.Fatalf("waiting for event %d (%s): %v", id, value, ctx.Err())
		}
	}
}

func startPostgres(t *testing.T, ctx context.Context, binDir, dataDir string, port int) *pgx.Conn {
	t.Helper()
	logPath := filepath.Join(dataDir, "postgres.log")
	t.Cleanup(func() {
		if _, err := os.Stat(filepath.Join(dataDir, "postmaster.pid")); err == nil {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			runPostgresCommand(t, cleanupCtx, binDir, "pg_ctl", "stop", "-D", dataDir, "-m", "immediate", "-w")
		}
		if t.Failed() {
			if log, err := os.ReadFile(logPath); err == nil {
				t.Logf("%s: %s", logPath, log)
			}
		}
	})
	runPostgresCommand(t, ctx, binDir, "pg_ctl", "start", "-D", dataDir, "-l", logPath, "-o", fmt.Sprintf("-p %d", port), "-w", "-t", "30")
	conn, err := pgx.Connect(ctx, fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres?sslmode=disable", port))
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, conn.Close(cleanupCtx))
	})
	return conn
}

func runPostgresCommand(t *testing.T, ctx context.Context, binDir, name string, args ...string) {
	t.Helper()
	output, err := exec.CommandContext(ctx, filepath.Join(binDir, name), args...).CombinedOutput()
	require.NoErrorf(t, err, "%s %v\n%s", name, args, output)
}
