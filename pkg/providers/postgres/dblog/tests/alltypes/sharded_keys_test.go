package alltypes

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgtype"
	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	provider_postgres "github.com/transferia/transferia/pkg/providers/postgres"
	postgres_dblog "github.com/transferia/transferia/pkg/providers/postgres/dblog"
	"github.com/transferia/transferia/pkg/providers/postgres/pgrecipe"
	"github.com/transferia/transferia/pkg/stats"
	"github.com/transferia/transferia/tests/helpers/testmetrics"
)

func TestDBLogSnapshotDateStyle(t *testing.T) {
	admin, err := provider_postgres.NewStorage(Source.ToStorageParams(nil))
	require.NoError(t, err)
	defer admin.Close()
	_, err = admin.Conn.Exec(t.Context(), `CREATE ROLE dblog_dmy LOGIN PASSWORD 'dblog_dmy'`)
	require.NoError(t, err)
	defer func() {
		_, err := admin.Conn.Exec(t.Context(), `DROP ROLE dblog_dmy`)
		require.NoError(t, err)
	}()
	_, err = admin.Conn.Exec(t.Context(), `ALTER ROLE dblog_dmy SET DateStyle TO 'SQL, DMY'`)
	require.NoError(t, err)

	params := Source.ToStorageParams(nil)
	params.User, params.Password = "dblog_dmy", "dblog_dmy"
	storage, err := provider_postgres.NewStorage(params, provider_postgres.WithDBLogSnapshotPart(postgres_dblog.Part{}))
	require.NoError(t, err)
	defer storage.Close()
	conn, err := storage.Conn.Acquire(t.Context())
	require.NoError(t, err)
	defer conn.Release()

	var raw string
	var isMarchFourth bool
	err = conn.QueryRow(t.Context(), `SELECT timestamptz '2026-01-21 12:34:56+00'::text,
		'04/03/2026'::date = DATE '2026-03-04'`).Scan(&raw, &isMarchFourth)
	require.NoError(t, err)
	require.True(t, isMarchFourth, "snapshot filters must retain the role's DMY date order")
	ts := provider_postgres.NewTimestamptz()
	require.NoError(t, ts.DecodeText(conn.Conn().ConnInfo(), []byte(raw)))
	require.Equal(t, time.Date(2026, 1, 21, 12, 34, 56, 0, time.UTC), ts.Time.UTC(), "raw timestamp: %s", raw)
}

func TestShardedDBLogKeyTypes(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()

	const schema = "dblog_key_types"
	source := Source
	source.IsHomo = true
	source.KeeperSchema = schema
	snapshot, err := provider_postgres.NewStorage(source.ToStorageParams(nil))
	require.NoError(t, err)
	defer snapshot.Close()
	snapshot.IsHomo = true
	planner := provider_postgres.NewDBLogPlanner(snapshot, &source)
	planner.PartCount = func(uint64) (uint64, error) { return 2, nil }

	target := pgrecipe.RecipeTarget(pgrecipe.WithPrefix("DB0_"))
	dst, err := provider_postgres.MakeConnPoolFromDst(target, logger.Log)
	require.NoError(t, err)
	defer dst.Close()
	for _, conn := range []*pgxpool.Pool{snapshot.Conn, dst} {
		_, err := conn.Exec(ctx, "CREATE SCHEMA "+schema)
		require.NoError(t, err)
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := conn.Exec(cleanupCtx, "DROP SCHEMA "+schema+" CASCADE")
			require.NoError(t, err)
		}()
	}

	for _, tc := range []struct {
		name, sqlType, lowerKeySQL, upperKeySQL string
	}{
		{"int2", "smallint", "-32768", "32767"},
		{"int4", "integer", "-2147483648", "2147483647"},
		{"int8", "bigint", "9007199254740992", "9007199254740993"},
		{"oid", "oid", "2147483647", "4294967295"},
		{"timestamptz", "timestamptz", "'2026-01-01 03:00:00.123456+03'", "'2025-12-31 19:00:00.123457-05'"},
		{"bool", "boolean", "false", "true"},
		{"uuid", "uuid", "'00000000-0000-0000-0000-000000000001'", "'00000000-0000-0000-0000-000000000010'"},
		{"bytea", "bytea", `'\x00'`, `'\x00ff'`},
		{"macaddr", "macaddr", "'08:00:2b:01:02:03'", "'08:00:2b:01:02:04'"},
		{"tid", "tid", "'(0,32768)'", "'(1,1)'"},
		{"float4", "real", "1.0000002", "1.0000004"},
		{"float8", "double precision", "1.0000000000000002", "1.0000000000000004"},
		{"numeric", "numeric", "9007199254740992.00", "9007199254740993.000"},
		{"bit", "bit(9)", "B'100000000'", "B'100000001'"},
		{"varbit", "bit varying(9)", "B'1'", "B'10'"},
		{"text", `text COLLATE "C"`, `E'a\\''b'`, "'é'"},
		{"varchar", `varchar(8) COLLATE "C"`, "'a '", "'a0'"},
		{"bpchar", `char(8) COLLATE "C"`, "'a '", "'a0'"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := abstract.TableDescription{Schema: schema, Name: tc.name, EtaRow: 10}
			qualified := pgx.Identifier{table.Schema, table.Name}.Sanitize()
			ddl := fmt.Sprintf("CREATE TABLE %s (k %s, seq int, payload text NOT NULL, PRIMARY KEY (k, seq))", qualified, tc.sqlType)
			for _, conn := range []*pgxpool.Pool{snapshot.Conn, dst} {
				_, err := conn.Exec(ctx, ddl)
				require.NoError(t, err)
			}
			// Reverse the bands so comparing only seq sends lower-key WAL to the wrong range.
			_, err := snapshot.Conn.Exec(ctx, fmt.Sprintf(`ALTER TABLE %[1]s REPLICA IDENTITY FULL;
				INSERT INTO %[1]s SELECT %[2]s, seq, 'snapshot-' || seq FROM generate_series(6, 10) seq;
				INSERT INTO %[1]s SELECT %[3]s, seq, 'snapshot-' || seq FROM generate_series(1, 5) seq;`, qualified, tc.lowerKeySQL, tc.upperKeySQL))
			require.NoError(t, err)

			transferID := "range_keys_" + tc.name
			parts, err := planner.BuildTableParts(ctx, table, transferID)
			require.NoError(t, err)
			require.Len(t, parts, 2, "test must use ranges, not the unsharded fallback")
			signals, err := postgres_dblog.NewPgSignalTable(ctx, snapshot.Conn, logger.Log, transferID, schema)
			require.NoError(t, err)
			sink, err := provider_postgres.NewSink(logger.Log, transferID, target.ToSinkParams(), testmetrics.EmptyRegistry())
			require.NoError(t, err)
			defer sink.Close()

			// Both readers must retain the same WAL even though the test runs the ranges in order.
			slots := [2]string{transferID + "_lo", transferID + "_hi"}
			for _, slot := range slots {
				_, err := snapshot.Conn.Exec(ctx, "SELECT pg_create_logical_replication_slot($1, 'wal2json')", slot)
				require.NoError(t, err)
				t.Cleanup(func() {
					cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					_, err := snapshot.Conn.Exec(cleanupCtx, `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1`, slot)
					require.NoError(t, err)
				})
			}
			mutated := false
			wantWAL := [2][]string{{"insert:6", "delete:7", "delete:8"}, {"insert:11", "insert:12"}}
			for i, description := range parts {
				part, err := postgres_dblog.DecodePart(description)
				require.NoError(t, err)
				// Match the snapshot backend: the saved descriptor includes a planning marker, not SQL.
				description.Filter = abstract.NoFilter
				reader := source
				reader.SlotID = slots[i]
				reader.DBTables = []string{table.Fqtn(), postgres_dblog.SignalTableTableID(schema).Fqtn()}
				worker, err := provider_postgres.NewSourceWrapper(&reader, transferID, &model.DataObjects{IncludeObjects: reader.DBTables},
					logger.Log, stats.NewSourceStats(testmetrics.EmptyRegistry()), coordinator.NewFakeClient(), true)
				require.NoError(t, err)
				defer worker.Stop()
				unregisterStop := context.AfterFunc(ctx, worker.Stop)
				defer unregisterStop()
				storage, err := postgres_dblog.NewStorage(logger.Log, worker, snapshot, snapshot.Conn, 4, transferID, schema, provider_postgres.Represent,
					postgres_dblog.WithPart(part, signals.ForPart(transferID+"/"+part.ID)),
					postgres_dblog.WithBetweenWatermarks(func() {
						if mutated {
							return
						}
						// The first SELECT found four rows, so its closing marker is H, not T.
						_, err := snapshot.Conn.Exec(ctx, fmt.Sprintf(`UPDATE %[1]s SET payload = 'updated' WHERE seq = 6;
							DELETE FROM %[1]s WHERE seq = 7;
							UPDATE %[1]s SET k = %[2]s, seq = 12, payload = 'moved' WHERE seq = 8;
							INSERT INTO %[1]s VALUES (%[2]s, 11, 'inserted');`, qualified, tc.upperKeySQL))
						require.NoError(t, err)
						mutated = true
					}))
				require.NoError(t, err)
				var deliveredWAL []string
				require.NoError(t, storage.LoadTable(ctx, description, func(items []abstract.ChangeItem) error {
					rows := make([]abstract.ChangeItem, 0, len(items))
					for _, item := range items {
						if item.TableID() != table.ID() || !item.IsRowEvent() {
							continue
						}
						if item.LSN != 0 {
							names, values := item.ColumnNames, item.ColumnValues
							if item.Kind == abstract.DeleteKind {
								names, values = item.OldKeys.KeyNames, item.OldKeys.KeyValues
							}
							seqIndex := slices.Index(names, "seq")
							if seqIndex < 0 {
								return fmt.Errorf("WAL %s had no seq", item.Kind)
							}
							deliveredWAL = append(deliveredWAL, fmt.Sprintf("%s:%v", item.Kind, values[seqIndex]))
						}
						for j, column := range item.ColumnNames {
							if column != "payload" {
								continue
							}
							payload := item.ColumnValues[j]
							if pg, ok := payload.(pgtype.Value); ok {
								payload = pg.Get()
							}
							switch payload {
							case "snapshot-6", "snapshot-7", "snapshot-8":
								return fmt.Errorf("stale snapshot row escaped L/H reconciliation: %s", payload)
							}
						}
						rows = append(rows, item)
					}
					if len(rows) == 0 {
						return nil
					}
					return sink.Push(rows)
				}))
				// As in the snapshot backend, drop immediately after LoadTable, before any caller-side stop.
				_, err = snapshot.Conn.Exec(ctx, "SELECT pg_drop_replication_slot($1)", slots[i])
				require.NoError(t, err)
				require.ElementsMatch(t, wantWAL[i], deliveredWAL)
			}
			require.True(t, mutated)
			query := "SELECT json_agg(json_build_array(k::text, seq, payload) ORDER BY seq)::text FROM " + qualified
			var want, got string
			require.NoError(t, snapshot.Conn.QueryRow(ctx, query).Scan(&want))
			require.NoError(t, dst.QueryRow(ctx, query).Scan(&got))
			require.Equal(t, want, got)
		})
	}
}
