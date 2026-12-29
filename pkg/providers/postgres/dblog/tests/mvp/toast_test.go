package mvp

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/dblog/tablequery"
	provider_postgres "github.com/transferia/transferia/pkg/providers/postgres"
	postgres_dblog "github.com/transferia/transferia/pkg/providers/postgres/dblog"
	"github.com/transferia/transferia/pkg/providers/postgres/pgrecipe"
	"github.com/transferia/transferia/pkg/stats"
	"github.com/transferia/transferia/pkg/util"
	"github.com/transferia/transferia/tests/helpers/testmetrics"
)

// The iterator has committed L by the time it calls LoadQueryTable.
type beforeChunkRead struct {
	*provider_postgres.Storage
	beforeSelect func()
}

func (r beforeChunkRead) LoadQueryTable(ctx context.Context, q tablequery.TableQuery, push abstract.Pusher) error {
	r.beforeSelect()
	//nolint:descriptiveerrors
	return r.Storage.LoadQueryTable(ctx, q, push)
}

// Separate WAL events so the sink cannot collapse the temporary INSERT and
// DELETE. In particular H arrives in a different batch from the UPDATEs.
type singleEventSource struct{ abstract.Source }
type singleEventSink struct{ abstract.AsyncSink }

func (s singleEventSource) Run(sink abstract.AsyncSink) error {
	//nolint:descriptiveerrors
	return s.Source.Run(singleEventSink{sink})
}

func (s singleEventSink) AsyncPush(items []abstract.ChangeItem) chan error {
	for i := range items {
		if err := <-s.AsyncSink.AsyncPush(items[i : i+1 : i+1]); err != nil {
			return util.MakeChanWithError(err)
		}
	}
	return util.MakeChanWithError(nil)
}

func TestDBLogUnchangedToastBetweenWatermarks(t *testing.T) {
	ctx := t.Context()
	const transferID = "dblog_unchanged_toast"
	source := Source
	source.SlotID = transferID
	source.IsHomo = true
	snapshot, err := provider_postgres.NewStorage(source.ToStorageParams(nil))
	require.NoError(t, err)
	defer snapshot.Close()
	snapshot.IsHomo = true

	target := pgrecipe.RecipeTarget(pgrecipe.WithPrefix("DB0_"))
	target.IgnoreTriggersAndRules = false
	dst, err := provider_postgres.MakeConnPoolFromDst(target, logger.Log)
	require.NoError(t, err)
	defer dst.Close()

	// The Linux recipe uses PostgreSQL 10. Stored generated columns are
	// available since 12; keep the TOAST regression active on both versions.
	var generated bool
	require.NoError(t, dst.QueryRow(ctx, `SELECT current_setting('server_version_num')::int >= 120000`).Scan(&generated))
	ddl := `CREATE TABLE documents (
  id int PRIMARY KEY, version int NOT NULL, body text NOT NULL,
  parent_id int REFERENCES documents(id), code text UNIQUE`
	readDocument := `SELECT version, body, length(body) FROM documents WHERE id = $1`
	if generated {
		ddl += `, body_size int GENERATED ALWAYS AS (length(body)) STORED`
		readDocument = `SELECT version, body, body_size FROM documents WHERE id = $1`
	}
	ddl += `)`
	_, err = dst.Exec(ctx, ddl)
	require.NoError(t, err)
	_, err = snapshot.Conn.Exec(ctx, ddl)
	require.NoError(t, err)
	// EXTERNAL disables compression, so only the large body is stored out of line.
	_, err = snapshot.Conn.Exec(ctx, `ALTER TABLE documents ALTER COLUMN body SET STORAGE EXTERNAL`)
	require.NoError(t, err)
	body := strings.Repeat("x", 16*1024)
	_, err = snapshot.Conn.Exec(ctx, `INSERT INTO documents (id, version, body, parent_id) VALUES
		(7, 1, 'root', NULL), (8, 1, 'inline', NULL), (9, 1, $1, 7), (10, 1, 'child', 9)`, body)
	require.NoError(t, err)

	// Create the slot after the INSERT: only the snapshot can supply the original body.
	require.NoError(t, provider_postgres.CreateReplicationSlot(&source))
	defer func() { require.NoError(t, provider_postgres.DropReplicationSlot(&source)) }()
	worker, err := provider_postgres.NewSourceWrapper(&source, transferID, nil, logger.Log,
		stats.NewSourceStats(testmetrics.EmptyRegistry()), coordinator.NewFakeClient(), true)
	require.NoError(t, err)
	defer worker.Stop()
	sink, err := provider_postgres.NewSink(logger.Log, transferID, target.ToSinkParams(), testmetrics.EmptyRegistry())
	require.NoError(t, err)
	defer sink.Close()

	// Before SELECT: the snapshot sees code x on row 8. Only after consuming
	// the entire window do we know that row 8 must be superseded by WAL.
	reader := beforeChunkRead{Storage: snapshot, beforeSelect: sync.OnceFunc(func() {
		_, err := snapshot.Conn.Exec(ctx, `UPDATE documents SET version = 2 WHERE id = 9;
			INSERT INTO documents (id, version, body, code) VALUES (11, 1, 'temporary', 'x');
			DELETE FROM documents WHERE id = 11;
			UPDATE documents SET version = 2, code = 'x' WHERE id = 8`)
		require.NoError(t, err)
	})}
	// After SELECT: REPLICA IDENTITY DEFAULT still omits the unchanged body.
	var selects int
	update := func() {
		selects++
		// Move an unwritten child behind the cursor during the first point lookup.
		if selects == 2 {
			_, err := snapshot.Conn.Exec(ctx, `UPDATE documents SET id = 6 WHERE id = 10`)
			require.NoError(t, err)
		}
		// Race the first point lookup as well as the original chunk SELECT.
		if selects <= 2 {
			_, err := snapshot.Conn.Exec(ctx, `UPDATE documents SET version = version + 1 WHERE id = 9`)
			require.NoError(t, err)
		}
	}
	storage, err := postgres_dblog.NewStorage(logger.Log, singleEventSource{worker}, reader, snapshot.Conn, 4,
		transferID, "public", provider_postgres.Represent, postgres_dblog.WithBetweenWatermarks(update))
	require.NoError(t, err)
	table := abstract.TableDescription{Schema: "public", Name: "documents"}
	require.NoError(t, storage.LoadTable(ctx, table, sink.Push))
	var owner int
	require.NoError(t, dst.QueryRow(ctx, `SELECT id FROM documents WHERE code = 'x'`).Scan(&owner))
	require.Equal(t, 8, owner)

	checkDocument := func(id, wantVersion int, wantBody string) {
		t.Helper()
		var version, bodySize int
		var gotBody string
		err := dst.QueryRow(ctx, readDocument, id).Scan(&version, &gotBody, &bodySize)
		require.NoError(t, err, "document %d missing on destination", id)
		require.Equal(t, wantVersion, version)
		require.Equal(t, wantBody, gotBody)
		require.Equal(t, len(wantBody), bodySize)
	}
	// The restored row references one snapshot row and is referenced by another.
	checkDocument(7, 1, "root")
	checkDocument(8, 2, "inline")
	checkDocument(9, 4, body)
	require.Equal(t, 3, selects, "one chunk read and two rereads of the conflicting key")
	checkDocument(6, 1, "child")
}
