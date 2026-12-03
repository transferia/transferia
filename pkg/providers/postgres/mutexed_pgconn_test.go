package postgres

import (
	"bytes"
	"context"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgconn"
	"github.com/jackc/pgproto3/v2"
	"github.com/jackc/pgtype/pgxtype"
	"github.com/jackc/pgx/v4"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/providers/postgres/pgerrors"
	sourcecheck "github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
)

var (
	WALRemovedErr = &pgconn.PgError{
		Severity: "ERROR",
		Code:     string(pgerrors.ErrcUndefinedFile),
		Message:  "requested WAL segment pg_wal/0000000B00000007000000B0 has already been removed",
	}
)

func TestWALReadMetricsStartAfterCopyBoth(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	check := sourcecheck.New(registry).RegisterSource()
	defer check.Close()
	gauge := registry.Gauge("replication.source_checked_at").(*solomon.Gauge)
	config, err := pgconn.ParseConfig("")
	require.NoError(t, err)
	startWALReadMetrics := prepareWALReadMetrics(config, check)

	rejected, err := (&pgproto3.ErrorResponse{Code: "55006"}).Encode(nil)
	require.NoError(t, err)
	frontend := config.BuildFrontend(bytes.NewReader(rejected), io.Discard)
	_, err = frontend.Receive()
	require.NoError(t, err)
	require.Zero(t, gauge.Value())

	started, err := (&pgproto3.CopyBothResponse{}).Encode(nil)
	require.NoError(t, err)
	data, err := (&pgproto3.CopyData{Data: []byte("wal")}).Encode(nil)
	require.NoError(t, err)
	conn := bytes.NewBuffer(append(started, data...))
	frontend = config.BuildFrontend(conn, io.Discard)
	_, err = frontend.Receive()
	require.NoError(t, err)
	startWALReadMetrics()
	require.Positive(t, gauge.Value())

	gauge.Set(0) // Distinguish a new observation from the successful startup.
	_, err = frontend.Receive()
	require.NoError(t, err)
	require.Zero(t, gauge.Value(), "WAL already buffered at startup")
	conn.Write(data)
	_, err = frontend.Receive()
	require.NoError(t, err)
	require.Positive(t, gauge.Value(), "WAL read from the connection")
}

func TestReceiveMessage(t *testing.T) {
	ctx := context.Background()

	conn := &mockConn{}
	slotMonitor := &SlotMonitor{conn: conn}
	mutexedConn := &mutexedPgConn{
		pgconn: &mockPgConn{messageReceiver: nil, receive: nil},
		mutex:  &sync.Mutex{},
	}

	res, err := mutexedConn.ReceiveMessage(ctx, slotMonitor, false)
	require.Nil(t, res)
	require.ErrorIs(t, err, WALRemovedErr)
	require.True(t, abstract.IsFatal(err))
}

func TestReceiveWithShortReadDeadlineRetries(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reads := 0
	message := &pgproto3.CopyData{Data: []byte("wal")}
	conn := &mutexedPgConn{
		pgconn: &mockPgConn{messageReceiver: nil, receive: func(readCtx context.Context) (pgproto3.BackendMessage, error) {
			deadline, ok := readCtx.Deadline()
			require.True(t, ok)
			require.LessOrEqual(t, time.Until(deadline), 10*time.Second)
			reads++
			if reads == 1 {
				return nil, context.DeadlineExceeded
			}
			return message, nil
		}},
		mutex: &sync.Mutex{},
	}

	result, err := conn.receiveWithReadDeadline(ctx, time.Minute, true)
	require.NoError(t, err)
	require.Same(t, message, result)
	require.Equal(t, 2, reads)
}

type mockPgConn struct {
	messageReceiver
	receive func(context.Context) (pgproto3.BackendMessage, error)
}

func (m *mockPgConn) ReceiveMessage(ctx context.Context) (pgproto3.BackendMessage, error) {
	if m.receive != nil {
		return m.receive(ctx)
	}
	return nil, context.DeadlineExceeded
}

type mockRows struct {
	pgx.Rows
	err error
}

func (r *mockRows) Next() bool {
	return false
}
func (r *mockRows) Close() {}

func (r *mockRows) Err() error {
	return r.err
}

type mockConn struct {
	QueryF func(ctx context.Context, sql string, optionsAndArgs ...interface{}) (pgx.Rows, error)
	pgxtype.Querier
}

func (c *mockConn) Query(ctx context.Context, sql string, optionsAndArgs ...interface{}) (pgx.Rows, error) {
	if c.QueryF != nil {
		return c.QueryF(ctx, sql, optionsAndArgs)
	}
	if !strings.Contains(sql, "SELECT pg_logical_slot_peek_changes") {
		return nil, xerrors.New("unexpected sql")
	}
	rows := &mockRows{err: WALRemovedErr}

	return rows, nil
}
