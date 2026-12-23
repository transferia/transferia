package postgres

import (
	"context"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/dblog"
	"github.com/transferia/transferia/pkg/dblog/tablequery"
	postgres_dblog "github.com/transferia/transferia/pkg/providers/postgres/dblog"
	"github.com/transferia/transferia/pkg/providers/postgres/pgerrors"
	backoffutil "github.com/transferia/transferia/pkg/util/backoff"
	"go.ytsaurus.tech/library/go/core/log"
)

// Only the chunk query uses the standby. The embedded storage still owns the
// primary connection for planning, slots, watermarks and progress.
type dbLogChunkReader struct {
	*Storage
	replica      *pgxpool.Pool
	signalScope  string
	keeperSchema string
}

var _ dblog.WatermarkedChunkReader = (*dbLogChunkReader)(nil)

func newDBLogChunkReader(ctx context.Context, primary *Storage, src *PgSource, signalScope string) (*dbLogChunkReader, error) {
	if err := ctx.Err(); err != nil {
		return nil, xerrors.Errorf("DBLog chunk reader cancelled: %w", err)
	}
	pool, err := newReplicaPool(ctx, src, primary.Conn)
	if err != nil {
		if ctx.Err() != nil {
			return nil, xerrors.Errorf("DBLog replica connection cancelled: %w", ctx.Err())
		}
		logger.Log.Warn("Cannot open DBLog replica, reading from primary", log.Error(err))
	}
	return &dbLogChunkReader{Storage: primary, replica: pool, signalScope: signalScope, keeperSchema: src.KeeperSchema}, nil
}

func (s *dbLogChunkReader) closeReplica() {
	if s.replica != nil {
		s.replica.Close()
	}
}

func (s *dbLogChunkReader) LoadChunkAfterWatermark(ctx context.Context, query tablequery.TableQuery, lowWatermarkUUID uuid.UUID, push abstract.Pusher) error {
	var tx pgx.Tx
	if s.replica != nil {
		var err error
		tx, err = s.waitForLowWatermark(ctx, query.TableID, lowWatermarkUUID, s.replica.BeginTx)
		if err != nil && ctx.Err() == nil {
			logger.Log.Warn("Cannot confirm DBLog low watermark on standby, reading chunk from primary", log.String("table", query.TableID.Fqtn()), log.Error(err))
		}
	}
	if tx == nil {
		if err := ctx.Err(); err != nil {
			return xerrors.Errorf("DBLog chunk cancelled: %w", err)
		}
		return s.Storage.LoadQueryTable(ctx, query, push)
	}
	// Never retry a partially delivered chunk on the primary.
	defer tx.Rollback(ctx)
	if err := s.loadQueryOnConn(ctx, tx.Conn(), query, push); err != nil {
		return xerrors.Errorf("read DBLog chunk from standby: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return xerrors.Errorf("finish DBLog replica read: %w", err)
	}
	return nil
}

var errLowWatermarkPending = xerrors.New("DBLog low watermark is not visible yet")

// Return the transaction that observed L: even a transaction-pooling proxy
// cannot switch replicas between the check and the chunk's fresh SQL snapshot.
// A nil transaction without an error means the table requires the primary.
func (s *dbLogChunkReader) waitForLowWatermark(
	ctx context.Context,
	table abstract.TableID,
	lowWatermarkUUID uuid.UUID,
	begin func(context.Context, pgx.TxOptions) (pgx.Tx, error),
) (pgx.Tx, error) {
	if lowWatermarkUUID == uuid.Nil {
		return nil, xerrors.New("missing DBLog low watermark")
	}
	signal := pgx.Identifier{s.keeperSchema, postgres_dblog.SignalTableName}.Sanitize()
	check := `SELECT EXISTS (
        SELECT 1 FROM ` + signal + `
        WHERE table_schema = $1 AND table_name = $2 AND transfer_id = $3 AND mark_type = $4 AND mark = $5
    ), EXISTS (
        SELECT 1 FROM pg_catalog.pg_class
        WHERE oid = pg_catalog.to_regclass($6) AND relpersistence = 'p'
    )`
	// One budget for all probes, including a retry if the signal table DDL
	// has not yet been replayed. It does not limit the subsequent chunk read.
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	opts := pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly}
	qualified := pgx.Identifier{table.Namespace, table.Name}.Sanitize()
	args := []any{table.Namespace, table.Name, s.signalScope, string(dblog.LowWatermarkType), lowWatermarkUUID.String(), qualified}
	policy := backoffutil.NewExponentialBackOff(
		backoff.WithInitialInterval(time.Millisecond),
		backoff.WithMultiplier(2),
		backoff.WithMaxInterval(50*time.Millisecond),
		backoff.WithRandomizationFactor(0),
	)
	var tx pgx.Tx
	var permanent bool
	probe := func() (bool, error) {
		if tx == nil {
			var err error
			tx, err = begin(waitCtx, opts)
			if err != nil {
				return false, xerrors.Errorf("begin DBLog replica probe: %w", err)
			}
		}
		// READ COMMITTED gives each probe a fresh snapshot without a new BEGIN.
		var visible bool
		err := tx.QueryRow(waitCtx, check, args...).Scan(&visible, &permanent)
		if err == nil {
			return visible, nil
		}
		if !pgerrors.IsPgError(err, pgerrors.ErrcRelationDoesNotExists) && !pgerrors.IsPgError(err, pgerrors.ErrcSchemaDoesNotExists) {
			return false, xerrors.Errorf("check DBLog low watermark: %w", err)
		}
		// A missing signal table aborts the transaction. Retry in a fresh one.
		rollbackErr := rollbackReplicaProbe(ctx, tx)
		tx = nil
		if rollbackErr != nil {
			return false, xerrors.Errorf("rollback DBLog replica probe: %w", rollbackErr)
		}
		return false, nil
	}
	err := backoff.Retry(func() error {
		visible, err := probe()
		if err != nil {
			return backoff.Permanent(err)
		}
		if !visible {
			return errLowWatermarkPending
		}
		return nil
	}, backoff.WithContext(policy, waitCtx))
	if err != nil {
		if tx != nil {
			_ = rollbackReplicaProbe(ctx, tx)
		}
		return nil, xerrors.Errorf("wait for DBLog low watermark: %w", err)
	}
	// Even with a visible L, PostgreSQL cannot read unlogged tables in recovery.
	if !permanent {
		if err := rollbackReplicaProbe(ctx, tx); err != nil {
			return nil, xerrors.Errorf("finish DBLog table eligibility check: %w", err)
		}
		return nil, nil
	}
	return tx, nil
}

// A timed-out probe does not imply a broken connection. Give ROLLBACK its
// own short deadline so pgx can return a healthy connection to the pool.
func rollbackReplicaProbe(ctx context.Context, tx pgx.Tx) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	return tx.Rollback(cleanup)
}
