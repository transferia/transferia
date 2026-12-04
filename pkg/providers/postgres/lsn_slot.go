package postgres

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/util"
	"github.com/transferia/transferia/pkg/util/backoff"
	"go.ytsaurus.tech/library/go/core/log"
)

var (
	SelectLsnForSlot = `select restart_lsn from pg_replication_slots where slot_name = $1;`

	errReplicationSlotRecovery = xerrors.NewSentinel("unable to recover invalidated replication slot")
)

func createFromLSNQuery(schema string) string {
	function := pgx.Identifier{schema, "pg_create_logical_replication_slot_lsn"}.Sanitize()
	return fmt.Sprintf("select * from %s($1, 'wal2json', false, pg_lsn($2))", function)
}

type LsnTrackedSlot struct {
	logger    log.Logger
	once      sync.Once
	slotID    string
	childSlot AbstractSlot
	src       *PgSource
	schema    string
	Conn      *pgxpool.Pool
	lastMove  time.Time
	tracker   *Tracker
}

func (l *LsnTrackedSlot) tx(operation txOp) error {
	return doUnderTransaction(context.TODO(), l.Conn, operation, l.logger)
}

func (l *LsnTrackedSlot) Exist() (bool, error) {
	row := l.Conn.QueryRow(context.TODO(), fmt.Sprintf(`
select exists(
   select *
     from pg_replication_slots
   where slot_name = '%v' and (database is null or database = '%v')
);`, l.slotID, l.src.Database))

	var exist bool
	if err := row.Scan(&exist); err != nil {
		l.logger.Errorf("failed execute exists query: %v", err)
		return false, xerrors.Errorf("failed execute exists query: %w", err)
	}
	if !exist {
		state, err := l.tracker.GetLsn()
		if err != nil {
			if err == ErrNoKey {
				l.logger.Warnf("failed select lsn state from tracker: %v", err)
				return false, nil
			}
			return false, xerrors.Errorf("failed create slot from saved lsn: %w", err)
		}

		lsn := state.CommittedLsn
		if lsn == "" {
			return false, nil
		}
		if err := l.createFromLSN(lsn); err != nil {
			l.logger.Errorf("failed create slot from saved lsn: %v", err)
			return false, xerrors.Errorf("failed create slot from saved lsn: %w", err)
		}
		return true, nil
	}
	return exist, nil
}

func (l *LsnTrackedSlot) restoreRowsRemovedSlot(ctx context.Context, pool *pgxpool.Pool) (bool, error) {
	query := `
SELECT EXISTS (
    SELECT 1 FROM pg_replication_slots s
    WHERE slot_name = $1 AND database = current_database() AND plugin = 'wal2json'
      AND row_to_json(s)->>'invalidation_reason' = 'rows_removed'
)`
	var invalidatedByRowsRemoved bool
	if err := pool.QueryRow(ctx, query, l.slotID).Scan(&invalidatedByRowsRemoved); err != nil {
		return false, xerrors.Errorf("failed to check invalidation reason for slot %q: %w", l.slotID, err)
	}
	if !invalidatedByRowsRemoved {
		return false, nil
	}
	l.logger.Info("Detected replication slot invalidated by rows_removed",
		log.String("slot", l.slotID), log.String("invalidation_reason", "rows_removed"))
	state, err := l.tracker.GetLsn()
	if err != nil && !xerrors.Is(err, ErrNoKey) {
		return false, xerrors.Errorf("failed to read saved LSN for slot %q: %w", l.slotID, err)
	}
	if state == nil || state.SlotID != l.slotID || state.CommittedLsn == "" {
		return false, xerrors.Errorf("replication slot %q has no saved restart_lsn", l.slotID)
	}
	l.logger.Info("Restoring replication slot invalidated by rows_removed",
		log.String("slot", l.slotID), log.String("invalidation_reason", "rows_removed"),
		log.String("restart_lsn", state.CommittedLsn))
	err = backoff.Retry(func() error {
		conn, err := MakeConnPoolFromSrc(l.src, l.logger)
		if err != nil {
			return xerrors.Errorf("could not connect to restore slot %q: %w", l.slotID, err)
		}
		defer conn.Close()

		slot := NewNotTrackedSlot(conn, l.logger, l.src)
		if err := slot.Suicide(); err != nil {
			return xerrors.Errorf("could not drop invalidated slot %q: %w", l.slotID, err)
		}
		return doUnderTransaction(ctx, conn, func(ctx context.Context, tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout = '0'"); err != nil {
				return xerrors.Errorf("failed to set lock_timeout: %w", err)
			}
			if _, err := tx.Exec(ctx, createFromLSNQuery(l.schema), l.slotID, state.CommittedLsn); err != nil {
				return xerrors.Errorf("pg_tm_aux could not create slot %q at %s: %w", l.slotID, state.CommittedLsn, err)
			}
			return nil
		}, l.logger)
	}, backoff.WithMaxRetries(backoffutil.NewExponentialBackOff(), 10))
	if err != nil {
		return false, err
	}
	l.logger.Info("Restored replication slot from saved restart_lsn",
		log.String("slot", l.slotID), log.String("restart_lsn", state.CommittedLsn))
	return true, nil
}

func (l *LsnTrackedSlot) Create() error {
	rb := util.Rollbacks{}
	if err := l.childSlot.Create(); err != nil {
		return xerrors.Errorf("unable to create child slot: %w", err)
	}
	defer rb.Do()
	rb.Add(func() {
		if err := l.childSlot.Suicide(); err != nil {
			l.logger.Error("unable to kill child slot", log.Error(err))
		}
	})
	var lsn string
	if err := l.Conn.QueryRow(context.TODO(), SelectLsnForSlot, l.slotID).Scan(&lsn); err != nil {
		return err
	}
	l.logger.Infof("Inferred slot: %v | lsn: %v", l.slotID, lsn)
	if err := l.tracker.StoreLsn(l.slotID, lsn); err != nil {
		return xerrors.Errorf("unable to strore lsn: %w", err)
	}
	rb.Cancel()
	return nil
}

func (l *LsnTrackedSlot) Suicide() error {
	if err := l.tracker.RemoveLsn(); err != nil {
		l.logger.Warnf("failed cleanup lsn: %v", err)
	}
	return l.childSlot.Suicide()
}

func (l *LsnTrackedSlot) createFromLSN(lsn string) error {
	return backoff.Retry(func() error {
		rb := util.Rollbacks{}
		defer rb.Do()

		conn, err := MakeConnPoolFromSrc(l.src, l.logger)
		if err != nil {
			return xerrors.Errorf("could not create slot from lsn:%v because of error: %w", lsn, err)
		}
		rb.Add(func() {
			conn.Close()
		})

		l.Conn.Close()
		l.Conn = conn

		var createdSlotName string
		var createdSlotLSN string

		err = l.tx(func(ctx context.Context, tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout = '0'"); err != nil {
				return xerrors.Errorf("failed to set lock_timeout: %w", err)
			}

			query := createFromLSNQuery(l.schema)
			if err := tx.QueryRow(ctx, query, l.slotID, lsn).Scan(&createdSlotName, &createdSlotLSN); err != nil {
				return xerrors.Errorf("could not create slot from lsn:%v because of error: %w", lsn, err)
			}
			return nil
		})
		if err != nil {
			return xerrors.Errorf("could not create slot from lsn:%v because of error: %w", lsn, err)
		}

		l.logger.Infof("slot created from lsn:%v", lsn)
		rb.Cancel()
		return nil
	}, backoff.WithMaxRetries(backoffutil.NewExponentialBackOff(), 10))
}

func (l *LsnTrackedSlot) Move(lsn string) error {
	if time.Since(l.lastMove).Seconds() <= 1 {
		l.logger.Debugf("Skip move for lsn: %v, to fast moves: %v", lsn, time.Since(l.lastMove))
		return nil
	}
	if err := l.tracker.StoreLsn(l.slotID, lsn); err != nil {
		return err
	}
	l.lastMove = time.Now()
	return nil
}

func (l *LsnTrackedSlot) Close() {
	l.once.Do(func() {
		l.Conn.Close()
	})
}

func NewLsnTrackedSlot(pool *pgxpool.Pool, logger log.Logger, src *PgSource, schema string, tracker *Tracker) AbstractSlot {
	return &LsnTrackedSlot{
		logger:    logger,
		once:      sync.Once{},
		slotID:    src.SlotID,
		childSlot: NewNotTrackedSlot(pool, logger, src),
		src:       src,
		schema:    schema,
		Conn:      pool,
		lastMove:  time.Time{},
		tracker:   tracker,
	}
}
