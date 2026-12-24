package postgres

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/pgxpool"
	internal_config "github.com/transferia/transferia/internal/config"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/errors/coded"
	error_codes "github.com/transferia/transferia/pkg/errors/codes"
	"github.com/transferia/transferia/pkg/providers/postgres/pgerrors"
	"go.ytsaurus.tech/library/go/core/log"
)

const (
	lockRenewInterval    = 2 * time.Second
	lockOperationTimeout = 10 * time.Second
)

var ErrConsumerLocked = xerrors.New("keeper: Consumer already locked")

type Config struct {
	internal_config.DBConfig
}

func KeeperDDL(schema string) string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS "%s"."%s" (
    consumer TEXT PRIMARY KEY,
    locked_till TIMESTAMPTZ,
    locked_by TEXT,
    UNIQUE (consumer, locked_by)
)`, schema, TableConsumerKeeper)
}

type Keeper struct {
	CloseSign chan bool

	instance string
	schema   string
	logger   log.Logger
	once     sync.Once
	conn     *pgxpool.Pool
}

func (k *Keeper) tx(operation txOp) error {
	return doUnderTransaction(context.TODO(), k.conn, operation, k.logger)
}

func (k *Keeper) Init(sink abstract.AsyncSink) error {
	return <-sink.AsyncPush([]abstract.ChangeItem{{
		CommitTime:   uint64(time.Now().UnixNano()),
		Kind:         "pg:DDL", // TODO: Replace with generic kind
		ColumnValues: []interface{}{KeeperDDL(k.schema)},
	}})
}

func (k *Keeper) init() error {
	return k.tx(func(ctx context.Context, tx pgx.Tx) error {
		var keeperSchemaExists bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT * FROM information_schema.schemata WHERE schema_name = $1)", k.schema).Scan(&keeperSchemaExists); err != nil {
			return xerrors.Errorf("failed to check existence of the service schema %q: %w", k.schema, err)
		}

		if !keeperSchemaExists {
			if _, err := tx.Exec(ctx, fmt.Sprintf(`CREATE SCHEMA %s`, k.schema)); err != nil {
				return xerrors.Errorf("failed to create service schema %q: %w", k.schema, err)
			}
		}

		if _, err := tx.Exec(ctx, KeeperDDL(k.schema)); err != nil {
			return xerrors.Errorf("failed to ensure existence of the consumer keeper service table: %w", err)
		}

		return nil
	})
}

func (k *Keeper) tryLock(ctx context.Context, consumer string) error {
	// PostgreSQL now() is fixed at transaction start. Leave a margin within
	// the 30-second lease, including any wait for a conflicting row and COMMIT.
	deadline := time.Now().Add(lockOperationTimeout)
	lockCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	err := doUnderTransaction(lockCtx, k.conn, func(ctx context.Context, tx pgx.Tx) error {
		// PostgreSQL checks the condition on the conflicting row after locking it.
		result, err := tx.Exec(ctx, fmt.Sprintf(`
insert into "%s"."%s" as keeper (consumer, locked_till, locked_by) values (($1), now(), ($2))
on conflict (consumer) do update set locked_till = EXCLUDED.locked_till, locked_by = EXCLUDED.locked_by
where (keeper.locked_till > (now()-interval'30 second') and keeper.locked_by != EXCLUDED.locked_by) is not true
;
`, k.schema, TableConsumerKeeper), consumer, k.instance)
		if err != nil {
			if strings.Contains(err.Error(), "in a read-only transaction") {
				k.logger.Warn("unable to update consumer keeper table, source in read-only mode. If it is an anomaly please check you cluster", log.Error(err))
			}
			return xerrors.Errorf("unable update consumer keeper table: %w", err)
		}
		if result.RowsAffected() == 0 {
			return ErrConsumerLocked
		}
		return nil
	}, k.logger)
	if ctxErr := lockCtx.Err(); ctxErr != nil {
		return xerrors.Errorf("consumer keeper lock interrupted: %w", ctxErr)
	}
	if err != nil {
		return xerrors.Errorf("consumer keeper transaction failed: %w", err)
	}
	if !time.Now().Before(deadline) {
		return xerrors.Errorf("consumer keeper lock exceeded its deadline: %w", context.DeadlineExceeded)
	}
	return nil
}

// Lock acquires the lock synchronously and returns a channel closed when lock
// renewal stops. A failed renewal sends its error before closing the channel;
// intentional Stop sends nothing.
func (k *Keeper) Lock(consumer string) (<-chan error, error) {
	select {
	case <-k.CloseSign:
		return nil, context.Canceled
	default:
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-k.CloseSign:
			cancel()
		case <-ctx.Done():
		}
	}()
	if err := k.tryLock(ctx, consumer); err != nil {
		cancel()
		return nil, xerrors.Errorf("unable to acquire consumer keeper lock: %w", err)
	}
	select {
	case <-k.CloseSign:
		cancel()
		return nil, context.Canceled
	default:
	}

	k.logger.Info("Initial lock acquired, start polling process")
	lockErrCh := make(chan error, 1)

	go func() {
		defer close(lockErrCh)
		defer k.Stop()
		defer cancel()
		for {
			time.Sleep(lockRenewInterval)
			select {
			case <-k.CloseSign:
				return
			default:
			}

			err := k.tryLock(ctx, consumer)
			if err != nil {
				select {
				case <-k.CloseSign:
				default:
					k.logger.Warn("Keeper try lock failed", log.Error(err))
					lockErrCh <- err
				}
				return
			}
		}
	}()

	return lockErrCh, nil
}

func (k *Keeper) Stop() {
	k.once.Do(func() {
		close(k.CloseSign)
	})
}

func NewKeeper(conn *pgxpool.Pool, logger log.Logger, schema string) (*Keeper, error) {
	instance, err := os.Hostname()
	if err != nil {
		return nil, xerrors.Errorf("unable to get host name: %w", err)
	}

	kpr := Keeper{
		instance:  instance,
		conn:      conn,
		logger:    logger,
		schema:    schema,
		once:      sync.Once{},
		CloseSign: make(chan bool),
	}

	if err := kpr.init(); err != nil {
		if pgerrors.IsPgError(err, pgerrors.ErrcInsufficientPrivilege) {
			return nil, coded.Errorf(error_codes.PostgresKeeperPermissionDenied, "unable to initialize consumer keeper in schema %q: %w", schema, err)
		}
		return nil, xerrors.Errorf("unable to initialize consumer keeper: %w", err)
	}

	return &kpr, nil
}
