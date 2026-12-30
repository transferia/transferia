package postgres

import (
	"context"
	"io"
	"net"
	"time"

	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/errors"
	"github.com/transferia/transferia/pkg/errors/categories"
	"github.com/transferia/transferia/pkg/errors/coded"
	error_codes "github.com/transferia/transferia/pkg/errors/codes"
	"github.com/transferia/transferia/pkg/providers/postgres/pgerrors"
	"github.com/transferia/transferia/pkg/stats"
	"github.com/transferia/transferia/pkg/util"
	"go.ytsaurus.tech/library/go/core/log"
)

type Worker struct {
	status        chan error
	src           *PgSource
	transferID    string
	logger        log.Logger
	metrics       *stats.SourceStats
	tableLsns     map[string]uint64
	publisher     abstract.Source
	keeper        *Keeper
	slot          AbstractSlot
	conn          *pgxpool.Pool
	cp            coordinator.Coordinator
	objects       *model.DataObjects
	dbLogSnapshot bool
	walConnOption pgxConnConfigOption
}

func (w *Worker) Run(sink abstract.AsyncSink) error {
	if w.src.IsHomo {
		if err := w.keeper.Init(sink); err != nil {
			//nolint:descriptiveerrors
			return err
		}
	}
	err := w.run(sink)
	if err == nil {
		w.logger.Info("postgres worker - run done successfully")
	} else {
		w.logger.Error("postgres worker - run done (with error)", log.Error(err))
	}
	if err != nil {
		if abstract.IsFatal(err) && !xerrors.Is(err, errReplicationSlotRecovery) {
			if err := w.slot.Suicide(); err != nil {
				w.logger.Errorf("slotID.Suicide() returned error: %s", err.Error())
			}
		}
	}
	//nolint:descriptiveerrors
	return err
}

func (w *Worker) run(sink abstract.AsyncSink) error {
	return w.runPublisher(sink, false, func(publisher abstract.Source) error {
		return publisher.Run(sink)
	})
}

func (w *Worker) runPublisher(sink io.Closer, includeTransactionPosition bool, run func(abstract.Source) error) error {
	defer sink.Close()
	var lockCh <-chan error
	for {
		l, err := w.keeper.Lock(w.src.SlotID)
		if err != nil {
			if abstract.IsFatal(err) {
				return xerrors.Errorf("failed to acquire consumer keeper lock: %w", err)
			}
			if !xerrors.Is(err, ErrConsumerLocked) {
				if !xerrors.Is(err, context.Canceled) {
					w.logger.Warn("Keeper lock acquisition failed", log.Error(err))
				}
				//nolint:descriptiveerrors // keeperFailure applies retry semantics for the current mode.
				return w.keeperFailure(err)
			}
			w.logger.Warn("Lock is not acquired. Sleep for 2 seconds", log.Error(err))
			w.metrics.Master.Set(0)
			select {
			case <-w.keeper.CloseSign:
			case <-time.After(lockRenewInterval):
			}
			continue
		}

		lockCh = l
		break
	}

	pubStream, err := newWalSource(
		w.src,
		w.walConnOption,
		w.objects,
		w.transferID,
		w.metrics,
		w.logger,
		w.slot,
		w.cp,
		w.dbLogSnapshot,
		includeTransactionPosition,
	)
	if err != nil {
		//nolint:descriptiveerrors
		return err
	}
	w.publisher = pubStream

	errCh := make(chan error, 1)
	go func() {
		defer close(errCh)
		errCh <- run(pubStream)
	}()

	defer w.metrics.Master.Set(0)

	//nolint:descriptiveerrors // waitForPublisher preserves the origin of the error.
	return w.waitForPublisher(errCh, lockCh)
}

func (w *Worker) waitForPublisher(errCh <-chan error, lockCh <-chan error) error {
	var lockErr error
	publisherDone := false
	select {
	case err := <-errCh:
		if err != nil {
			w.logger.Error("stream closed", log.Error(err))
			//nolint:descriptiveerrors // Preserve the publisher error and its category.
			return err
		}
		publisherDone = true
	case <-w.keeper.CloseSign:
	case lockErr = <-lockCh:
	}

	// We check errCh again in case an error has arrived at the same time as other signals, wait 1 second to make sure there is no error
	if !publisherDone {
		select {
		case err := <-errCh:
			if err != nil {
				w.logger.Error("stream closed while receiving signal", log.Error(err))
				//nolint:descriptiveerrors // Preserve the publisher error and its category.
				return err
			}
		case <-time.After(time.Second):
		}
	}
	// CloseSign can be closed by the renewal goroutine just after it sends
	// an error. Preserve that error even if we received CloseSign first.
	if lockErr == nil {
		select {
		case lockErr = <-lockCh:
		default:
		}
	}
	//nolint:descriptiveerrors // keeperFailure provides the error context and preserves retry semantics.
	return w.keeperFailure(lockErr)
}

func (w *Worker) keeperFailure(err error) error {
	if pgerrors.IsPgError(err, pgerrors.ErrcInsufficientPrivilege) {
		// The pool can open a new connection before the keeper query. Preserve a database login denial.
		denied := pgerrors.Wrap(err)
		if !error_codes.DatabaseAccessDenied.Contains(denied) {
			denied = coded.New(error_codes.PostgresKeeperPermissionDenied, err)
		}
		return errors.CategorizedErrorf(categories.Source, "consumer keeper permission denied: %w", denied)
	}
	if xerrors.Is(err, ErrConsumerLocked) {
		return errors.CategorizedErrorf(categories.Source, "consumer keeper lock lost: %w", coded.New(error_codes.PostgresKeeperLockLost, err))
	}
	if isReadConnectionLoss(err) {
		return errors.CategorizedErrorf(categories.Source, "consumer keeper connection lost: %w", coded.New(error_codes.NetworkUnreachable, err))
	}
	// A DBLog snapshot treats nil as successful completion of the table.
	if err != nil && w.dbLogSnapshot {
		return xerrors.Errorf("consumer keeper failed: %w", err)
	}
	// Other failures keep the existing replication retry policy. Some raw
	// PostgreSQL errors would otherwise restart the entire dataplane.
	return nil
}

func isReadConnectionLoss(err error) bool {
	var existing coded.CodedError
	if abstract.IsFatal(err) || xerrors.As(err, &existing) {
		return false
	}
	var networkErr *net.OpError
	return xerrors.As(err, &networkErr) ||
		xerrors.Is(err, io.EOF) || xerrors.Is(err, io.ErrUnexpectedEOF) ||
		pgerrors.IsPgError(err, "08006")
}

func (w *Worker) Stop() {
	if w.keeper != nil {
		w.keeper.Stop()
	}
	if w.slot != nil {
		w.slot.Close()
	}
	if w.publisher != nil {
		w.publisher.Stop()
	}
	if w.conn != nil {
		w.conn.Close()
	}
}

func NewSourceWrapper(
	src *PgSource,
	transferID string,
	objects *model.DataObjects,
	lgr log.Logger,
	registry *stats.SourceStats,
	cp coordinator.Coordinator,
	dbLogSnapshot bool,
) (abstract.Source, error) {
	return newSourceWorker(src, transferID, objects, lgr, registry, cp, dbLogSnapshot, false, nil)
}

func newSourceWorker(
	src *PgSource,
	transferID string,
	objects *model.DataObjects,
	lgr log.Logger,
	registry *stats.SourceStats,
	cp coordinator.Coordinator,
	dbLogSnapshot, isForcedNotTrackedSlot bool,
	walConnOption pgxConnConfigOption,
) (abstract.Source, error) {
	var rollbacks util.Rollbacks
	defer rollbacks.Do()

	worker := &Worker{
		status:        make(chan error),
		src:           src,
		transferID:    transferID,
		logger:        lgr,
		metrics:       registry,
		tableLsns:     make(map[string]uint64),
		cp:            cp,
		publisher:     nil,
		keeper:        nil,
		slot:          nil,
		conn:          nil,
		objects:       objects,
		dbLogSnapshot: dbLogSnapshot,
		walConnOption: walConnOption,
	}
	rollbacks.Add(worker.Stop)

	connConfig, err := MakeConnConfigFromSrc(lgr, src)
	if err != nil {
		return nil, xerrors.Errorf("unable to construct connection config: %w", err)
	}
	conn, err := NewPgConnPool(connConfig, lgr)
	if err != nil {
		return nil, xerrors.Errorf("unable to construct connection pool: %w", err)
	}
	worker.conn = conn
	var slot AbstractSlot
	if isForcedNotTrackedSlot {
		slot = NewNotTrackedSlot(conn, lgr, src)
	} else {
		slot, err = NewSlot(conn, lgr, src, NewTracker(transferID, cp))
		if err != nil {
			return nil, xerrors.Errorf("unable to construct slot watcher: %w", err)
		}
	}
	exist, err := slot.Exist()
	if err != nil {
		return nil, xerrors.Errorf("unable to check slot exist: %w", err)
	}
	if !exist && isAurora(context.Background(), conn, lgr) {
		// Aurora may transiently report a missing slot right after its own failover; re-check once after a pause.
		lgr.Warn("aurora db slot disappear, that's may be a false positive signal, wait 1 minute before retry")
		time.Sleep(time.Minute)
		exist, err = slot.Exist()
		if err != nil {
			return nil, xerrors.Errorf("unable to re-check slot exist: %w", err)
		}
	}
	if !exist {
		registry.Fatal.Inc()
		// We use LsnTrackedSlot only when pg_tm_aux is installed in the source DB.
		if _, tracked := slot.(*LsnTrackedSlot); !tracked {
			return nil, abstract.NewFatalError(coded.Errorf(error_codes.PostgresReplicationSlotNotExistNoTmAux,
				"Replication slot '%s' does not exist and pg_tm_aux extension is not installed", worker.src.SlotID))
		}
		return nil, abstract.NewFatalError(coded.Errorf(error_codes.PostgresReplicationSlotNotExist, "Replication slotID %s does not exist", worker.src.SlotID))
	}
	worker.slot = slot

	keeper, err := NewKeeper(worker.conn, worker.logger, src.KeeperSchema)
	if err != nil {
		worker.logger.Warn("Unable to init keeper", log.Error(err))
		return nil, err
	}
	worker.keeper = keeper
	lgr.Info("Init new pg source")

	rollbacks.Cancel()
	return worker, nil
}
