package mysql

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/cenkalti/backoff/v4"
	mysql_driver "github.com/go-sql-driver/mysql"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/stats"
	"go.ytsaurus.tech/library/go/core/log"
)

type binlogDelivery interface {
	DeliverDDL(abstract.ChangeItem, string, []abstract.TableID) error
	PushBatch([]abstract.ChangeItem) error
	IsStopError(error) bool
	Finish(<-chan flushResult) error
}

type flushResult struct {
	pushErr       error
	checkpointErr error
}

type standardDelivery struct {
	sink            abstract.AsyncSink
	queue           *binlogQueue
	ctx             context.Context
	interval        time.Duration
	logger          log.Logger
	metrics         stats.RegisteredSourceStats
	gtidReplication bool
}

var _ binlogDelivery = (*standardDelivery)(nil)

func (d *standardDelivery) DeliverDDL(ddl abstract.ChangeItem, _ string, _ []abstract.TableID) error {
	for !d.queue.empty() {
		select {
		case <-d.ctx.Done():
			return xerrors.New("handler is closed")
		case <-time.After(d.interval):
		}
	}
	if d.ctx.Err() != nil {
		return xerrors.New("handler is closed")
	}
	err := <-d.sink.AsyncPush([]abstract.ChangeItem{ddl})
	if err == nil {
		return nil
	}
	d.metrics.Error.Inc()
	var serverErr *mysql_driver.MySQLError
	if xerrors.As(err, &serverErr) && serverErr.Number >= 1000 && serverErr.Number < 2000 {
		d.metrics.DDLError.Inc()
		d.logger.Warn("Unable to apply ddl", log.Error(err))
		return nil
	}
	return xerrors.Errorf("sinker push failed: %w", err)
}

// Bytes and decoded JSON are the mutable values emitted by the MySQL decoder.
func cloneBinlogValue(value any) any {
	switch v := value.(type) {
	case []byte:
		return slices.Clone(v)
	case []any:
		return cloneBinlogValues(v)
	case map[string]any:
		result := maps.Clone(v)
		for k, elem := range v {
			result[k] = cloneBinlogValue(elem)
		}
		return result
	default:
		return value
	}
}

func cloneBinlogValues(values []any) []any {
	result := slices.Clone(values)
	for i, value := range values {
		result[i] = cloneBinlogValue(value)
	}
	return result
}

// Transformers may rewrite values in place, even when the sink later fails.
// Keep the original batch for retries and share only immutable schema metadata.
func cloneBinlogItems(items []abstract.ChangeItem) []abstract.ChangeItem {
	attempt := slices.Clone(items)
	for i := range attempt {
		item := &attempt[i]
		item.ColumnNames = slices.Clone(item.ColumnNames)
		item.ColumnValues = cloneBinlogValues(item.ColumnValues)
		item.OldKeys.KeyNames = slices.Clone(item.OldKeys.KeyNames)
		item.OldKeys.KeyTypes = slices.Clone(item.OldKeys.KeyTypes)
		item.OldKeys.KeyValues = cloneBinlogValues(item.OldKeys.KeyValues)
	}
	return attempt
}

func (d *standardDelivery) PushBatch(items []abstract.ChangeItem) error {
	retries := backoff.WithMaxRetries(backoff.NewExponentialBackOff(), 3)
	var pushErr error
	err := backoff.Retry(func() error {
		attempt := cloneBinlogItems(items)
		if err := d.ctx.Err(); err != nil {
			return xerrors.Errorf("publisher stopped before push: %w", err)
		}
		pushErr = <-d.sink.AsyncPush(attempt)
		if pushErr == nil {
			return nil
		}
		d.logger.Warn("unable to push", log.Error(pushErr))
		if abstract.IsFatal(pushErr) {
			return backoff.Permanent(pushErr)
		}
		return xerrors.Errorf("push async failed: %w", pushErr)
	}, backoff.WithContext(retries, d.ctx))
	// WithContext returns the cancellation error even if the sink already failed.
	if pushErr != nil && d.ctx.Err() != nil {
		return xerrors.Errorf("push failed during shutdown: %w", pushErr)
	}
	return err
}

func (d *standardDelivery) IsStopError(err error) bool {
	return !d.gtidReplication && d.ctx.Err() != nil && !abstract.IsFatal(err)
}

func (d *standardDelivery) Finish(finished <-chan flushResult) error {
	var result flushResult
	select {
	case result = <-finished:
	case <-d.ctx.Done():
		// Push can call Stop and wait for Run. Don't wait for it here,
		// but preserve any error the flusher published before Stop.
		select {
		case result = <-finished:
		default:
		}
	}
	if result.pushErr == context.Canceled {
		return nil
	}
	return result.pushErr
}

func (p *publisher) flusher() flushResult {
	h := p.handler
	readCtx := p.canal.Ctx()
	var stopped flushResult
	lastTxID := ""
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	// If a slow push outlives the reader, a heartbeat may also be ready.
	// Finish the acknowledged batch without starting another one.
	for readCtx.Err() == nil {
		select {
		case <-ticker.C:
			if h.queue.appendHeartbeat(p.gtidReplication, lastTxID) {
				h.metrics.ChangeItems.Inc()
			}
		default:
		}
		h.metrics.Master.Set(1)
		batch, ok := h.queue.take()
		if !ok {
			select {
			case <-readCtx.Done():
				return stopped
			case <-time.After(h.config.ReplicationFlushInterval):
				continue
			}
		}

		start := time.Now()
		if err := h.delivery.PushBatch(batch.items); err != nil {
			if err != context.Canceled {
				p.logger.Error("Unable to sink", log.Error(err))
			}
			return flushResult{pushErr: err, checkpointErr: nil}
		}
		h.metrics.PushTime.RecordDuration(time.Since(start))
		// Stop prevents new pushes, but an acknowledged batch still needs its checkpoint.
		if err := p.commitBatch(batch); err != nil {
			p.logger.Error("Unable to commit offset", log.Error(err))
			return flushResult{pushErr: nil, checkpointErr: err}
		}
		lastTxID = batch.lastTxID
	}
	return stopped
}

func (p *publisher) commitBatch(batch binlogBatch) error {
	retries := backoff.WithMaxRetries(backoff.NewExponentialBackOff(), 5)
	err := backoff.Retry(func() error {
		var storeErr error
		if batch.gtid != nil {
			storeErr = p.tracker.StoreGtidset(batch.gtid)
		} else {
			storeErr = p.tracker.Store(batch.position.Name, uint64(batch.position.Pos))
		}
		return storeErr
	}, retries)
	if err != nil {
		return xerrors.Errorf("unable to commit offset: %w", err)
	}
	lsn := CalculateLSN(batch.position.Name, uint64(batch.position.Pos))
	p.handler.metrics.ConfirmPosition(stats.OrderedPosition(nil, lsn))
	return nil
}
