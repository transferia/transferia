package mysql

import (
	"context"
	"hash/fnv"
	"strconv"
	"sync"
	"time"

	mysql_driver "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/format"
	"go.ytsaurus.tech/library/go/core/log"
)

// A checkpoint is published only on OnPosSynced, after both the position and
// the GTID of a complete transaction are known.
type binlogQueue struct {
	mu       sync.Mutex
	items    []abstract.ChangeItem
	size     uint32
	position mysql_driver.Position
	gtid     mysql_driver.GTIDSet
}

type binlogBatch struct {
	items    []abstract.ChangeItem
	position mysql_driver.Position
	gtid     mysql_driver.GTIDSet
	lastTxID string
}

func (q *binlogQueue) syncPosition(pos mysql_driver.Position, set mysql_driver.GTIDSet) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.position = pos
	// Canal passes a snapshot of the set, independent of subsequent updates.
	q.gtid = set
}

func (q *binlogQueue) enqueue(items []abstract.ChangeItem, size uint32) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.items = append(q.items, items...)
	q.size += size
}

func (q *binlogQueue) waitForCapacity(ctx context.Context, limit uint32, logger log.Logger) error {
	start := time.Now()
	throttled := false
	for {
		if ctx.Err() != nil {
			return xerrors.New("handler is closed")
		}
		q.mu.Lock()
		size := q.size
		q.mu.Unlock()
		if size < limit {
			if throttled {
				logger.Infof("throttled for %v", time.Since(start))
			}
			return nil
		}
		if !throttled {
			logger.Infof("too big buffer, throttle read (%v / %v)", format.SizeUInt32(size), format.SizeUInt32(limit))
			throttled = true
		}
		select {
		case <-ctx.Done():
			return xerrors.New("handler is closed")
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (q *binlogQueue) empty() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items) == 0
}

func (q *binlogQueue) take() (binlogBatch, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) == 0 {
		var empty binlogBatch
		return empty, false
	}
	batch := binlogBatch{
		items: q.items, position: q.position, gtid: q.gtid,
		lastTxID: q.items[len(q.items)-1].TxID,
	}
	q.items = nil
	q.size = 0
	return batch, true
}

func (q *binlogQueue) appendHeartbeat(gtidReplication bool, previous string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.position.Name == "" {
		return false
	}
	sequence := q.position.Pos
	txID := strconv.FormatUint(uint64(sequence), 10)
	if gtidReplication {
		if q.gtid == nil || len(q.items) > 0 || q.gtid.String() == previous {
			return false
		}
		txID = q.gtid.String()
		hash := fnv.New32()
		_, _ = hash.Write([]byte(txID))
		sequence = hash.Sum32()
	}
	lsn := CalculateLSN(q.position.Name, uint64(q.position.Pos))
	q.items = append(q.items, abstract.MakeTxDone(sequence, lsn, time.Now(), previous, txID))
	return true
}
