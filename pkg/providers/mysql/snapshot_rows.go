package mysql

import (
	"context"
	"fmt"
	"time"

	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/changeitem"
	mysql_unmarshaller_snapshot "github.com/transferia/transferia/pkg/providers/mysql/unmarshaller/snapshot"
	"github.com/transferia/transferia/pkg/stats"
	"github.com/transferia/transferia/pkg/util"
	"github.com/transferia/transferia/pkg/util/size"
	"go.ytsaurus.tech/library/go/core/log"
)

type snapshotRowDecoder func([]any, []abstract.ColSchema) ([]any, error)

func (s *Storage) snapshotRowDecoder() snapshotRowDecoder {
	if s.IsHomo {
		return mysql_unmarshaller_snapshot.UnmarshalHomo
	}
	return mysql_unmarshaller_snapshot.UnmarshalHetero
}

func configureReadSession(ctx context.Context, tx Queryable, location *time.Location) error {
	if _, err := tx.ExecContext(ctx, "set net_read_timeout=3600;"); err != nil {
		return xerrors.Errorf("Unable to set net_read_timeout=3600: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "set net_write_timeout=3600;"); err != nil {
		return xerrors.Errorf("Unable to set net_write_timeout=3600: %w", err)
	}
	timezone := timezoneOffset(location)
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("set time_zone = '%s';", timezone)); err != nil {
		return xerrors.Errorf("unable to set session timezone %s: %w", timezone, err)
	}
	return nil
}

// The caller owns the result set and checks rows.Err after reading.
func readRowsAndPushByChunks(
	location *time.Location,
	rows sqlRows,
	st time.Time,
	table abstract.TableDescription,
	tableSchema *abstract.TableSchema,
	colNameToColTypeName map[string]string,
	chunkSize uint64,
	lsn uint64,
	decode snapshotRowDecoder,
	metrics *stats.SourceStats,
	pusher abstract.Pusher) error {

	colsNames := makeArrColsNames(tableSchema.Columns())

	values, err := prepareArrayWithTypes(rows, colNameToColTypeName, location)
	if err != nil {
		return xerrors.Errorf("unable to prepare row values: %w", err)
	}

	inflight := make([]abstract.ChangeItem, 0)
	inflightSize := uint64(0)
	for rows.Next() {
		err := rows.Scan(values...)
		if err != nil {
			msg := "unable to scan row values"
			logger.Log.Error(msg, log.Error(err))
			return xerrors.Errorf("%v: %w", msg, err)
		}
		readValuesSize := util.DeepSizeof(values)
		inflightSize += readValuesSize
		if metrics != nil {
			metrics.Size.Add(int64(readValuesSize))
		}

		columnValues, err := decode(values, tableSchema.Columns())
		if err != nil {
			return xerrors.Errorf("failed to unmarshal a row from MySQL resultset for table %s: %w", table.Fqtn(), err)
		}

		inflight = append(inflight, abstract.ChangeItem{
			ID:               0,
			LSN:              lsn,
			CommitTime:       uint64(st.UnixNano()),
			Counter:          0,
			Kind:             abstract.InsertKind,
			Schema:           table.Schema,
			Table:            table.Name,
			PartID:           "",
			ColumnNames:      colsNames,
			ColumnValues:     columnValues,
			TableSchema:      tableSchema,
			OldKeys:          abstract.EmptyOldKeys(),
			Size:             abstract.RawEventSize(readValuesSize),
			TxID:             "",
			Query:            "",
			QueueMessageMeta: changeitem.QueueMessageMeta{TopicName: "", PartitionNum: 0, Offset: 0, Index: 0, SourcePositionV2: nil},
		})
		if uint64(len(inflight)) >= chunkSize || inflightSize >= 16*size.MiB {
			if err := pushSnapshotBatch(inflight, metrics, pusher); err != nil {
				return xerrors.Errorf("snapshot batch for table %s: %w", table.Fqtn(), err)
			}
			inflight = nil
			inflightSize = 0
		}
	}
	return pushSnapshotBatch(inflight, metrics, pusher)
}

func pushSnapshotBatch(items []abstract.ChangeItem, metrics *stats.SourceStats, pusher abstract.Pusher) error {
	if len(items) == 0 {
		return nil
	}
	if metrics != nil {
		metrics.ChangeItems.Add(int64(len(items)))
	}
	if err := pusher(items); err != nil {
		return xerrors.Errorf("unable to push changes: %w", err)
	}
	return nil
}
