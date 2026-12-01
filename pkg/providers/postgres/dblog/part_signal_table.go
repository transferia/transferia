package dblog

import (
	"context"

	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/dblog"
	"go.ytsaurus.tech/library/go/core/log"
)

// R records that a part had a usable slot. Losing that slot invalidates
// the WAL history needed to resume an unfinished snapshot.
const slotReadyWatermarkType = "R"

type PartSignalTable = signalTable

// NewPartSignalTable binds the signal table prepared during activation.
func NewPartSignalTable(conn *pgxpool.Pool, logger log.Logger, transferID, schemaName string) *PartSignalTable {
	return &signalTable{conn: conn, logger: logger, transferID: transferID, schemaName: schemaName}
}

// ForPart binds the initialized table to a part's transfer_id.
func (s signalTable) ForPart(scope string) *PartSignalTable {
	s.transferID = scope
	return &s
}

func (s *signalTable) CheckSlotReady(ctx context.Context, table abstract.TableID) (bool, error) {
	return s.hasWatermark(ctx, table, slotReadyWatermarkType)
}

func (s *signalTable) MarkSlotReady(ctx context.Context, table abstract.TableID) error {
	_, err := s.CreateWatermark(ctx, table, slotReadyWatermarkType, nil)
	return err
}

func (s *signalTable) IsComplete(ctx context.Context, table abstract.TableID) (bool, error) {
	return s.hasWatermark(ctx, table, dblog.PartCompleteWatermarkType)
}

// With one active attempt per part, a retry can replace T until C is written.
// Read both markers in one statement so C is checked against the same view as T.
func (s *signalTable) checkTerminalStatus(ctx context.Context, table abstract.TableID, terminalUUID string) (current, complete bool, err error) {
	query := `SELECT count(*) FILTER (WHERE mark_type = $4 AND mark::text = $6) > 0,
					 count(*) FILTER (WHERE mark_type = $5) > 0
			  FROM ` + pgx.Identifier{s.schemaName, SignalTableName}.Sanitize() + `
			  WHERE table_schema = $1 AND table_name = $2 AND transfer_id = $3 AND mark_type IN ($4, $5)`
	err = s.conn.QueryRow(ctx, query, table.Namespace, table.Name, s.transferID,
		dblog.TerminalHighWatermarkType, dblog.PartCompleteWatermarkType, terminalUUID).Scan(&current, &complete)
	if err != nil {
		return false, false, xerrors.Errorf("read DBLog handoff markers for %s: %w", table.Fqtn(), err)
	}
	return current, complete, nil
}

func (s *signalTable) hasWatermark(ctx context.Context, table abstract.TableID, kind string) (bool, error) {
	query := `SELECT EXISTS (SELECT 1 FROM ` + pgx.Identifier{s.schemaName, SignalTableName}.Sanitize() +
		` WHERE table_schema = $1 AND table_name = $2 AND transfer_id = $3 AND mark_type = $4)`
	var exists bool
	if err := s.conn.QueryRow(ctx, query, table.Namespace, table.Name, s.transferID, kind).Scan(&exists); err != nil {
		return false, xerrors.Errorf("read DBLog watermark %s for %s: %w", kind, table.Fqtn(), err)
	}
	return exists, nil
}
