package dblog

import (
	"context"

	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/dblog"
)

func (s *Snapshot) StartMainRead(
	ctx context.Context,
	onError context.CancelFunc,
	tasks []*abstract.OperationTablePart,
	newSink func(...abstract.SinkOption) (abstract.AsyncSink, error),
) error {
	state, err := ReadSnapshotState(s.cp, s.transfer.ID)
	if err != nil {
		return xerrors.Errorf("read DBLog main reader state: %w", err)
	}
	if state.OperationID == "" {
		return xerrors.Errorf("DBLog main reader operation is not initialized")
	}
	if state.Completed {
		return nil
	}
	if s.restoredTasks != nil {
		// The splitter's table descriptions do not include completion flags.
		tasks = s.restoredTasks
	}
	signal := NewPartSignalTable(s.planner.Conn, s.logger, s.transfer.ID, s.keeperSchema)
	pendingParts := make(map[string]Part, len(tasks))
	hasRestoredCompletedParts := false
	var filter WALFilter
	filter.forwardKeeperDDL = true
	parts := make([]Part, 0, len(tasks))
	walTableIDs := make(map[abstract.TableID]struct{})
	var walTables []string
	for _, task := range tasks {
		part, err := DecodePart(*task.ToTableDescription())
		if err != nil {
			return xerrors.Errorf("decode DBLog main reader part: %w", err)
		}
		if part.OperationID != state.OperationID {
			return xerrors.Errorf("DBLog main reader part operation mismatch")
		}
		parts = append(parts, part)
		scope := s.transfer.ID + "/" + part.ID
		complete, err := signal.ForPart(scope).IsComplete(ctx, part.Table)
		if err != nil {
			return xerrors.Errorf("read DBLog completion for part %s: %w", part.ID, err)
		}
		if complete {
			hasRestoredCompletedParts = true
			if err := filter.AddPart(part); err != nil {
				return xerrors.Errorf("restore completed DBLog part %s: %w", part.ID, err)
			}
		} else if task.Completed {
			return xerrors.Errorf("completed DBLog part %s has no completion marker", part.ID)
		} else {
			pendingParts[scope] = part
		}
		if _, seen := walTableIDs[part.Table]; !seen {
			walTables = append(walTables, part.Table.Fqtn())
			walTableIDs[part.Table] = struct{}{}
		}
	}
	if err := s.planner.ValidateParts(ctx, parts); err != nil {
		return xerrors.Errorf("validate DBLog main reader plan: %w", err)
	}
	persistCompletion := func(ctx context.Context) error {
		for table := range walTableIDs {
			if err := CheckStandaloneTable(ctx, s.planner.Conn, table); err != nil {
				return xerrors.Errorf("validate DBLog plan at snapshot completion: %w", err)
			}
		}
		state.Completed = true
		state.CompletedByOperationID = s.operationID
		return WriteSnapshotState(s.cp, s.transfer.ID, state)
	}
	allPartsComplete := len(pendingParts) == 0
	if allPartsComplete && !s.transfer.SnapshotOnly() {
		// Replication will read the remainder of the canonical slot.
		return persistCompletion(ctx)
	}
	var finalWatermarkUUID string
	if allPartsComplete || (s.transfer.SnapshotOnly() && hasRestoredCompletedParts) {
		finalSignal := signal.ForPart(s.transfer.ID + "/" + state.OperationID)
		mark, err := finalSignal.CreateWatermark(ctx, *SignalTableTableID(s.keeperSchema), dblog.TerminalHighWatermarkType, nil)
		if err != nil {
			return xerrors.Errorf("write DBLog recovery watermark: %w", err)
		}
		finalWatermarkUUID = mark.String()
	}
	sink, err := newSink()
	if err != nil {
		return xerrors.Errorf("create DBLog main sink: %w", err)
	}
	readerCtx, cancel := context.WithCancel(ctx)
	reader, err := s.backend.OpenSnapshotReader(readerCtx, walTables, RoutingRequiresUTF8(parts...))
	if err != nil {
		cancel()
		_ = sink.Close()
		return xerrors.Errorf("initialize DBLog main reader: %w", err)
	}
	mainSink := &mainShardedSink{
		AsyncSink:          sink,
		ctx:                readerCtx,
		keeperSchema:       s.keeperSchema,
		pendingParts:       pendingParts,
		finalWatermarkUUID: finalWatermarkUUID,
		filter:             filter,
		persistCompletion:  persistCompletion,
		partTerminalStatus: func(ctx context.Context, scope string, part Part, terminalUUID string) (bool, bool, error) {
			return signal.ForPart(scope).checkTerminalStatus(ctx, part.Table, terminalUUID)
		},
		terminalErr: nil,
		completed:   false,
		requestStop: reader.Stop,
	}
	s.mainReaderDone = make(chan struct{})
	s.stopMainReader = func() {
		cancel()
		<-s.mainReaderDone
	}
	go func() {
		defer close(s.mainReaderDone)
		defer cancel()
		s.mainReaderErr = reader.Run(mainSink)
		if s.mainReaderErr == nil && ctx.Err() == nil && !mainSink.completed {
			s.mainReaderErr = xerrors.New("DBLog snapshot reader stopped before completion was persisted")
		}
		if !allPartsComplete && s.mainReaderErr != nil && ctx.Err() == nil && onError != nil {
			onError()
		}
	}()
	if allPartsComplete {
		// The loader only logs errors from EndSnapshot, so report replay errors here.
		if err := s.EndSnapshot(ctx); err != nil {
			return xerrors.Errorf("replay DBLog WAL before completing snapshot: %w", err)
		}
	}
	return nil
}

func (s *Snapshot) Close() {
	if s.stopMainReader != nil {
		s.stopMainReader()
	}
	s.backend.Close()
}

func (s *Snapshot) EndSnapshot(ctx context.Context) error {
	if s.mainReaderDone == nil {
		state, err := ReadSnapshotState(s.cp, s.transfer.ID)
		if err != nil {
			return xerrors.Errorf("read DBLog finalization state: %w", err)
		}
		if !state.Completed {
			return xerrors.New("DBLog main reader was not started")
		}
	} else {
		select {
		case <-ctx.Done():
			s.stopMainReader()
		case <-s.mainReaderDone:
		}
		if s.mainReaderErr != nil && (ctx.Err() == nil || !xerrors.Is(s.mainReaderErr, context.Canceled)) {
			return xerrors.Errorf("finish DBLog main reader: %w", s.mainReaderErr)
		}
	}
	return context.Cause(ctx)
}
