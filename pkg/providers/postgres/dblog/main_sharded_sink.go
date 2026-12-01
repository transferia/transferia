package dblog

import (
	"context"
	"slices"
	"time"

	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/util"
)

type mainShardedSink struct {
	abstract.AsyncSink
	ctx                context.Context
	keeperSchema       string
	pendingParts       map[string]Part
	finalWatermarkUUID string
	filter             WALFilter
	persistCompletion  func(context.Context) error
	partTerminalStatus func(ctx context.Context, scope string, part Part, terminalUUID string) (current, complete bool, err error)
	terminalErr        error
	completed          bool
	requestStop        func()
}

func (s *mainShardedSink) AsyncPush(items []abstract.ChangeItem) chan error {
	// Process synchronously in the publisher's push loop so the next batch
	// sees the updated ownership or the terminal result.
	if s.terminalErr == nil {
		s.terminalErr = s.applyBatch(items)
	}
	return util.MakeChanWithError(s.terminalErr)
}

func (s *mainShardedSink) applyBatch(items []abstract.ChangeItem) error {
	start := 0
	for i := range items {
		scope, table, terminalUUID, terminal := ReadTerminalWatermark(&items[i], s.keeperSchema)
		if !terminal {
			continue
		}
		if s.finalWatermarkUUID != "" && terminalUUID == s.finalWatermarkUUID {
			s.finalWatermarkUUID = ""
		}
		part, pending := s.pendingParts[scope]
		if !pending || part.Table != table {
			continue
		}
		if err := s.apply(items[start:i]); err != nil {
			return xerrors.Errorf("apply WAL before DBLog boundary %d: %w", items[i].LSN, err)
		}
		if err := s.waitForPartCompletion(scope, part, terminalUUID); err != nil {
			return xerrors.Errorf("complete DBLog handoff at %d: %w", items[i].LSN, err)
		}
		start = i + 1
	}
	// Polling may push several batches from a single window. Deliver the tail even
	// after the last handoff; the publisher will commit the window after the push.
	if err := s.apply(items[start:]); err != nil {
		return err
	}
	if s.completed || len(s.pendingParts) != 0 || s.finalWatermarkUUID != "" {
		return nil
	}
	if err := s.persistCompletion(s.ctx); err != nil {
		return xerrors.Errorf("persist DBLog snapshot completion: %w", err)
	}
	s.completed = true
	s.requestStop()
	return nil
}

func (s *mainShardedSink) waitForPartCompletion(scope string, part Part, terminalUUID string) error {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		current, complete, err := s.partTerminalStatus(s.ctx, scope, part, terminalUUID)
		if err != nil {
			return xerrors.Errorf("read handoff state for part %s: %w", part.ID, err)
		}
		if !current {
			return nil
		}
		if complete {
			break
		}
		select {
		case <-s.ctx.Done():
			return s.ctx.Err()
		case <-ticker.C:
		}
	}
	if err := s.filter.AddPart(part); err != nil {
		return xerrors.Errorf("activate completed DBLog part %s: %w", part.ID, err)
	}
	delete(s.pendingParts, scope)
	return nil
}

func (s *mainShardedSink) apply(items []abstract.ChangeItem) error {
	items = slices.DeleteFunc(items, func(item abstract.ChangeItem) bool { return item.IsSystemTable() })
	changes, err := s.filter.Normalize(s.ctx, items)
	if err != nil {
		return xerrors.Errorf("reconcile DBLog destination batch: %w", err)
	}
	if len(changes) == 0 {
		return nil
	}
	select {
	case err := <-s.AsyncSink.AsyncPush(changes):
		if err != nil {
			return xerrors.Errorf("apply DBLog destination batch: %w", err)
		}
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}
