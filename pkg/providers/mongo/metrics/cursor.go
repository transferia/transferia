package metrics

import (
	"context"
	"time"

	"github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
)

// CursorCheck tracks server responses seen by one database change stream or the oplog reader.
type CursorCheck struct {
	check *sourcecheck.Check
}

func RegisterCursor(checks *sourcecheck.Checks, database string) CursorCheck {
	if database == "" {
		return CursorCheck{check: checks.RegisterSource()}
	}
	return CursorCheck{check: checks.RegisterPartition(sourcecheck.Partition{Database: database, Topic: "", Partition: "change_stream"})}
}

func (m CursorCheck) Close() {
	m.check.Close()
}

// RecordFind observes a successful oplog query, including an empty result.
func (m CursorCheck) RecordFind() {
	m.check.RecordResponse()
}

// Both mongo.Cursor and mongo.ChangeStream support these read operations.
type cursor interface {
	Next(context.Context) bool
	TryNext(context.Context) bool
	RemainingBatchLength() int
	ID() int64
	Err() error
}

func (m CursorCheck) Next(ctx context.Context, stream cursor) bool {
	// Consuming documents already buffered by the driver gives no new observation of the server.
	if m.check == nil || stream.RemainingBatchLength() > 0 {
		return stream.Next(ctx)
	}
	for {
		nextGetMore := time.Now().Add(time.Second)
		ok := stream.TryNext(ctx)
		if !ok && (stream.Err() != nil || stream.ID() == 0 || ctx.Err() != nil) {
			return false
		}
		// An empty getMore with a live cursor is a successful server response.
		m.check.RecordResponse()
		if ok {
			return true
		}
		// A broker can return an empty batch before its await timeout.
		if delay := time.Until(nextGetMore); delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return false
			case <-timer.C:
			}
		}
	}
}

// ChangeStreamCursor consumes the initial batch returned by Watch before timing getMore.
type ChangeStreamCursor struct {
	check      CursorCheck
	stream     cursor
	firstBatch bool
}

func (m CursorCheck) ChangeStream(stream cursor) *ChangeStreamCursor {
	return &ChangeStreamCursor{check: m, stream: stream, firstBatch: m.check != nil}
}

func (m *ChangeStreamCursor) Next(ctx context.Context) bool {
	if m.firstBatch {
		m.firstBatch = false
		if m.stream.TryNext(ctx) {
			return true
		}
		if m.stream.Err() != nil || m.stream.ID() == 0 || ctx.Err() != nil {
			return false
		}
	}
	return m.check.Next(ctx, m.stream)
}
