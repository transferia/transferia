package stats

import pending "github.com/transferia/transferia/pkg/stats/replication_pending"

type PendingPosition = pending.PendingPosition

type pendingReader = pending.PendingReader

func OrderedPosition[T uint64 | string](stream any, offset T) PendingPosition {
	return pending.OrderedPosition(stream, offset)
}

func ExactPosition(stream any, offset uint64) PendingPosition {
	return pending.ExactPosition(stream, offset)
}

func ExactKey(key any) PendingPosition {
	return pending.ExactKey(key)
}
