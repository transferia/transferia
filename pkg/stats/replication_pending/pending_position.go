package replication_pending

import (
	"cmp"
	"strconv"
	"strings"
)

// PendingPosition identifies work waiting for a source acknowledgement.
type PendingPosition struct {
	stream any
	offset pendingOffset
}

type exactPositionKey struct {
	stream any
	offset uint64
}

type pendingOffset struct {
	number  uint64
	decimal string
}

func (p pendingOffset) compare(other pendingOffset) int {
	if p.decimal == "" && other.decimal == "" {
		return cmp.Compare(p.number, other.number)
	}
	left, right := p.decimal, other.decimal
	if left == "" {
		left = strconv.FormatUint(p.number, 10)
	}
	if right == "" {
		right = strconv.FormatUint(other.number, 10)
	}
	if len(left) != len(right) {
		return cmp.Compare(len(left), len(right))
	}
	return strings.Compare(left, right)
}

// OrderedPosition represents a checkpoint covering offsets through offset,
// inclusive. Offsets may be uint64 or strings of decimal digits. Use a
// comparable stream key or nil for a single stream.
func OrderedPosition[T uint64 | string](stream any, offset T) PendingPosition {
	if decimal, ok := any(offset).(string); ok {
		return PendingPosition{stream: stream, offset: pendingOffset{number: 0, decimal: strings.TrimLeft(decimal, "0")}}
	}
	return PendingPosition{stream: stream, offset: pendingOffset{number: any(offset).(uint64), decimal: ""}}
}

// ExactPosition represents a single independently acknowledged position.
// The stream key must be comparable.
func ExactPosition(stream any, offset uint64) PendingPosition {
	return PendingPosition{stream: exactPositionKey{stream: stream, offset: offset}, offset: pendingOffset{number: 0, decimal: ""}}
}

// ExactKey represents independently acknowledged work identified by key alone.
func ExactKey(key any) PendingPosition {
	return ExactPosition(key, 0)
}
