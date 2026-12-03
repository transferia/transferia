package metrics

import (
	"time"

	"github.com/transferia/transferia/pkg/stats"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// Pending contains the metric keys represented by one Mongo event.
type Pending []*pendingKey

type pendingKey struct {
	key      *byte
	position primitive.Timestamp
	since    time.Time
}

// SetOplogPosition records the position before the watcher caps its checkpoint.
func (p Pending) SetOplogPosition(position primitive.Timestamp) {
	for _, key := range p {
		key.position = position
	}
}

func (p Pending) checkpointPosition(position primitive.Timestamp) primitive.Timestamp {
	for _, key := range p {
		if key.position.Compare(position) > 0 {
			position = key.position
		}
	}
	return position
}

func (p *Pending) Start(sourceStats stats.RegisteredSourceStats) {
	if len(*p) == 0 {
		since := time.Now()
		if key := sourceStats.StartWaitingForEventConfirmation(); key != nil {
			*p = Pending{&pendingKey{key: key, position: primitive.Timestamp{}, since: since}}
		}
	}
}

func (p Pending) Merge(other Pending) Pending {
	return append(p, other...)
}

func (p Pending) Confirm(sourceStats stats.RegisteredSourceStats) {
	for _, key := range p {
		sourceStats.ConfirmPosition(stats.ExactKey(key.key))
	}
}

type event[Unit comparable] struct {
	unit     Unit
	position primitive.Timestamp
	pending  Pending
}

// A sealed range has a fixed end, so new deliveries cannot keep it pending.
type deliveredRange struct {
	end    primitive.Timestamp
	oldest *pendingKey
}

type deliveredRanges struct {
	sealed deliveredRange
	open   deliveredRange
}

// Delivery owns the pending work in the writer's current push and the work
// delivered by that writer which still needs a saved checkpoint.
type Delivery[Unit comparable] struct {
	stats     stats.RegisteredSourceStats
	batch     []event[Unit]
	delivered map[Unit]deliveredRanges
	saved     map[Unit]primitive.Timestamp
}

func NewDelivery[Unit comparable](sourceStats stats.RegisteredSourceStats) *Delivery[Unit] {
	return &Delivery[Unit]{stats: sourceStats, batch: nil, delivered: make(map[Unit]deliveredRanges), saved: make(map[Unit]primitive.Timestamp)}
}

func (d *Delivery[Unit]) Buffer(unit Unit, position primitive.Timestamp, pending Pending) {
	if len(pending) != 0 {
		d.batch = append(d.batch, event[Unit]{unit: unit, position: position, pending: pending})
	}
}

func (d *Delivery[Unit]) Pushed() {
	for _, e := range d.batch {
		d.Processed(e.unit, e.position, e.pending)
	}
	clear(d.batch)
	d.batch = d.batch[:0]
}

func (d *Delivery[Unit]) Processed(unit Unit, position primitive.Timestamp, pending Pending) {
	if len(pending) == 0 {
		return
	}
	position = pending.checkpointPosition(position)
	if position.Compare(d.saved[unit]) <= 0 {
		pending.Confirm(d.stats)
		return
	}
	ranges := d.delivered[unit]
	for _, key := range pending {
		if ranges.open.oldest == nil {
			ranges.open.oldest = key
		} else if key.since.Before(ranges.open.oldest.since) {
			d.stats.ConfirmPosition(stats.ExactKey(ranges.open.oldest.key))
			ranges.open.oldest = key
		} else {
			d.stats.ConfirmPosition(stats.ExactKey(key.key))
		}
	}
	if position.Compare(ranges.open.end) > 0 {
		ranges.open.end = position
	}
	if ranges.sealed.oldest == nil {
		ranges.sealed, ranges.open = ranges.open, deliveredRange{end: primitive.Timestamp{}, oldest: nil}
	}
	d.delivered[unit] = ranges
}

func (d *Delivery[Unit]) CheckpointSaved(unit Unit, position primitive.Timestamp) {
	if position == d.saved[unit] {
		return
	}
	d.saved[unit] = position
	ranges := d.delivered[unit]
	if ranges.open.oldest != nil && ranges.open.end.Compare(position) <= 0 {
		d.stats.ConfirmPosition(stats.ExactKey(ranges.open.oldest.key))
		ranges.open = deliveredRange{end: primitive.Timestamp{}, oldest: nil}
		d.delivered[unit] = ranges
	}
	if ranges.sealed.oldest == nil || ranges.sealed.end.Compare(position) > 0 {
		return
	}

	// Hold the oldest key of each range until its entire range is checkpointed.
	// This can overestimate the age after a partial checkpoint.
	d.stats.ConfirmPosition(stats.ExactKey(ranges.sealed.oldest.key))
	if ranges.open.oldest == nil {
		delete(d.delivered, unit)
		return
	}
	d.delivered[unit] = deliveredRanges{sealed: ranges.open, open: deliveredRange{end: primitive.Timestamp{}, oldest: nil}}
}
