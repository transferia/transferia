package stats

import (
	"strings"
	"sync"

	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/pkg/abstract"
	sourcecheck "github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
)

type SourceStats struct {
	attempt       *ReplicationAttemptMetrics
	registry      core_metrics.Registry
	rw            sync.Mutex
	Usage         core_metrics.Gauge
	CompressRatio core_metrics.Gauge
	Read          core_metrics.Gauge
	Extract       core_metrics.Gauge
	Master        core_metrics.Gauge
	DDLError      core_metrics.Counter
	Error         core_metrics.Counter
	Fatal         core_metrics.Counter
	Size          core_metrics.Counter
	Count         core_metrics.Counter
	ChangeItems   core_metrics.Counter
	Parsed        core_metrics.Counter
	Unparsed      core_metrics.Counter
	TransformTime core_metrics.Timer
	DecodeTime    core_metrics.Timer
	PushTime      core_metrics.Timer
	DelayTime     core_metrics.Timer
	tableStat     map[string]*TableStat

	sourceChecksMetrics *sourcecheck.Checks
}

func (s *SourceStats) SourceChecks() *sourcecheck.Checks {
	if s == nil {
		return nil
	}
	return s.sourceChecksMetrics
}

func (s *SourceStats) SourceRows(table string, rows uint64) {
	if abstract.IsSystemTable(table) {
		return
	}
	s.rw.Lock()
	defer s.rw.Unlock()
	table = strings.ReplaceAll(table, "public", "")
	table = strings.ReplaceAll(table, ".", "_")
	table = strings.ReplaceAll(table, "\"", "")
	diff := sourceRows(table, rows)
	if _, ok := s.tableStat[table]; !ok {
		s.tableStat[table] = NewTableMetrics(s.registry, table)
	}
	s.tableStat[table].Source.Set(float64(rows))
	if diff > 0 {
		s.tableStat[table].Diff.Set(100 * diff)
	}
}

func (s *SourceStats) WithTags(tags map[string]string) *SourceStats {
	if s.attempt == nil {
		return NewSourceStats(s.registry.WithTags(tags))
	}
	return s.attempt.BuildSourceStats(s.registry.WithTags(tags))
}

// NewReaderStats creates independent checks for a child reader that shares the source counters.
func (s *SourceStats) NewReaderStats() *SourceStats {
	return s.attempt.BuildSourceStats(s.registry)
}

// RegisteredSourceStats pairs source metrics with the pending reader
// for one source instance.
type RegisteredSourceStats struct {
	*SourceStats
	pending *pendingReader
}

func (s RegisteredSourceStats) StartWaitingForPositionConfirmation(position PendingPosition) {
	s.pending.StartWaitingForPositionConfirmation(position)
}

// StartWaitingForEventConfirmation returns a key for an event that must be
// confirmed independently, even if it shares a source position with other events.
func (s RegisteredSourceStats) StartWaitingForEventConfirmation() *byte {
	if s.pending == nil {
		return nil
	}
	keyForMetrics := new(byte)
	s.StartWaitingForPositionConfirmation(ExactKey(keyForMetrics))
	return keyForMetrics
}

func (s RegisteredSourceStats) ConfirmPosition(position PendingPosition) {
	s.pending.Confirm(position)
}

func (s RegisteredSourceStats) RecordDelivery(position PendingPosition) {
	s.pending.RecordDelivery(position)
}

// Close unregisters the source's pending reader.
func (s RegisteredSourceStats) Close() {
	s.pending.Close()
	s.SourceStats.Close()
}

// BuildRegisteredSourceStats registers a new reader in the worker's meter.
// The source closes the reader when it stops.
func (s *SourceStats) BuildRegisteredSourceStats() RegisteredSourceStats {
	return s.buildRegisteredSourceStats(false)
}

// BuildRegisteredSourceStatsWithDeliveryTracking tracks delivery and checkpoint
// separately for sources that observe successful delivery before confirmation.
func (s *SourceStats) BuildRegisteredSourceStatsWithDeliveryTracking() RegisteredSourceStats {
	return s.buildRegisteredSourceStats(true)
}

func (s *SourceStats) buildRegisteredSourceStats(trackDelivery bool) RegisteredSourceStats {
	var pending *pendingReader
	if s != nil && s.attempt != nil && s.attempt.pending != nil {
		if trackDelivery {
			pending = s.attempt.pending.NewReaderWithDeliveryTracking()
		} else {
			pending = s.attempt.pending.NewReader()
		}
	}
	return RegisteredSourceStats{SourceStats: s, pending: pending}
}

func (s *SourceStats) Close() {
	s.SourceChecks().Close()
}

func NewSourceStats(registry core_metrics.Registry) *SourceStats {
	return &SourceStats{
		attempt:       nil,
		registry:      registry,
		rw:            sync.Mutex{},
		tableStat:     map[string]*TableStat{},
		DDLError:      registry.Counter("publisher.consumer.ddl_error"),
		Error:         registry.Counter("publisher.consumer.error"),
		Fatal:         registry.Counter("publisher.consumer.fatal"),
		Usage:         registry.Gauge("publisher.consumer.log_usage_bytes"),
		Read:          registry.Gauge("publisher.consumer.read_bytes"),
		CompressRatio: registry.Gauge("publisher.consumer.compress_ratio"),
		Extract:       registry.Gauge("publisher.consumer.extracted_bytes"),
		Master:        registry.Gauge("publisher.consumer.active"),
		Size:          registry.Counter("publisher.data.bytes"),
		Count:         registry.Counter("publisher.data.transactions"),
		ChangeItems:   registry.Counter("publisher.data.changeitems"),
		Parsed:        registry.Counter("publisher.data.parsed_rows"),
		Unparsed:      registry.Counter("publisher.data.unparsed_rows"),
		TransformTime: registry.Timer("publisher.time.transform_ms"),
		DecodeTime:    registry.Timer("publisher.time.parse_ms"),
		PushTime:      registry.Timer("publisher.time.push_ms"),
		DelayTime:     registry.Timer("publisher.time.delay_ms"),

		sourceChecksMetrics: nil,
	}
}
