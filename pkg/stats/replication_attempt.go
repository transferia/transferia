package stats

import (
	"github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/pkg/config/env"
	pendingmetrics "github.com/transferia/transferia/pkg/stats/replication_pending"
	sourcecheck "github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
)

// ReplicationAttemptMetrics shares instrumentation across the sources and sinks of one attempt.
type ReplicationAttemptMetrics struct {
	onSuccessfulDataPush func()
	pending              *pendingmetrics.PendingMeter
	sourceChecks         *sourcecheck.Meter
}

func NewReplicationAttemptMetrics(registry metrics.Registry) *ReplicationAttemptMetrics {
	var sourceChecks *sourcecheck.Meter
	if env.In(env.EnvironmentInternal) {
		sourceChecks = sourcecheck.NewMeter(registry)
	}
	return &ReplicationAttemptMetrics{
		sourceChecks:         sourceChecks,
		onSuccessfulDataPush: nil,
		pending:              pendingmetrics.NewPendingMeter(registry),
	}
}

func (m *ReplicationAttemptMetrics) BuildSourceStats(registry metrics.Registry) *SourceStats {
	sourceStats := NewSourceStats(registry)
	sourceStats.attempt = m
	if m != nil {
		sourceStats.sourceChecksMetrics = m.sourceChecks.NewChecks()
	}
	return sourceStats
}

// SetWorkerPartitionAssignments records the count after partitioned strategy
// reconciliation. Use -1 while assignments are being reconciled.
func (m *ReplicationAttemptMetrics) SetWorkerPartitionAssignments(count int) {
	if m != nil {
		m.sourceChecks.SetWorkerPartitionAssignments(count)
	}
}

func (m *ReplicationAttemptMetrics) Start() func() {
	stopPending := m.pending.Start()
	return func() {
		m.sourceChecks.Close()
		stopPending()
	}
}

// RecordSuccessfulDataPush notifies attempt metrics when the sink has written a batch of data.
func (m *ReplicationAttemptMetrics) RecordSuccessfulDataPush() {
	if m != nil && m.onSuccessfulDataPush != nil {
		m.onSuccessfulDataPush()
	}
}
