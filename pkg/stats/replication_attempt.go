package stats

import (
	"github.com/transferia/transferia/library/go/core/metrics"
	pendingmetrics "github.com/transferia/transferia/pkg/stats/replication_pending"
	"github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
)

// ReplicationAttemptMetrics shares instrumentation across the sources and sinks of one attempt.
type ReplicationAttemptMetrics struct {
	onSuccessfulDataPush func()
	pending              *pendingmetrics.PendingMeter
	topicConsumerProbes  sourcecheck.TopicConsumerProbes
}

func NewReplicationAttemptMetrics(registry metrics.Registry) *ReplicationAttemptMetrics {
	return &ReplicationAttemptMetrics{
		onSuccessfulDataPush: nil,
		pending:              pendingmetrics.NewPendingMeter(registry),
		topicConsumerProbes:  sourcecheck.TopicConsumerProbes{},
	}
}

func (m *ReplicationAttemptMetrics) BuildSourceStats(registry metrics.Registry) *SourceStats {
	return m.BuildSourceStatsWithCheckTags(registry, nil)
}

func (m *ReplicationAttemptMetrics) BuildSourceStatsWithCheckTags(registry metrics.Registry, checkTags map[string]string) *SourceStats {
	sourceStats := NewSourceStats(registry)
	sourceStats.attempt = m
	if m != nil {
		sourceStats.enableSourceChecks(checkTags)
	}
	return sourceStats
}

func (m *ReplicationAttemptMetrics) Start() func() {
	return m.pending.Start()
}

// RecordSuccessfulDataPush notifies attempt metrics when the sink has written a batch of data.
func (m *ReplicationAttemptMetrics) RecordSuccessfulDataPush() {
	if m != nil && m.onSuccessfulDataPush != nil {
		m.onSuccessfulDataPush()
	}
}
