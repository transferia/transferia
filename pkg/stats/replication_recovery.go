package stats

import "github.com/transferia/transferia/library/go/core/metrics"

// NewReplicationAttemptMetricsWithRecovery binds a callback to this attempt's successful data pushes.
func NewReplicationAttemptMetricsWithRecovery(registry metrics.Registry, onSuccessfulDataPush func()) *ReplicationAttemptMetrics {
	attemptMetrics := NewReplicationAttemptMetrics(registry)
	attemptMetrics.onSuccessfulDataPush = onSuccessfulDataPush
	return attemptMetrics
}
