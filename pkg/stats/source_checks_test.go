package stats

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	dt_metrics "github.com/transferia/transferia/internal/metrics"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/pkg/config/env"
)

func TestSourceChecksOnlyInInternalInstallation(t *testing.T) {
	if !env.IsTest() {
		t.Skip("the ya test runner installs the configurable environment provider")
	}
	previous := env.Get()
	t.Cleanup(func() { env.Set(previous) })
	registry := solomon.NewRegistry(nil)
	for _, installation := range []env.Environment{env.EnvironmentRU, env.EnvironmentInternal} {
		env.Set(installation)
		preview := NewSourceStats(registry)
		require.Nil(t, preview.SourceChecks())
		require.Nil(t, preview.WithTags(map[string]string{"preview": "1"}).SourceChecks())
		childPreview := preview.NewReaderStats()
		require.Nil(t, childPreview.SourceChecks())
		require.Same(t, preview.Count, childPreview.Count)
		source := NewReplicationAttemptMetrics(registry).BuildSourceStats(registry)
		tagged := source.WithTags(map[string]string{"partition": "1"})
		require.Equal(t, installation == env.EnvironmentInternal, source.SourceChecks() != nil)
		require.Equal(t, installation == env.EnvironmentInternal, tagged.SourceChecks() != nil)
	}
}

func TestWorkerSourceChecksLeavePublisherCountersShared(t *testing.T) {
	if !env.IsTest() {
		t.Skip("the ya test runner installs the configurable environment provider")
	}
	previous := env.Get()
	t.Cleanup(func() { env.Set(previous) })
	env.Set(env.EnvironmentInternal)
	registry := solomon.NewRegistry(nil)
	attempt := NewReplicationAttemptMetrics(registry)
	root := attempt.BuildSourceStats(registry)
	cluster := attempt.BuildSourceStats(registry)
	sample := root.NewReaderStats()
	for _, reader := range []*SourceStats{cluster, sample} {
		reader.Count.Inc()
		reader.SourceChecks().RegisterSource().RecordResponse()
		defer reader.Close()
	}
	got, err := registry.Gather()
	require.NoError(t, err)
	var checked []map[string]string
	for _, metric := range got.List() {
		switch metric.Name() {
		case "publisher.data.transactions":
			require.Empty(t, metric.Labels())
			require.EqualValues(t, 2, metric.Value())
		case "replication.source_checked_at":
			checked = append(checked, metric.Labels())
		}
	}
	require.Len(t, checked, 1)
	require.Equal(t, map[string]string{"unconfirmed": "0"}, checked[0])
}

func TestWorkerSourceChecksPrometheus(t *testing.T) {
	if !env.IsTest() {
		t.Skip("the ya test runner installs the configurable environment provider")
	}
	previous := env.Get()
	t.Cleanup(func() { env.Set(previous) })
	env.Set(env.EnvironmentInternal)
	synctest.Test(t, func(t *testing.T) {
		registry, processed := dt_metrics.NewPrometheusRegistryWithNameProcessor()
		attempt := NewReplicationAttemptMetrics(processed)
		first := attempt.BuildSourceStats(processed).SourceChecks().RegisterSource()
		second := attempt.BuildSourceStats(processed).SourceChecks().RegisterSource()
		snapshot := func() map[string]float64 {
			metrics, err := registry.Gather()
			require.NoError(t, err)
			values := make(map[string]float64)
			for _, family := range metrics {
				if family.GetName() != "replication_source_checked_at" {
					continue
				}
				for _, metric := range family.GetMetric() {
					require.Len(t, metric.GetLabel(), 1)
					label := metric.GetLabel()[0]
					require.Equal(t, "unconfirmed", label.GetName())
					values[label.GetValue()] = metric.GetGauge().GetValue()
				}
			}
			return values
		}
		require.Equal(t, map[string]float64{"0": 0}, snapshot())
		first.RecordResponse()
		start := float64(time.Now().Unix())
		require.Equal(t, map[string]float64{"0": start, "1": 0}, snapshot())
		time.Sleep(time.Second)
		second.RecordResponse()
		require.Equal(t, map[string]float64{"0": start}, snapshot())
		first.Close()
		require.Equal(t, map[string]float64{"0": start + 1}, snapshot())
		second.Close()
		require.Empty(t, snapshot())
	})
}
