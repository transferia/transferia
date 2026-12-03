package stats

import (
	"testing"

	"github.com/stretchr/testify/require"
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
		require.Nil(t, preview.TopicConsumerProbes())
		require.Nil(t, preview.WithTags(map[string]string{"preview": "1"}).SourceChecks())
		childPreview := preview.WithSourceCheckTags(map[string]string{"sample": "1"})
		require.Nil(t, childPreview.SourceChecks())
		require.Nil(t, childPreview.TopicConsumerProbes())
		require.Same(t, preview.Count, childPreview.Count)
		source := NewReplicationAttemptMetrics(registry).BuildSourceStats(registry)
		tagged := source.WithTags(map[string]string{"partition": "1"})
		require.Equal(t, installation == env.EnvironmentInternal, source.SourceChecks() != nil)
		require.Equal(t, installation == env.EnvironmentInternal, tagged.SourceChecks() != nil)
		if installation == env.EnvironmentInternal {
			require.NotNil(t, source.TopicConsumerProbes())
			require.Same(t, source.TopicConsumerProbes(), tagged.TopicConsumerProbes())
			another := NewReplicationAttemptMetrics(registry).BuildSourceStats(registry)
			require.NotSame(t, source.TopicConsumerProbes(), another.TopicConsumerProbes())
		} else {
			require.Nil(t, source.TopicConsumerProbes())
		}
	}
}

func TestSourceCheckTagsLeavePublisherCountersShared(t *testing.T) {
	if !env.IsTest() {
		t.Skip("the ya test runner installs the configurable environment provider")
	}
	previous := env.Get()
	t.Cleanup(func() { env.Set(previous) })
	env.Set(env.EnvironmentInternal)
	registry := solomon.NewRegistry(nil)
	attempt := NewReplicationAttemptMetrics(registry)
	root := attempt.BuildSourceStats(registry)
	cluster := attempt.BuildSourceStatsWithCheckTags(registry, map[string]string{"source_cluster": "sas"})
	sample := root.WithSourceCheckTags(map[string]string{"sample": "1"})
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
	require.ElementsMatch(t, []map[string]string{{"source_cluster": "sas"}, {"sample": "1"}}, checked)
}
