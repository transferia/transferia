package sourcecheck

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
)

func TestWorkerAssignmentsAcrossSessions(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	meter := NewMeter(registry)
	readAssignments := func() []float64 {
		snapshot, err := registry.Gather()
		require.NoError(t, err)
		var values []float64
		for _, metric := range snapshot.List() {
			if metric.Name() == "replication.source_partitions_assigned" {
				values = append(values, metric.Value().(float64))
			}
		}
		return values
	}
	require.Empty(t, readAssignments(), "sources without session instrumentation must not report zero")
	first := meter.NewChecks().NewAssignmentSession()
	require.Equal(t, []float64{-1}, readAssignments())
	first.Set(0)
	require.Equal(t, []float64{0}, readAssignments())
	secondChecks := meter.NewChecks()
	second := secondChecks.NewAssignmentSession()
	require.Equal(t, []float64{-1}, readAssignments())
	second.Set(3)
	first.Set(2)
	require.Equal(t, []float64{5}, readAssignments())
	first.Set(0)
	require.Equal(t, []float64{3}, readAssignments())
	secondChecks.Close()
	require.Equal(t, []float64{0}, readAssignments())
	second.Set(10)
	require.Equal(t, []float64{0}, readAssignments())
	first.Close()
	require.Equal(t, []float64{-1}, readAssignments())
	third := meter.NewChecks().NewAssignmentSession()
	third.Set(1)
	meter.SetWorkerPartitionAssignments(0)
	third.Set(5)
	require.Nil(t, meter.NewChecks().NewAssignmentSession(), "strategy already knows all assignments")
	require.Equal(t, []float64{0}, readAssignments())
	meter.SetWorkerPartitionAssignments(2)
	third.Close()
	require.Equal(t, []float64{2}, readAssignments())
	meter.Close()
	third.Set(5)
	require.Equal(t, []float64{-1}, readAssignments())
}
