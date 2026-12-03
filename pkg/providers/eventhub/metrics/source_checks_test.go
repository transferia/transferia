package metrics

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
)

func TestPartitionCheckRecordsOnlySuccessfulResponses(t *testing.T) {
	for _, probeErr := range []error{nil, errors.New("unreachable")} {
		registry := solomon.NewRegistry(nil)
		checks := sourcecheck.New(registry)
		client := NewProbeClient(nil)
		partition := client.RegisterPartition(checks, "orders", "3")
		client.probing.Store(true)
		partition.finishProbe(probeErr)
		require.False(t, client.probing.Load())
		values, err := registry.Gather()
		require.NoError(t, err)
		require.Len(t, values.List(), 1)
		require.Equal(t, "3", values.List()[0].Labels()["partition"])
		require.Equal(t, probeErr == nil, values.List()[0].Value().(float64) > 0)
		partition.Close()
	}
}
