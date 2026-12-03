package replication_blocked_since

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
)

func TestReplicationBlockageAcrossAttempts(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	blockage := New(registry)
	recordPush := func(onSuccess func()) {
		if onSuccess != nil {
			onSuccess()
		}
	}
	read := func() map[string]float64 {
		result := make(map[string]float64)
		metrics, err := registry.Gather()
		require.NoError(t, err)
		for _, m := range metrics.List() {
			if _, ok := m.Labels()["outcome"]; !ok {
				continue
			}
			result[m.Labels()["outcome"]+"/"+m.Labels()["error_code"]] = m.Value().(float64)
		}
		return result
	}
	recordPush(blockage.OnNextSuccessfulPush())
	require.Equal(t, map[string]float64{"clear/none": 0}, read())
	blockage.Failed("first", false, time.Unix(100, 0))
	oldSuccess := blockage.OnNextSuccessfulPush()
	blockage.Failed("second", false, time.Unix(120, 0))
	recordPush(oldSuccess)
	require.Equal(t, map[string]float64{"clear/none": -1, "retry/first": -1, "retry/second": 100}, read())
	recordPush(blockage.OnNextSuccessfulPush())
	require.Equal(t, map[string]float64{"clear/none": 0, "retry/first": -1, "retry/second": -1}, read())
	blockage.Failed("", true, time.Unix(200, 0))
	require.Equal(t, float64(200), read()["terminal/unspecified"])
	late := blockage.OnNextSuccessfulPush()
	blockage.Close()
	recordPush(late)
	require.Empty(t, read())
}
