package replication_blocked_since

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
)

func TestLastErrorSurvivesRecovery(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	blockage := New(registry)
	lastError := func() any {
		values, err := registry.Gather()
		require.NoError(t, err)
		for _, value := range values.List() {
			if value.Name() == "replication.last_error_at" {
				return value.Value()
			}
		}
		return nil
	}
	require.Equal(t, float64(0), lastError())
	blockage.Failed("first", "unknown", false, time.Unix(100, 0))
	require.Equal(t, float64(100), lastError())
	blockage.Failed("first", "unknown", false, time.Unix(120, 0))
	blockage.OnNextSuccessfulPush()()
	require.Equal(t, float64(120), lastError())
	blockage.Failed("", "unknown", true, time.Unix(200, 0))
	require.Equal(t, float64(200), lastError())
	blockage.Close()
	require.Nil(t, lastError())
}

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
	blockage.Failed("first", "unknown", false, time.Unix(100, 0))
	oldSuccess := blockage.OnNextSuccessfulPush()
	blockage.Failed("second", "unknown", false, time.Unix(120, 0))
	recordPush(oldSuccess)
	require.Equal(t, map[string]float64{"clear/none": -1, "retry/first": -1, "retry/second": 100}, read())
	recordPush(blockage.OnNextSuccessfulPush())
	require.Equal(t, map[string]float64{"clear/none": 0, "retry/first": -1, "retry/second": -1}, read())
	blockage.Failed("", "unknown", true, time.Unix(200, 0))
	require.Equal(t, float64(200), read()["terminal/unspecified"])
	late := blockage.OnNextSuccessfulPush()
	blockage.Close()
	recordPush(late)
	require.Empty(t, read())
}
