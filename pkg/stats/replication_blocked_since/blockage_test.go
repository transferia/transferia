package replication_blocked_since

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/pkg/errors/codes"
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

func TestNetworkRetryPreservesUnresolvedFailure(t *testing.T) {
	for _, stage := range []string{"read", "push", "unknown", "sink_init"} {
		registry := solomon.NewRegistry(nil)
		blockage := New(registry)
		blockage.Failed(codes.Unspecified.ID(), stage, false, time.Unix(100, 0))
		blockage.Failed(codes.PostgresKeeperLockLost.ID(), "read", false, time.Unix(105, 0))
		blockage.Failed(codes.NetworkUnreachable.ID(), "read", false, time.Unix(110, 0))
		values, err := registry.Gather()
		require.NoError(t, err)
		var active []string
		for _, m := range values.List() {
			if m.Name() == "replication.blocked_since" && m.Value().(float64) > 0 {
				active = append(active, m.Labels()["error_code"]+"/"+m.Labels()["stage"])
			}
		}
		require.Equal(t, []string{codes.Unspecified.ID() + "/" + stage}, active)
		blockage.Close()
	}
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
