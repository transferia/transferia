package replication_blocked_since

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/library/go/test/canon"
	"github.com/transferia/transferia/pkg/errors/coded"
)

func TestBlockedSinceResponsibility(t *testing.T) {
	byCode := make(map[string]string)
	for _, code := range coded.All() {
		byCode[code.ID()] = blockedSinceResponsibility(t, code.ID())
	}
	require.NotEmpty(t, byCode)
	canon.SaveJSON(t, byCode)
}

func TestBlockedSinceUnknownResponsibility(t *testing.T) {
	require.Equal(t, "unknown", blockedSinceResponsibility(t, "unregistered.code"))
	require.Equal(t, "unknown", blockedSinceResponsibility(t, ""))
}

func blockedSinceResponsibility(t *testing.T, code string) string {
	t.Helper()
	registry := solomon.NewRegistry(nil)
	blockage := New(registry)
	defer blockage.Close()
	blockage.Failed(code, "unknown", false, time.Unix(100, 0))

	values, err := registry.Gather()
	require.NoError(t, err)
	var active []string
	for _, m := range values.List() {
		if m.Name() == "replication.blocked_since" && m.Value() == float64(100) {
			active = append(active, m.Labels()["responsibility"])
		}
	}
	require.Len(t, active, 1, code)
	return active[0]
}
