package replication_blocked_since

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/pkg/errors/codes"
)

func TestBlockedSinceResponsibility(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	blockage := New(registry)
	defer blockage.Close()
	for _, tc := range []struct {
		code string
		want string
	}{
		{codes.InvalidCredential.ID(), "user"},
		{codes.DatabaseAccessDenied.ID(), "user"},
		{codes.YTAccountLimitExceeded.ID(), "user"},
		{codes.RuntimeMainWorkerRestart.ID(), "service"},
		{codes.NetworkUnreachable.ID(), "unknown"},
		{codes.YDBNotFound.ID(), "unknown"},
		{"", "unknown"},
	} {
		blockage.Failed(tc.code, "unknown", false, time.Unix(100, 0))
		values, err := registry.Gather()
		require.NoError(t, err)
		var active []string
		for _, m := range values.List() {
			if m.Name() == "replication.blocked_since" && m.Value() == float64(100) {
				active = append(active, m.Labels()["responsibility"])
			}
		}
		require.Equal(t, []string{tc.want}, active, tc.code)
	}
}
