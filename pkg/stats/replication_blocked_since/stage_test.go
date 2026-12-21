package replication_blocked_since

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/errors/categories"
	"github.com/transferia/transferia/pkg/errors/coded"
	"github.com/transferia/transferia/pkg/errors/codes"
)

type endpointError struct {
	error
	category categories.Category
}

var _ categories.CategorizedError = (*endpointError)(nil)
var _ xerrors.Wrapper = (*endpointError)(nil)

func (e endpointError) Unwrap() error                 { return e.error }
func (e endpointError) Category() categories.Category { return e.category }

func TestBlockedSinceStage(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	blockage := New(registry)
	defer blockage.Close()
	cause := coded.Errorf(codes.DatabaseAccessDenied, "denied")
	source := endpointError{cause, categories.Source}
	target := endpointError{cause, categories.Target}
	for i, tc := range []struct {
		err  error
		want string
	}{
		{SinkInitError(target), "sink_init"},
		{SourceInitError(source), "source_init"},
		{source, "read"},
		{xerrors.Errorf("run: %w", target), "push"},
		{cause, "unknown"},
	} {
		err := xerrors.Errorf("worker: %w", tc.err)
		require.ErrorIs(t, err, cause)
		blockage.Failed(cause.Code().ID(), FailureStage(err), false, time.Unix(int64(100+i), 0))
		values, err := registry.Gather()
		require.NoError(t, err)
		var active []string
		for _, m := range values.List() {
			if m.Name() == "replication.blocked_since" && m.Value() != float64(-1) {
				require.Equal(t, float64(100), m.Value())
				require.Equal(t, codes.DatabaseAccessDenied.ID(), m.Labels()["error_code"])
				active = append(active, m.Labels()["stage"])
			}
		}
		require.Equal(t, []string{tc.want}, active)
	}
}
