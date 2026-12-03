package s3sess

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang/protobuf/ptypes/timestamp"
	"github.com/stretchr/testify/require"
)

type tokenFunc func(context.Context) (string, error)

func (f tokenFunc) Token(ctx context.Context) (string, error) { return f(ctx) }
func (tokenFunc) ExpiresAt() *timestamp.Timestamp             { return nil }

func TestTokenLookupUsesRequestContext(t *testing.T) {
	deadline := time.Now().Add(time.Second)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
	transport := NewCredentialsRoundTripper(tokenFunc(func(tokenCtx context.Context) (string, error) {
		got, ok := tokenCtx.Deadline()
		require.True(t, ok)
		require.Equal(t, deadline, got)
		cancel()
		require.ErrorIs(t, tokenCtx.Err(), context.Canceled)
		return "", tokenCtx.Err()
	}), http.DefaultTransport)
	_, err := transport.RoundTrip(req)
	require.ErrorIs(t, err, context.Canceled)
}
