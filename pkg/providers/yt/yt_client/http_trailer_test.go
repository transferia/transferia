package yt_client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yterrors"
)

func TestHTTPClientReadsLargeErrorTrailer(t *testing.T) {
	t.Run("64KiB", func(t *testing.T) { checkErrorTrailer(t, 64<<10, 3_000) })
	t.Run("512KiB", func(t *testing.T) { checkErrorTrailer(t, 512<<10, 20_000) })
}

func checkErrorTrailer(t *testing.T, bufferSize, repeats int) {
	t.Helper()
	trailer, err := json.Marshal(&yterrors.Error{
		Code:    yterrors.CodeChunkMetaFetchFailed,
		Message: strings.Repeat("large YT diagnostic; ", repeats),
	})
	require.NoError(t, err)
	require.Greater(t, len(trailer), bufferSize/2)
	require.Less(t, len(trailer), bufferSize)

	const body = "response body"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Trailer", "X-YT-Error")
		if _, err := io.WriteString(w, body); err != nil {
			t.Errorf("write response: %v", err)
		}
		w.(http.Flusher).Flush()
		w.Header().Set("X-YT-Error", string(trailer))
	}))
	defer server.Close()

	cfg := &yt.Config{Proxy: server.URL, DisableProxyDiscovery: true}
	client, err := NewYtClientWrapper(HTTP, nil, cfg, WithReadBufferSize(bufferSize))
	require.NoError(t, err)
	defer client.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	require.NoError(t, err)
	// Exercise the configured transport directly: decoding YT errors from
	// trailers in streaming readers is the SDK's separate responsibility.
	response, err := cfg.HTTPClient.Do(request)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	require.Equal(t, http.StatusOK, response.StatusCode)
	require.Equal(t, []string{"chunked"}, response.TransferEncoding)
	data, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Equal(t, body, string(data))
	require.Equal(t, string(trailer), response.Trailer.Get("X-YT-Error"))
}

func TestHTTPClientOverrideIsPreserved(t *testing.T) {
	custom := &http.Client{Transport: &http.Transport{ReadBufferSize: 1 << 20}, Timeout: time.Minute}
	cfg := &yt.Config{Proxy: "example.invalid", HTTPClient: custom}
	client, err := NewYtClientWrapper(HTTP, nil, cfg, WithReadBufferSize(64<<10))
	require.NoError(t, err)
	defer client.Stop()
	require.Same(t, custom, cfg.HTTPClient)
	require.Equal(t, 1<<20, custom.Transport.(*http.Transport).ReadBufferSize)
	require.Equal(t, time.Minute, custom.Timeout)
}

func TestHTTPClientUsesSDKTransport(t *testing.T) {
	cfg := &yt.Config{Proxy: "example.invalid"}
	client, err := NewYtClientWrapper(HTTP, nil, cfg)
	require.NoError(t, err)
	defer client.Stop()
	require.Nil(t, cfg.HTTPClient)
}

func TestHTTPClientReadBufferSize(t *testing.T) {
	const size = 32 << 10
	cfg := &yt.Config{Proxy: "example.invalid"}
	client, err := NewYtClientWrapper(HTTP, nil, cfg, WithReadBufferSize(size))
	require.NoError(t, err)
	defer client.Stop()
	require.Equal(t, size, cfg.HTTPClient.Transport.(*http.Transport).ReadBufferSize)
}
