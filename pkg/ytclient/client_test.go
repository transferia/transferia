package ytclient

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
	"go.ytsaurus.tech/library/go/core/log/nop"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yterrors"
)

func TestNewHTTPUsesIndependentConfigs(t *testing.T) {
	const size = 64 << 10
	const body = "response body"
	trailer, err := json.Marshal(&yterrors.Error{
		Code:    yterrors.CodeChunkMetaFetchFailed,
		Message: strings.Repeat("large YT diagnostic; ", 3000),
	})
	require.NoError(t, err)
	require.Greater(t, len(trailer), size/2)
	require.Less(t, len(trailer), size)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Trailer", "X-YT-Error")
		if _, err := io.WriteString(w, body); err != nil {
			t.Errorf("write response: %v", err)
		}
		w.(http.Flusher).Flush()
		w.Header().Set("X-YT-Error", string(trailer))
	}))
	defer server.Close()

	cfg := yt.Config{
		Proxy:                 server.URL,
		DisableProxyDiscovery: true,
		CompressionCodec:      yt.ClientCodecNone,
	}
	lgr := &nop.Logger{}
	configured, err := NewHTTP(cfg, lgr, WithReadBufferSize(size))
	require.NoError(t, err)
	defer configured.Stop()
	standard, err := NewHTTP(cfg, lgr)
	require.NoError(t, err)
	defer standard.Stop()

	require.Nil(t, cfg.Logger)
	require.Nil(t, cfg.HTTPClient)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	data, err := readFile(t, ctx, configured)
	require.Equal(t, body, data)
	require.True(t, yterrors.ContainsErrorCode(err, yterrors.CodeChunkMetaFetchFailed), "%v", err)

	_, err = readFile(t, ctx, standard)
	require.ErrorContains(t, err, "long trailer after chunked body")
}

func TestNewHTTPPreservesCustomClient(t *testing.T) {
	const body = "custom transport body"
	custom := &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, "/api/v4/read_file", req.URL.Path)
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader(body)),
		}, nil
	})}
	cfg := yt.Config{
		Proxy:                 "example.invalid",
		DisableProxyDiscovery: true,
		CompressionCodec:      yt.ClientCodecNone,
		HTTPClient:            custom,
	}

	client, err := NewHTTP(cfg, nil, WithReadBufferSize(64<<10), func(*yt.Config) error {
		t.Fatal("HTTP option applied with a custom client")
		return nil
	})
	require.NoError(t, err)
	defer client.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	data, err := readFile(t, ctx, client)
	require.NoError(t, err)
	require.Equal(t, body, data)
}

func TestNewHTTPRejectsTwoLoggers(t *testing.T) {
	lgr := &nop.Logger{}
	cfg := yt.Config{Proxy: "example.invalid", Logger: lgr.Structured()}
	_, err := NewHTTP(cfg, lgr)
	require.ErrorContains(t, err, "logger specified both")
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

var _ http.RoundTripper = roundTripperFunc(nil)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func readFile(t *testing.T, ctx context.Context, client yt.Client) (string, error) {
	t.Helper()
	reader, err := client.ReadFile(ctx, ypath.Path("//file"), nil)
	require.NoError(t, err)
	defer func() { _ = reader.Close() }()

	body, err := io.ReadAll(reader)
	return string(body), err
}
