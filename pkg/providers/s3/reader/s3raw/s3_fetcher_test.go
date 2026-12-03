package s3raw

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	sourcecheck "github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
)

func TestGetObjectTracksReadsOnlyBeforeTransparentDecompression(t *testing.T) {
	const payload = "replicated object"
	var compressed bytes.Buffer
	w := gzip.NewWriter(&compressed)
	_, err := io.WriteString(w, payload)
	require.NoError(t, err)
	require.NoError(t, w.Close())

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/bucket/gzip" {
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(compressed.Bytes())
			return
		}
		_, _ = io.WriteString(w, payload)
	}))
	defer server.Close()
	sess, err := session.NewSession(aws.NewConfig().WithEndpoint(server.URL).WithRegion("us-east-1").
		WithS3ForcePathStyle(true).WithCredentials(credentials.AnonymousCredentials))
	require.NoError(t, err)
	for _, key := range []string{"plain", "gzip"} {
		t.Run(key, func(t *testing.T) {
			registry := solomon.NewRegistry(nil)
			check := sourcecheck.New(registry).RegisterSource()
			defer check.Close()
			fetcher := s3Fetcher{client: s3.New(sess), sourceCheckMetrics: check}
			obj, err := fetcher.getObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("bucket"), Key: aws.String(key)})
			require.NoError(t, err)
			defer obj.Body.Close()
			gauge := registry.Gauge("replication.source_checked_at").(*solomon.Gauge)
			require.Positive(t, gauge.Value().(float64))
			gauge.Set(0) // Distinguish a body observation from the successful GET.
			data, err := io.ReadAll(obj.Body)
			require.NoError(t, err)
			require.Equal(t, payload, string(data))
			require.Equal(t, key == "plain", gauge.Value().(float64) > 0)
		})
	}
}

func TestCalcRange(t *testing.T) {
	buff := make([]byte, 100)
	offset := int64(0)
	totalSize := int64(200)

	// if we start at 0 and want to read 100 bytes we need to fetch from remote bytes in the range 0-99
	start, end, err := calcRange(int64(len(buff)), offset, totalSize)
	require.Equal(t, int64(0), start)
	require.Equal(t, int64(99), end)
	require.NoError(t, err)

	offset = 20 // we have already read 0-19
	// if we start at 20 and want to read 100 bytes we need to fetch from remote bytes in the range 20-119
	start, end, err = calcRange(int64(len(buff)), offset, totalSize)
	require.Equal(t, int64(20), start)
	require.Equal(t, int64(119), end)
	require.NoError(t, err)

	offset = 120 // we have already read 0-119
	// we want to read 100 bytes and start at 120, but we only have 80 bytes left in total to read
	start, end, err = calcRange(int64(len(buff)), offset, totalSize)
	require.Equal(t, int64(120), start)
	require.Equal(t, int64(199), end) // last byte in remote object is at position obj[len(obj)-1] so obj[199]
	require.ErrorIs(t, err, io.EOF)   // we reached the end of remote file so eof is returned

	offset = 230 // offset outside of total file size
	start, end, err = calcRange(int64(len(buff)), offset, totalSize)
	require.Equal(t, int64(0), start)                                // nothing to read
	require.Equal(t, int64(0), end)                                  // nothing to read
	require.ErrorContains(t, err, "offset is bigger than totalSize") // offset was out of possible range

	offset = -2 // negative offset
	start, end, err = calcRange(int64(len(buff)), offset, totalSize)
	require.Equal(t, int64(0), start)
	require.Equal(t, int64(0), end)
	require.ErrorContains(t, err, "offset is negative")
}
