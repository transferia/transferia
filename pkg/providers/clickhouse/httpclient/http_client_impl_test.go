package httpclient

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	clickhouse_go "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	chconn "github.com/transferia/transferia/pkg/connection/clickhouse"
	"github.com/transferia/transferia/pkg/errors/coded"
	"github.com/transferia/transferia/pkg/errors/codes"
	"github.com/transferia/transferia/pkg/providers/clickhouse/conn"
	clickhouse_errors "github.com/transferia/transferia/pkg/providers/clickhouse/errors"
)

func TestQueryStreamPreservesHTTPStatusAndClickHouseException(test *testing.T) {
	for _, statusCode := range []int{http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout, http.StatusForbidden} {
		test.Run(strconv.Itoa(statusCode), func(test *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				writer.WriteHeader(statusCode)
				if statusCode == http.StatusForbidden {
					_, _ = io.WriteString(writer, "Code: 516. DB::Exception: Authentication failed (AUTHENTICATION_FAILED)")
					return
				}
				_, _ = io.WriteString(writer, "proxy is unavailable")
			}))
			defer server.Close()
			address := server.Listener.Addr().(*net.TCPAddr)
			client, err := NewHTTPClientImpl(&stubParams{port: address.Port})
			require.NoError(test, err)
			defer client.httpClient.CloseIdleConnections()
			body, err := client.QueryStream(context.Background(), logger.Log, &chconn.Host{Name: "localhost", HTTPPort: address.Port}, "SELECT 1 FORMAT Null", nil)
			require.Nil(test, body)
			var responseError *ResponseError
			require.ErrorAs(test, err, &responseError)
			require.Equal(test, statusCode, responseError.StatusCode)
			if statusCode == http.StatusForbidden {
				var serverError *clickhouse_go.Exception
				require.ErrorAs(test, err, &serverError)
				require.EqualValues(test, 516, serverError.Code)
			}
		})
	}
}

func TestHTTPDDLPreservesExplicitClickHouseErrorCodes(t *testing.T) {
	for _, tc := range []struct {
		name               string
		query              string
		response           string
		expectedNativeCode int32
		wrap               func(error) error
		expectedCode       coded.Code
	}{
		{
			name:               "access denied",
			query:              "INSERT INTO t VALUES ('private-row-marker')",
			response:           "Code: 497. DB::Exception: ssl_user: Not enough privileges (ACCESS_DENIED)",
			expectedNativeCode: 497,
			wrap:               clickhouse_errors.WrapQueryError,
			expectedCode:       codes.DatabaseAccessDenied,
		},
		{
			name:               "missing cluster",
			query:              "CREATE TABLE t ON CLUSTER required_cluster (id UInt64) ENGINE = Memory",
			response:           "Code: 701. DB::Exception: Requested cluster 'required_cluster' not found (CLUSTER_DOESNT_EXIST)",
			expectedNativeCode: 701,
			wrap:               clickhouse_errors.WrapDistributedDDLError,
			expectedCode:       codes.ClickHouseDistributedDDLUnavailable,
		},
		{
			name:               "missing cluster with range in name",
			query:              "CREATE TABLE t ON CLUSTER `out of range` (id UInt64) ENGINE = Memory",
			response:           "Code: 701. DB::Exception: Requested cluster 'out of range' not found (CLUSTER_DOESNT_EXIST)",
			expectedNativeCode: 701,
			wrap:               clickhouse_errors.WrapDistributedDDLError,
			expectedCode:       codes.ClickHouseDistributedDDLUnavailable,
		},
		{
			name:               "missing cluster with code in name",
			query:              "CREATE TABLE t ON CLUSTER `Code: 42` (id UInt64) ENGINE = Memory",
			response:           "Code: 701. DB::Exception: Requested cluster 'Code: 42' not found (CLUSTER_DOESNT_EXIST)",
			expectedNativeCode: 701,
			wrap:               clickhouse_errors.WrapDistributedDDLError,
			expectedCode:       codes.ClickHouseDistributedDDLUnavailable,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				writer.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(writer, tc.response)
			}))
			defer server.Close()
			address := server.Listener.Addr().(*net.TCPAddr)
			client, err := NewHTTPClientImpl(&stubParams{port: address.Port})
			require.NoError(t, err)
			defer client.CloseIdleConnections()
			err = client.Exec(context.Background(), logger.Log, &chconn.Host{Name: "localhost", HTTPPort: address.Port}, tc.query, nil)
			var exception *clickhouse_go.Exception
			require.ErrorAs(t, err, &exception)
			require.Equal(t, tc.expectedNativeCode, exception.Code)
			var responseError *ResponseError
			require.ErrorAs(t, err, &responseError)
			require.Equal(t, http.StatusBadRequest, responseError.StatusCode)
			require.Contains(t, err.Error(), "400 Bad Request")
			require.NotContains(t, err.Error(), tc.query)
			require.NotContains(t, err.Error(), "private-row-marker")
			err = tc.wrap(err)
			require.True(t, tc.expectedCode.Contains(err))
			require.ErrorIs(t, err, exception)
		})
	}
}

func TestHTTPInsertDataResponsibility(t *testing.T) {
	for _, tc := range []struct {
		status       int
		response     string
		expectedCode coded.Code
	}{
		{
			http.StatusInternalServerError,
			"Code: 691. DB::Exception: Unknown element 'TRANSACTION_FIELD_UNSPECIFIED' for enum, maybe you meant: ['TRANSACTION_STATE_UNSPECIFIED']: (while reading the value of key trx_state): (at row 1)",
			"ch.unknown_enum_element",
		},
		{
			http.StatusInternalServerError,
			"Code: 691. DB::Exception: Unknown element 'REQUIRED' for enum",
			"ch.unknown_enum_element",
		},
		{
			http.StatusBadRequest,
			"Code: 117. DB::Exception: Size of JSON object at position 104857521 is extremely large. Expected not greater than 10485760 bytes, but current is 104857665 bytes per row. Increase the value setting 'min_chunk_bytes_for_parallel_parsing' or check your data manually, most likely JSON is malformed: While executing ParallelParsingBlockInputFormat.",
			"ch.json_object_too_large",
		},
		{
			http.StatusBadRequest,
			"Code: 72. DB::Exception: Unsigned type must not contain '-' symbol: (while reading the value of key memory_usage): (at row 27)",
			"ch.negative_unsigned_value",
		},
	} {
		t.Run(tc.expectedCode.ID(), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.response)
			}))
			defer server.Close()
			port := server.Listener.Addr().(*net.TCPAddr).Port
			client, err := NewHTTPClientImpl(&stubParams{port: port})
			require.NoError(t, err)
			defer client.CloseIdleConnections()
			query := io.TeeReader(strings.NewReader("private-row-marker"), io.Discard)
			err = client.Exec(context.Background(), logger.Log, &chconn.Host{Name: "localhost", HTTPPort: port}, query, nil)
			err = clickhouse_errors.WrapQueryError(xerrors.Errorf("apply batch 0 failed: %w", err))
			var classified coded.CodedError
			require.ErrorAs(t, err, &classified)
			require.Equal(t, tc.expectedCode, classified.Code())
			require.Equal(t, coded.User, coded.GetResponsibility(classified.Code()))
			var response *ResponseError
			require.ErrorAs(t, err, &response)
			require.Equal(t, tc.status, response.StatusCode)
			require.NotContains(t, err.Error(), "private-row-marker")
		})
	}
}

var _ conn.ConnParams = (*stubParams)(nil)

type stubParams struct {
	port int
}

func (s stubParams) RootCertPaths() []string {
	return nil
}

func (s stubParams) User() string {
	return "user"
}

func (s stubParams) Password() string {
	return "password"
}

func (s stubParams) ResolvePassword() (string, error) {
	return s.Password(), nil
}

func (s stubParams) Database() string {
	return "default"
}

func (s stubParams) SSLEnabled() bool {
	return false
}

func (s stubParams) PemFileContent() string {
	return ""
}

func (s stubParams) ReadTimeout() time.Duration {
	return 5 * time.Minute
}

const jsonLine = `{"glossary":{"title":"example glossary","GlossDiv":{"title":"S","GlossList":{"GlossEntry":{"ID":"SGML","SortAs":"SGML","GlossTerm":"Standard Generalized Markup Language","Acronym":"SGML","Abbrev":"ISO 8879:1986","GlossDef":{"para":"A meta-markup language, used to create markup languages such as DocBook.","GlossSeeAlso":["GML","XML"]},"GlossSee":"markup"}}}}}
`

func TestCompression(t *testing.T) {
	tc := func(expectedData []byte) {
		testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			encoding := r.Header.Get("Content-Encoding")
			require.Equal(t, encoding, "zstd")
			rawData, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			rr, err := zstd.NewReader(bytes.NewReader(rawData))
			require.NoError(t, err)
			unzippedData, err := io.ReadAll(rr)
			require.NoError(t, err)
			_, _ = w.Write([]byte("Hello World"))
			require.Less(t, len(rawData), len(unzippedData))
			require.Equal(t, string(unzippedData), string(expectedData))
		}))

		tcpAddr, ok := testServer.Listener.Addr().(*net.TCPAddr)
		require.True(t, ok)
		cl, err := NewHTTPClientImpl(&stubParams{port: tcpAddr.Port})
		require.NoError(t, err)
		connHost := &chconn.Host{
			Name:       "localhost",
			HTTPPort:   tcpAddr.Port,
			NativePort: tcpAddr.Port,
		}
		_, err = cl.QueryStream(context.Background(), logger.Log, connHost, bytes.NewReader(expectedData), nil)
		require.NoError(t, err)
	}
	t.Run("one-json", func(t *testing.T) {
		tc([]byte(jsonLine))
	})
	t.Run("couple-jsons", func(t *testing.T) {
		tc([]byte(strings.Repeat(jsonLine, 8)))
	})
	t.Run("a-lot-of-jsons", func(t *testing.T) {
		tc([]byte(strings.Repeat(jsonLine, 200_000)))
	})
	t.Run("MOAR-jsons", func(t *testing.T) {
		tc([]byte(strings.Repeat(jsonLine, 2_000_000)))
	})
}

func TestHTTPMergeBacklogIsRetryableWithoutReset(t *testing.T) {
	err := ParseCHException("Code: 252. DB::Exception: Too many parts. Merges are processing significantly slower than inserts. (TOO_MANY_PARTS)")
	require.True(t, clickhouse_errors.IsRetryableWithoutReset(err))
}

func TestParseCHExceptionTooManyPartitions(t *testing.T) {
	raw := "Code: 252. DB::Exception: Too many partitions for single INSERT block (more than 100). " +
		"The limit is controlled by 'max_partitions_per_insert_block' setting. " +
		"Large number of partitions is a common misconception. (TOO_MANY_PARTS) (version 23.8.14.6 (official build))"
	err := ParseCHException(raw)
	exception := new(clickhouse_go.Exception)
	require.True(t, xerrors.As(err, &exception))
	require.Equal(t, int32(252), exception.Code)
	require.Equal(t, "TOO_MANY_PARTS", exception.Name)
	require.Contains(t, exception.Message, "Too many partitions for single INSERT block")
}

func TestQueryStream_ReturnsNetworkUnreachableOnInvalidURL(t *testing.T) {
	cl, err := NewHTTPClientImpl(&stubParams{port: 0})
	require.NoError(t, err)

	badHost := &chconn.Host{
		Name:       "bad host name",
		HTTPPort:   -1,
		NativePort: -1,
	}

	_, err = cl.QueryStream(context.Background(), logger.Log, badHost, "SELECT 1", nil)
	require.Error(t, err)
	if !codes.NetworkUnreachable.Contains(err) {
		t.Fatalf("expected codes.NetworkUnreachable, got: %v", err)
	}
}
