package lambda

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/functions"
	"github.com/transferia/transferia/tests/helpers/changeitem"
	"go.ytsaurus.tech/library/go/core/log"
	ytschema "go.ytsaurus.tech/yt/go/schema"
)

func TestLambdaTransformer(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data := functions.Data{}
		var bodyBytes []byte
		if r.Body != nil {
			bodyBytes, _ = io.ReadAll(r.Body)
		}
		logger.Log.Infof("request into mock server: %v", string(bodyBytes))
		require.NoError(t, json.Unmarshal(bodyBytes, &data))
		for i, r := range data.Records {
			data.Records[i].CDC.ColumnValues[0] = fmt.Sprintf("hello/old/%v/index/%v", r.CDC.ColumnValues[0], i)
			data.Records[i].Result = functions.OK
		}
		js, err := json.Marshal(data)
		require.NoError(t, err)
		w.WriteHeader(http.StatusOK)
		w.Header().Set("Content-Type", "application/json")
		_, err = w.Write(js)
		require.NoError(t, err)
	}))

	logger.Log.Infof("Using port:%v", ts.Listener.Addr().String())

	transformer := New(Config{
		TableID: abstract.TableID{
			Namespace: "public",
			Name:      "test",
		},
		Options: &model.DataTransformOptions{
			CloudFunction:         "mock-func",
			NumberOfRetries:       1,
			BufferSize:            100 * 1024,
			BufferFlushInterval:   time.Second,
			InvocationTimeout:     time.Minute,
			BackupMode:            model.S3BackupModeNoBackup,
			CloudFunctionsBaseURL: "http://" + ts.Listener.Addr().String(),
		},
	}, logger.Log)
	logger.Log.Infof("description: %v", transformer.Description())

	schema := abstract.NewTableSchema([]abstract.ColSchema{
		{ColumnName: "msg", DataType: ytschema.TypeString.String(), PrimaryKey: false},
	})
	builder := changeitem.NewChangeItemsBuilder("public", "test", schema)

	changes := builder.Inserts(t, []map[string]any{{
		"msg": "message",
	}})
	schema, err := transformer.ResultSchema(schema)
	require.NoError(t, err)
	logger.Log.Info("schema", log.Any("schena", schema))
	transformed := transformer.Apply(changes)
	require.Empty(t, transformed.Errors)
	require.NotEmpty(t, transformed.Transformed)
	require.Equal(t, "hello/old/message/index/0", transformed.Transformed[0].ColumnValues[0])
}

func TestResultSchemaReportsMissingFunction(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var data functions.Data
		if err := json.NewDecoder(r.Body).Decode(&data); err != nil || data.Records == nil || len(data.Records) != 0 {
			http.Error(w, "expected an empty Records array", http.StatusBadRequest)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)

	for _, skip := range []bool{false, true} {
		t.Run(fmt.Sprintf("SkipOversizedRecords=%t", skip), func(t *testing.T) {
			transformer := New(Config{
				TableID: abstract.TableID{},
				Options: &model.DataTransformOptions{
					CloudFunction:         "missing",
					CloudFunctionsBaseURL: srv.URL,
					SkipOversizedRecords:  skip,
				},
			}, logger.Log)
			_, err := transformer.ResultSchema(nil)
			require.ErrorContains(t, err, "404")
		})
	}
}
