package functions

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
)

func TestRedirectsForbidden(t *testing.T) {
	testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://127.0.0.1/test", http.StatusTemporaryRedirect)
	}))
	opts := &model.DataTransformOptions{CloudFunction: "whatever"}
	baseURL := "http://" + testServer.Listener.Addr().String()
	executor, err := NewExecutor(opts, baseURL, YDS, logger.Log)
	require.NoError(t, err)

	_, err = executor.Do([]abstract.ChangeItem{{
		Kind:         abstract.InsertKind,
		Schema:       "s",
		Table:        "t",
		ColumnNames:  abstract.RawDataSchema.ColumnNames(),
		ColumnValues: []any{"topic", uint32(0), uint64(0), time.Time{}, "kek"},
	}})
	require.Error(t, err)
	require.Contains(t, err.Error(), "no redirects are allowed")
}

func TestSkipOversizedRecords(t *testing.T) {
	requestSizes := make(chan int64, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestSizes <- r.ContentLength
		if r.ContentLength > maxCloudFunctionRequestBytes {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		var payload Data
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for i := range payload.Records {
			payload.Records[i].Result = OK
		}
		if err := json.NewEncoder(w).Encode(payload); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(srv.Close)
	opts := &model.DataTransformOptions{SkipOversizedRecords: true, BufferSize: 2 * maxCloudFunctionRequestBytes}
	executor, err := NewExecutor(opts, srv.URL, YDS, logger.Log)
	require.NoError(t, err)
	row := func(topic, message string) abstract.ChangeItem {
		return abstract.ChangeItem{ColumnValues: []any{topic, uint32(0), uint64(0), time.Time{}, message}}
	}

	// Each ASCII byte in the topic adds one byte to the JSON partition key.
	_, err = executor.Do([]abstract.ChangeItem{row("", "test")})
	require.NoError(t, err)
	require.Len(t, requestSizes, 1)
	topicAtLimit := strings.Repeat("x", maxCloudFunctionRequestBytes-int(<-requestSizes))
	atLimit := row(topicAtLimit, "test")
	overLimit := row(topicAtLimit+"x", "test")
	small := row("small", "ok")

	result, err := executor.Do([]abstract.ChangeItem{small, atLimit, overLimit, small})
	require.NoError(t, err)
	require.Equal(t, []abstract.ChangeItem{small, atLimit, small}, result)
	require.Len(t, requestSizes, 3)
	sizes := []int64{<-requestSizes, <-requestSizes, <-requestSizes}
	require.Contains(t, sizes, int64(maxCloudFunctionRequestBytes))

	// Base64 alone pushes this record over the limit.
	raw := strings.Repeat("x", 3*maxCloudFunctionRequestBytes/4)
	result, err = executor.Do([]abstract.ChangeItem{row("", raw), overLimit})
	require.NoError(t, err)
	require.Empty(t, result)
	require.Empty(t, requestSizes)

	opts.SkipOversizedRecords = false
	_, err = executor.Do([]abstract.ChangeItem{overLimit})
	require.ErrorContains(t, err, "413")
	require.Len(t, requestSizes, 1)
	require.EqualValues(t, maxCloudFunctionRequestBytes+1, <-requestSizes)
}
