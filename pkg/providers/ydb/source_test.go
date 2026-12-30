package ydb

import (
	"context"
	"fmt"
	"os"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/library/go/test/canon"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/errors"
	"github.com/transferia/transferia/pkg/errors/coded"
	error_codes "github.com/transferia/transferia/pkg/errors/codes"
	"github.com/transferia/transferia/pkg/stats"
	ydbrecipe "github.com/transferia/transferia/tests/helpers/ydb/recipe/ydb"
	"github.com/transferia/transferia/tests/helpers/ydb/table"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Issue"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/table"
	"github.com/ydb-platform/ydb-go-sdk/v3/table/options"
	"github.com/ydb-platform/ydb-go-sdk/v3/table/types"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
	"google.golang.org/grpc"
)

const partitionsCount = 3

type asyncSinkMock struct {
	PushCallback func(items []abstract.ChangeItem)
}

func (s asyncSinkMock) AsyncPush(items []abstract.ChangeItem) chan error {
	errChan := make(chan error, 1)
	s.PushCallback(items)
	errChan <- nil
	return errChan
}

func (s asyncSinkMock) Close() error {
	return nil
}

func sourceTestDriver(t *testing.T, opts ...ydb.Option) *ydb.Driver {
	t.Helper()
	db := ydbrecipe.Driver(t, opts...)
	t.Cleanup(func() {
		require.NoError(t, db.Close(context.Background()))
	})
	return db
}

func TestDiscoverChangeFeedModeContext(t *testing.T) {
	const tableName = "changefeed_discovery_context"
	const feedName = "custom_feed"
	prepareTableAndFeed(t, feedName, tableName, 0, 0)
	tablePath := formTablePath(tableName)

	var requestCtx context.Context
	db := sourceTestDriver(t, ydb.WithTraceTable(trace.Table{
		OnDo: func(info trace.TableDoStartInfo) func(trace.TableDoDoneInfo) {
			requestCtx = *info.Context
			return nil
		},
	}))
	start := time.Now()
	mode, err := discoverChangeFeedMode(t.Context(), db, tablePath, feedName)
	require.NoError(t, err)
	require.Equal(t, ChangeFeedModeNewImage, mode)
	require.NotNil(t, requestCtx)
	deadline, ok := requestCtx.Deadline()
	require.True(t, ok)
	require.WithinRange(t, deadline, start.Add(time.Minute), time.Now().Add(time.Minute))
	require.ErrorIs(t, requestCtx.Err(), context.Canceled)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = discoverChangeFeedMode(ctx, db, tablePath, feedName)
	require.ErrorIs(t, err, context.Canceled)
}

func TestMissingCustomChangeFeed(t *testing.T) {
	const feedName = "events_destination_cf_lb_3"
	const firstTable = "with_custom_feed"
	const tableName = "missing_custom_feed"
	prepareTableAndFeed(t, feedName, firstTable, 0, 0)
	prepareTableAndFeed(t, "other_feed", tableName, 0, 0)
	cfg := &YdbSource{
		Instance:             os.Getenv("YDB_ENDPOINT"),
		Database:             os.Getenv("YDB_DATABASE"),
		Token:                model.SecretString(os.Getenv("YDB_TOKEN")),
		ChangeFeedCustomName: feedName,
	}
	cfg.WithDefaults()
	for _, tables := range [][]string{{tableName}, {firstTable, tableName}} {
		cfg.Tables = tables
		metrics := stats.NewSourceStats(solomon.NewRegistry(solomon.NewRegistryOpts()))
		src, err := NewSource("test_transfer", cfg, logger.Log, metrics)
		if src != nil {
			src.Stop()
		}
		require.ErrorContains(t, err, feedName)
		require.ErrorContains(t, err, tableName)
		require.Equal(t, error_codes.YDBChangeFeedNotFound, errors.ToTransferStatusMessage(err).Code)
		require.Equal(t, coded.User, coded.GetResponsibility(errors.ToTransferStatusMessage(err).Code))
	}
}

func TestCustomChangeFeedModeCompatibility(t *testing.T) {
	const feedName = "custom_modes"
	db := sourceTestDriver(t)
	modes := map[string]ChangeFeedModeType{
		"image":         ChangeFeedModeNewImage,
		"both_images":   ChangeFeedModeNewAndOldImages,
		"updates":       ChangeFeedModeUpdates,
		"other_updates": ChangeFeedModeUpdates,
	}
	for name, mode := range modes {
		createTableAndFeedWithMode(t, db, feedName, formTablePath(name), mode,
			options.WithColumn("id", types.Optional(types.TypeUint64)),
			options.WithColumn("val", types.Optional(types.TypeString)),
			options.WithPrimaryKeyColumn("id"),
		)
	}

	for _, tc := range []struct {
		first, second string
		compatible    bool
	}{
		{"image", "updates", false},
		{"updates", "image", false},
		{"updates", "both_images", false},
		{"image", "both_images", true},
		{"updates", "other_updates", true},
	} {
		t.Run(tc.first+"_"+tc.second, func(t *testing.T) {
			cfg := &YdbSource{
				Instance:             os.Getenv("YDB_ENDPOINT"),
				Database:             os.Getenv("YDB_DATABASE"),
				Token:                model.SecretString(os.Getenv("YDB_TOKEN")),
				ChangeFeedCustomName: feedName,
				Tables:               []string{tc.first, tc.second},
			}
			cfg.WithDefaults()
			metrics := stats.NewSourceStats(solomon.NewRegistry(solomon.NewRegistryOpts()))
			src, err := NewSource("test_transfer", cfg, logger.Log, metrics)
			if src != nil {
				t.Cleanup(src.Stop)
			}
			if tc.compatible {
				require.NoError(t, err)
				require.NotNil(t, src)
				require.Equal(t, modes[tc.first], cfg.ChangeFeedMode)
				return
			}
			require.ErrorContains(t, err, "incompatible")
			require.Nil(t, src)
			code := errors.ToTransferStatusMessage(err).Code
			require.Equal(t, coded.User, coded.GetResponsibility(code))
			require.Equal(t, "ydb.changefeed_mode_incompatible", code.ID())
			require.ErrorContains(t, err, feedName)
			for _, name := range cfg.Tables {
				require.ErrorContains(t, err, name)
				require.ErrorContains(t, err, string(modes[name]))
			}
		})
	}
}

type failedTopicStream struct {
	grpc.ClientStream
	issue *Ydb_Issue.IssueMessage
}

var _ grpc.ClientStream = (*failedTopicStream)(nil)

func (s *failedTopicStream) RecvMsg(msg any) error {
	reply := msg.(*Ydb_Topic.StreamReadMessage_FromServer)
	reply.Status = Ydb.StatusIds_SCHEME_ERROR
	reply.Issues = []*Ydb_Issue.IssueMessage{s.issue}
	return nil
}

func TestMissingCustomChangeFeedOnRead(t *testing.T) {
	const feedName = "events_destination_cf_lb_3"
	for _, tc := range []struct {
		name       string
		customName string
		issue      *Ydb_Issue.IssueMessage
		expected   coded.Code
	}{
		{"custom", feedName, &Ydb_Issue.IssueMessage{IssueCode: 500017, Message: "Discovery for all topics failed. The last error was: no path 'vault-klg/local/events_destination/events_destination_cf_lb_3', Marker# PQ15"}, error_codes.YDBChangeFeedNotFound},
		{"automatic", "", &Ydb_Issue.IssueMessage{IssueCode: 500017, Message: "unknown topic"}, error_codes.Unspecified},
		{"other scheme error", feedName, &Ydb_Issue.IssueMessage{IssueCode: 500032, Message: "unknown read rule"}, error_codes.Unspecified},
	} {
		t.Run(tc.name, func(t *testing.T) {
			intercept := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
				stream, err := streamer(ctx, desc, cc, method, opts...)
				if err != nil {
					return nil, fmt.Errorf("start test stream: %w", err)
				}
				return &failedTopicStream{ClientStream: stream, issue: tc.issue}, nil
			}
			db := sourceTestDriver(t, ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(intercept))))
			cfg := &YdbSource{Database: db.Name(), Tables: []string{"events_destination"}, ChangeFeedCustomName: tc.customName}
			reader, err := newReader(feedName, cfg, db, topicoptions.CommitModeSync, logger.Log)
			require.NoError(t, err)
			defer reader.Close(context.Background())
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			_, err = reader.ReadMessageBatch(ctx)
			require.True(t, ydb.IsOperationErrorSchemeError(err), err)
			require.Equal(t, tc.expected, errors.ToTransferStatusMessage(err).Code, err)
		})
	}
}

func TestSourceCDC(t *testing.T) {
	db := sourceTestDriver(t)
	transferID := "test_transfer"

	srcCfgTemplate := YdbSource{
		Instance: os.Getenv("YDB_ENDPOINT"),
		Database: os.Getenv("YDB_DATABASE"),
		Token:    model.SecretString(os.Getenv("YDB_TOKEN")),
	}
	srcCfgTemplate.WithDefaults()

	t.Run("Simple", func(t *testing.T) {
		uniqKeysCount := 5
		tableName := "test_table"
		expectedItemsCount := prepareTableAndFeed(t, transferID, tableName, uniqKeysCount, 50)

		srcCfg := srcCfgTemplate
		srcCfg.Tables = []string{tableName}
		src, err := NewSource(transferID, &srcCfg, logger.Log, stats.NewSourceStats(solomon.NewRegistry(solomon.NewRegistryOpts())))
		require.NoError(t, err)

		pushedItems := waitExpectedEvents(t, src, expectedItemsCount)

		checkEventsOrder(t, pushedItems, expectedItemsCount/uniqKeysCount)
	})

	t.Run("Many tables", func(t *testing.T) {
		uniqKeysCount := 5
		tableNames := []string{"test_many_table_1", "test_many_table_2", "test_many_table_3"}
		expectedItemsCount := 0
		expectedItemsCount += prepareTableAndFeed(t, transferID, tableNames[0], uniqKeysCount, 10)
		expectedItemsCount += prepareTableAndFeed(t, transferID, tableNames[1], uniqKeysCount, 10)
		expectedItemsCount += prepareTableAndFeed(t, transferID, tableNames[2], uniqKeysCount, 10)

		srcCfg := srcCfgTemplate
		srcCfg.Tables = tableNames
		src, err := NewSource(transferID, &srcCfg, logger.Log, stats.NewSourceStats(solomon.NewRegistry(solomon.NewRegistryOpts())))
		require.NoError(t, err)

		pushedItems := waitExpectedEvents(t, src, expectedItemsCount)

		checkEventsOrder(t, pushedItems, expectedItemsCount/uniqKeysCount/len(tableNames))
	})

	t.Run("Custom feed", func(t *testing.T) {
		uniqKeysCount := 5
		tableName := "test_table_custom_feed"
		customFeedName := "custom_change_feed"
		expectedItemsCount := prepareTableAndFeed(t, customFeedName, tableName, uniqKeysCount, 20)

		srcCfg := srcCfgTemplate
		srcCfg.Tables = []string{tableName}
		srcCfg.ChangeFeedCustomName = customFeedName
		src, err := NewSource(transferID, &srcCfg, logger.Log, stats.NewSourceStats(solomon.NewRegistry(solomon.NewRegistryOpts())))
		require.NoError(t, err)

		pushedItems := waitExpectedEvents(t, src, expectedItemsCount)

		checkEventsOrder(t, pushedItems, expectedItemsCount/uniqKeysCount)
	})

	t.Run("Compound primary key", func(t *testing.T) {
		uniqKeysCount := 5
		updatesPerKey := 10
		tableName := "test_table_compound_key"
		tablePath := formTablePath(tableName)
		createTableAndFeed(t, db, transferID, tablePath,
			options.WithColumn("id_int", types.Optional(types.TypeUint64)),
			options.WithColumn("id_string", types.Optional(types.TypeString)),
			options.WithColumn("val", types.Optional(types.TypeInt64)),
			options.WithPrimaryKeyColumn("id_int", "id_string"),
		)

		var upsertQueries []string
		for i := 0; i < uniqKeysCount; i++ {
			for j := 0; j < uniqKeysCount; j++ {
				for k := 1; k <= updatesPerKey; k++ {
					upsertQueries = append(upsertQueries,
						fmt.Sprintf("UPSERT INTO `%s` (id_int, id_string, val) VALUES (%d, '%d', %d);", tablePath, i, j, k),
					)
				}
			}
		}
		ydbtable.ExecQueries(t, db, upsertQueries)

		srcCfg := srcCfgTemplate
		srcCfg.Tables = []string{tableName}
		src, err := NewSource(transferID, &srcCfg, logger.Log, stats.NewSourceStats(solomon.NewRegistry(solomon.NewRegistryOpts())))
		require.NoError(t, err)

		pushedItems := waitExpectedEvents(t, src, len(upsertQueries))

		checkEventsOrder(t, pushedItems, len(upsertQueries)/uniqKeysCount/uniqKeysCount)
	})

	t.Run("Sending synchronize events", func(t *testing.T) {
		t.Skip()
		// TODO - implement after TM-7382
	})

	t.Run("Use full path", func(t *testing.T) {
		t.Skip()
		// TODO - now it doesn't work
	})

	t.Run("Get up to date table schema", func(t *testing.T) {
		checkSchemaUpdateWithMode(t, db, transferID, "UPDATES", srcCfgTemplate)
		checkSchemaUpdateWithMode(t, db, transferID, "NEW_IMAGE", srcCfgTemplate)
		checkSchemaUpdateWithMode(t, db, transferID, "NEW_AND_OLD_IMAGES", srcCfgTemplate)
	})

	t.Run("Canon", func(t *testing.T) {
		tableName := "test_table_canon"
		tablePath := formTablePath(tableName)
		createTableAndFeed(t, db, transferID, tablePath,
			options.WithColumn("id_int", types.Optional(types.TypeUint64)),
			options.WithColumn("id_string", types.Optional(types.TypeString)),
			options.WithColumn("val_int", types.Optional(types.TypeInt64)),
			options.WithColumn("val_datetime", types.Optional(types.TypeDatetime)),
			options.WithPrimaryKeyColumn("id_int", "id_string"),
		)

		upsertQuery := func(idInt int, idStr string, valInt int, valDatetime string) string {
			return fmt.Sprintf("UPSERT INTO `%s` (id_int, id_string, val_int, val_datetime) VALUES (%d, '%s', %d, Datetime('%s'));",
				tablePath, idInt, idStr, valInt, valDatetime)
		}
		deleteQuery := func(idInt int, idStr string) string {
			return fmt.Sprintf("DELETE FROM `%s` WHERE id_int = %d AND id_string = '%s';", tablePath, idInt, idStr)
		}

		upsertQueries := []string{
			upsertQuery(1, "key_1", 123, "2019-09-16T00:00:00Z"),
			deleteQuery(1, "key_1"),
		}
		ydbtable.ExecQueries(t, db, upsertQueries)

		srcCfg := srcCfgTemplate
		srcCfg.Tables = []string{tableName}
		src, err := NewSource(transferID, &srcCfg, logger.Log, stats.NewSourceStats(solomon.NewRegistry(solomon.NewRegistryOpts())))
		require.NoError(t, err)

		pushedItems := waitExpectedEvents(t, src, len(upsertQueries))
		for i := range pushedItems {
			pushedItems[i].CommitTime = 0
			pushedItems[i].LSN = 0
		}

		canon.SaveJSON(t, pushedItems)
	})
}

func checkSchemaUpdateWithMode(t *testing.T, db *ydb.Driver, transferID string, mode ChangeFeedModeType, srcCfgTemplate YdbSource) {
	tableName := "schema_up_to_date_new_image" + "_" + string(mode)
	tablePath := formTablePath(tableName)
	createTableAndFeedWithMode(t, db, transferID, tablePath, mode,
		options.WithColumn("id", types.Optional(types.TypeUint64)),
		options.WithColumn("val", types.Optional(types.TypeString)),
		options.WithPrimaryKeyColumn("id"),
	)

	ydbtable.ExecQuery(t, db, fmt.Sprintf("UPSERT INTO `%s` (id, val) VALUES (%d, '%s');", tablePath, 1, "val_1"))

	srcCfg := srcCfgTemplate
	srcCfg.Tables = []string{tableName}
	src, err := NewSource(transferID, &srcCfg, logger.Log, stats.NewSourceStats(solomon.NewRegistry(solomon.NewRegistryOpts())))
	require.NoError(t, err)

	pushedItems := make([]abstract.ChangeItem, 0)
	sink := &asyncSinkMock{
		PushCallback: func(items []abstract.ChangeItem) {
			for _, changeItem := range items {
				logger.Log.Infof("QQQ::sink.Push: %s", changeItem.ToJSONString())
			}
			pushedItems = append(pushedItems, items...)
		},
	}

	wg := sync.WaitGroup{}
	wg.Add(1)
	errChan := make(chan error, 1)
	go func() {
		errChan <- src.Run(sink)
		wg.Done()
	}()

	waitingStartTime0 := time.Now()
	for len(pushedItems) != 1 {
		require.False(t, time.Since(waitingStartTime0) > time.Second*20)
		time.Sleep(100 * time.Millisecond)
	}

	require.NoError(t, db.Table().Do(context.Background(), func(ctx context.Context, s table.Session) error {
		return s.AlterTable(ctx, tablePath, options.WithAddColumn("new_val", types.Optional(types.TypeString)))
	}))
	ydbtable.ExecQuery(t, db, fmt.Sprintf("UPSERT INTO `%s` (id, val, new_val) VALUES (%d, '%s', '%s');", tablePath, 2, "val_2", "new_val_2"))

	waitingStartTime1 := time.Now()
	for len(pushedItems) != 2 {
		require.False(t, time.Since(waitingStartTime1) > time.Second*60)
		time.Sleep(100 * time.Millisecond)
	}

	src.Stop()
	wg.Wait()
	if err := <-errChan; err != nil {
		require.ErrorIs(t, err, context.Canceled)
	}

	require.Len(t, pushedItems, 2)
	require.Equal(t, []string{"id", "val"}, pushedItems[0].ColumnNames)
	require.Equal(t, []string{"id", "new_val", "val"}, pushedItems[1].ColumnNames)
}

// events with the same primary keys are ordered,
// but not ordered relative to events for records with other keys
func checkEventsOrder(t *testing.T, events []abstract.ChangeItem, expectedVal int) {
	if len(events) == 0 {
		return
	}

	keysCount := 0
	for _, col := range events[0].TableSchema.Columns() {
		if col.IsKey() {
			keysCount++
		} else {
			break
		}
	}
	require.Equal(t, len(events[0].ColumnNames), keysCount+1, "For test should be one not key column at the end")

	keyEventVal := make(map[string]int64)
	for _, event := range events {
		key := strings.Join(append(event.KeyVals(), event.Table), "|||")
		val := event.ColumnValues[keysCount].(int64)

		if _, ok := keyEventVal[key]; ok {
			require.True(t, val > keyEventVal[key])
		}
		keyEventVal[key] = val
	}

	for _, val := range keyEventVal {
		require.Equal(t, int64(expectedVal), val)
	}
}

func waitExpectedEvents(t *testing.T, src *Source, expectedItemsCount int) []abstract.ChangeItem {
	pushedItems := make([]abstract.ChangeItem, 0, expectedItemsCount)

	sink := &asyncSinkMock{
		PushCallback: func(items []abstract.ChangeItem) {
			pushedItems = append(pushedItems, items...)
		},
	}

	wg := sync.WaitGroup{}
	wg.Add(1)
	errChan := make(chan error, 1)
	go func() {
		errChan <- src.Run(sink)
		wg.Done()
	}()

	for len(pushedItems) != expectedItemsCount {
	}
	src.Stop()
	wg.Wait()
	if err := <-errChan; err != nil {
		require.ErrorIs(t, err, context.Canceled)
	}

	return pushedItems
}

func prepareTableAndFeed(t *testing.T, feedName, tableName string, differentKeysCount, updatesPerKey int) int {
	db := sourceTestDriver(t)
	tablePath := formTablePath(tableName)
	createTableAndFeed(t, db, feedName, tablePath,
		options.WithColumn("id", types.Optional(types.TypeUint64)),
		options.WithColumn("val", types.Optional(types.TypeInt64)),
		options.WithPrimaryKeyColumn("id"),
	)

	var upsertQueries []string
	for i := 0; i < differentKeysCount; i++ {
		for j := 1; j <= updatesPerKey; j++ {
			upsertQueries = append(upsertQueries,
				fmt.Sprintf("UPSERT INTO `%s` (id, val) VALUES (%d, %d);", tablePath, uint64(i), int64(j)),
			)
		}
	}
	ydbtable.ExecQueries(t, db, upsertQueries)

	return len(upsertQueries)
}

func createTableAndFeed(t *testing.T, db *ydb.Driver, feedName, tablePath string, opts ...options.CreateTableOption) {
	createTableAndFeedWithMode(t, db, feedName, tablePath, ChangeFeedModeNewImage, opts...)
}

func createTableAndFeedWithMode(t *testing.T, db *ydb.Driver, feedName, tablePath string, mode ChangeFeedModeType, opts ...options.CreateTableOption) {
	opts = append(opts, options.WithPartitions(options.WithUniformPartitions(partitionsCount)))

	require.NoError(t, db.Table().Do(context.Background(), func(ctx context.Context, s table.Session) error {
		return s.CreateTable(ctx, tablePath, opts...)
	}))

	require.NoError(t, createChangeFeedOneTable(context.Background(), db, tablePath, feedName, &YdbSource{ChangeFeedMode: mode}))
}

func formTablePath(tableName string) string {
	return "/" + path.Join(os.Getenv("YDB_DATABASE"), tableName)
}
