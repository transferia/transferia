package ydbtopic

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/util/jsonx"
	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topictypes"
)

func MessageData(t *testing.T, msg *topicreader.Message) []byte {
	t.Helper()
	data, err := io.ReadAll(msg)
	require.NoError(t, err)
	return data
}

func MessageDataForCanon(t *testing.T, msg *topicreader.Message) map[string]any {
	t.Helper()
	var data map[string]any
	require.NoError(t, jsonx.Unmarshal(MessageData(t, msg), &data))
	delete(data, "ts")
	delete(data, "caller")
	return data
}

func LoadMessages(t *testing.T, driver *ydb.Driver, consumer, topic string, expected int, handler func(string, int, *topicreader.Message)) {
	t.Helper()
	count := 0
	readUntil(t, driver, consumer, topic, readTimeout, func(name string, msg *topicreader.Message) bool {
		if handler != nil {
			handler(name, count, msg)
		}
		count++
		return count >= expected
	})
	require.Equal(t, expected, count)
}

func CheckData(t *testing.T, driver *ydb.Driver, consumer, topic string, check func(string) bool, timeout time.Duration) {
	t.Helper()
	found := false
	readUntil(t, driver, consumer, topic, timeout, func(_ string, msg *topicreader.Message) bool {
		found = found || check(string(MessageData(t, msg)))
		return found
	})
	require.True(t, found, "no matching message in topic %q within %s", topic, timeout)
}

const readTimeout = 20 * time.Second

// readUntil finishes the current batch before committing its offsets.
func readUntil(t *testing.T, driver *ydb.Driver, consumer, topic string, timeout time.Duration, visit func(string, *topicreader.Message) bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	reader, err := driver.Topic().StartReader(consumer, topicoptions.ReadTopic(topic),
		topicoptions.WithReaderCommitMode(topicoptions.CommitModeSync),
		topicoptions.WithAddDecoder(topictypes.CodecZstd, func(input io.Reader) (io.Reader, error) {
			return zstd.NewReader(input)
		}),
	)
	require.NoError(t, err)
	defer func() {
		closeCtx, cancelClose := context.WithTimeout(context.Background(), readTimeout)
		defer cancelClose()
		require.NoError(t, reader.Close(closeCtx))
	}()
	require.NoError(t, reader.WaitInit(ctx))

	for {
		batch, err := reader.ReadMessageBatch(ctx)
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == context.DeadlineExceeded {
			return
		}
		require.NoError(t, err)
		// YDB returns a database-qualified path; Logbroker can return "/topic".
		name := strings.TrimPrefix(batch.Topic(), strings.TrimSuffix(driver.Name(), "/")+"/")
		name = strings.TrimPrefix(name, "/")
		done := false
		for _, m := range batch.Messages {
			if visit(name, m) {
				done = true
			}
		}
		require.NoError(t, reader.Commit(ctx, batch))
		if done {
			return
		}
	}
}
