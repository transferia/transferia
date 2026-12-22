package ydb

import (
	"bytes"
	"math"

	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/parsers"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicreader"
)

type batchWithSize struct {
	pendingID uint64
	ydbBatch  *topicreader.Batch

	totalSize    uint64
	messageBatch parsers.MessageBatch
}

func newBatchWithSize(batch *topicreader.Batch, pendingID uint64) (batchWithSize, error) {
	var totalSize uint64
	var parsed parsers.MessageBatch
	if len(batch.Messages) > 0 {
		partition := batch.PartitionID()
		if partition < 0 || partition > math.MaxUint32 {
			return batchWithSize{}, xerrors.Errorf("invalid YDB partition ID: %d", partition)
		}
		parsed.Topic = batch.Topic()
		parsed.Partition = uint32(partition)
		parsed.Messages = make([]parsers.Message, len(batch.Messages))
	}
	for i, msg := range batch.Messages {
		buf := new(bytes.Buffer)
		size, err := buf.ReadFrom(msg)
		if err != nil {
			return batchWithSize{}, err
		}

		totalSize += uint64(size)
		parsed.Messages[i].Value = buf.Bytes()
		parsed.Messages[i].WriteTime = msg.WrittenAt
		parsed.Messages[i].Offset = uint64(msg.Offset)
	}

	return batchWithSize{
		pendingID:    pendingID,
		ydbBatch:     batch,
		totalSize:    totalSize,
		messageBatch: parsed,
	}, nil
}
