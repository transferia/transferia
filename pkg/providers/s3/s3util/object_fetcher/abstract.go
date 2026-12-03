package object_fetcher

import (
	"context"

	s3_reader "github.com/transferia/transferia/pkg/providers/s3/reader"
	"github.com/transferia/transferia/pkg/providers/s3/s3util/file"
)

type ObjectFetcher interface {
	RunBackgroundThreads(errCh chan error)

	// FetchObjects derives a list of new objects that need replication from a configured source.
	// This can be a creation event messages from an SQS, SNS, Pub/Sub queue or directly by reading the full object list from the s3 bucket itself.
	FetchObjects(reader s3_reader.Reader, recordResponseForMetrics ...func()) ([]file.File, error)

	// Commit persist the processed object to some state.
	// For SQS it deletes the processed messages, for SNS/PubSub it Ack the processed messages
	// and for normal S3 bucket polling it stores the latest object that was read to the transfer state.
	Commit(fileName string) error

	// CheckSource probes the bucket or queue without consuming messages or recording objects.
	CheckSource(context.Context) error

	Close() error
}
