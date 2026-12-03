package s3raw

import (
	"compress/gzip"
	"compress/zlib"
	"context"
	"strings"

	"github.com/aws/aws-sdk-go/aws"
	aws_s3 "github.com/aws/aws-sdk-go/service/s3"
	"github.com/aws/aws-sdk-go/service/s3/s3iface"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/providers/s3/encryption"
	"github.com/transferia/transferia/pkg/stats"
)

// NewS3RawReader returns a reader of the object. When encryptionKey is set, the object is decrypted before
// decompression, as S3 destinations encrypt compressed data; nil means a plaintext object.
func NewS3RawReader(ctx context.Context, client s3iface.S3API, bucket string, key string, encryptionKey *encryption.Key, metrics *stats.SourceStats) (S3RawReader, error) {
	sourceCheckMetrics := metrics.SourceChecks().Source()
	fetcher, err := newS3Fetcher(ctx, client, bucket, key, sourceCheckMetrics)
	if err != nil {
		return nil, xerrors.Errorf("unable to create S3Fetcher, err: %w", err)
	}

	// Check ContentEncoding from S3 metadata to avoid double decompression
	// If ContentEncoding is set, AWS SDK automatically decompresses, so we shouldn't apply wrapper
	headObj, err := client.HeadObjectWithContext(
		ctx,
		&aws_s3.HeadObjectInput{
			Bucket: aws.String(bucket),
			Key:    aws.String(key),
		},
	)
	if err != nil {
		return nil, xerrors.Errorf("unable to get head object, err: %w", err)
	}
	sourceCheckMetrics.RecordResponse()
	var contentEncoding string
	if headObj.ContentEncoding != nil {
		contentEncoding = strings.ToLower(*headObj.ContentEncoding)
	}

	var reader S3RawReader

	// Only apply compression wrapper if:
	// 1. File has .gz/.zlib extension AND
	// 2. ContentEncoding is not set (AWS SDK won't auto-decompress)
	if strings.HasSuffix(key, ".gz") && (contentEncoding != "gzip" && contentEncoding != "x-gzip") { // A recipient SHOULD consider "x-gzip" to be equivalent to "gzip". see RFC 7230 4.2.3
		reader, err = newWrappedReader(fetcher, metrics, encryptionKey, gzip.NewReader)
		if err != nil {
			return nil, xerrors.Errorf("unable to create new wrapped reader in '.gz' branch, file: %s, err: %w", key, err)
		}
	} else if strings.HasSuffix(key, ".zlib") && contentEncoding != "deflate" { // deflate is content encoding for zlib. see RFC 7230 4.2.2
		reader, err = newWrappedReader(fetcher, metrics, encryptionKey, zlib.NewReader)
		if err != nil {
			return nil, xerrors.Errorf("unable to create new wrapped reader in '.zlib' branch, file: %s, err: %w", key, err)
		}
	} else {
		reader, err = newS3RawReader(fetcher, metrics)
		if err != nil {
			return nil, xerrors.Errorf("unable to create new wrapped reader, file: %s, err: %w", key, err)
		}
		if encryptionKey != nil {
			reader = newDecryptingReader(reader, encryptionKey)
		}
	}

	return reader, nil
}
