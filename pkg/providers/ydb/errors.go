package ydb

import (
	"slices"
	"strings"

	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/errors/coded"
	error_codes "github.com/transferia/transferia/pkg/errors/codes"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	ydb_go_sdk "github.com/ydb-platform/ydb-go-sdk/v3"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"
)

// WrapYDBError marks well-known YDB failures with error codes; already coded and unknown errors are returned unchanged.
// In particular, topic readers can already report some schema errors as MissingData.
func WrapYDBError(err error) error {
	return wrapYDBErrorWithCode(err, ydbErrorCode(err))
}

// WrapUnknownDatabaseError marks the explicit discovery error without
// changing the classification of other errors at the calling site.
func WrapUnknownDatabaseError(err error) error {
	var code coded.Code
	if isUnknownDatabase(err) {
		code = error_codes.YDBDatabaseNotFound
	}
	return wrapYDBErrorWithCode(err, code)
}

func wrapYDBErrorWithCode(err error, code coded.Code) error {
	var alreadyCoded coded.CodedError
	if code != "" && !xerrors.As(err, &alreadyCoded) {
		return coded.New(code, err)
	}
	return err
}

func wrapChangeFeedReadError(err error, customFeedName string) error {
	// UNKNOWN_TOPIC is an issue code in persqueue_error_codes_v1.proto.
	const unknownTopic = 500017
	var code coded.Code
	if customFeedName != "" && ydb_go_sdk.IsOperationErrorSchemeError(err) {
		ydb_go_sdk.IterateByIssues(err, func(_ string, issue Ydb.StatusIds_StatusCode, _ uint32) {
			if issue == unknownTopic {
				code = error_codes.YDBChangeFeedNotFound
			}
		})
	}
	return wrapYDBErrorWithCode(err, code)
}

func ydbErrorCode(err error) coded.Code {
	switch {
	case err == nil:
		return ""

	case ydb_go_sdk.IsOperationErrorOverloaded(err):
		return error_codes.YDBOverloaded

	case isUnknownDatabase(err):
		return error_codes.YDBDatabaseNotFound

	case ydb_go_sdk.IsOperationErrorSchemeError(err),
		ydb_go_sdk.IsOperationErrorNotFoundError(err),
		grpc_status.Code(err) == grpc_codes.NotFound,
		isTopicDiscoveryNotFound(err):
		return error_codes.YDBNotFound

	case ydb_go_sdk.IsOperationError(err, Ydb.StatusIds_UNAUTHORIZED),
		strings.Contains(err.Error(), "no access"):
		return error_codes.YDBAccessDenied

	case ydb_go_sdk.IsOperationErrorUnavailable(err),
		ydb_go_sdk.IsTransportError(err, grpc_codes.Unavailable):
		return error_codes.YDBUnavailable

	case strings.Contains(err.Error(), "cluster discovery failed"),
		strings.Contains(err.Error(), "failed to dial"),
		strings.Contains(err.Error(), "data source name"):
		return error_codes.YDBConnectionFailed
	}
	return ""
}

// Internal YDB discovery reports a missing database as Unauthenticated.
// Inspect the original gRPC status, since SDK wrappers include endpoint names
// and stack traces in their error strings.
func isUnknownDatabase(err error) bool {
	for cause := err; cause != nil; cause = xerrors.Unwrap(cause) {
		if transport, ok := cause.(interface{ GRPCStatus() *grpc_status.Status }); ok {
			status := transport.GRPCStatus()
			if status != nil && status.Code() == grpc_codes.Unauthenticated &&
				(status.Message() == "Unknown database" || strings.HasSuffix(status.Message(), ", Unknown database")) {
				return true
			}
		}
		if joined, ok := cause.(interface{ Unwrap() []error }); ok {
			return slices.ContainsFunc(joined.Unwrap(), isUnknownDatabase)
		}
	}
	return false
}

func isTopicDiscoveryNotFound(err error) bool {
	const noPath = "Discovery for all topics failed. The last error was: no path"
	// The federation SDK exposes operation status and issues only in the error text.
	for cause := err; cause != nil; cause = xerrors.Unwrap(cause) {
		message := cause.Error()
		if strings.HasSuffix(message, noPath) || strings.HasPrefix(message, "operation/NOT_FOUND (code = ") ||
			(strings.HasPrefix(message, "operation/") && strings.Contains(message, "{'"+noPath+"'")) {
			return true
		}
		// Federation retries can join the final operation error with an earlier transport error.
		if joined, ok := cause.(interface{ Unwrap() []error }); ok {
			return slices.ContainsFunc(joined.Unwrap(), isTopicDiscoveryNotFound)
		}
	}
	return false
}
