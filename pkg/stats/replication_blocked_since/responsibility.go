package replication_blocked_since

import (
	"github.com/transferia/transferia/pkg/errors/coded"
	"github.com/transferia/transferia/pkg/errors/codes"
)

// Only attribute failures with an explicit cause. Network errors, missing
// objects and overloaded dependencies can originate on either side.
func responsibility(code string) string {
	switch coded.Code(code) {
	case codes.InvalidCredential, codes.DatabaseAccessDenied, codes.ConnmanPermissionDenied,
		codes.PostgresDDLPermissionDenied, codes.PostgresReplicationSlotPermissionDenied,
		codes.PostgresPgDumpPermissionDenied, codes.YTAccessDenied, codes.YTAccountLimitExceeded,
		codes.YDBAccessDenied, codes.IcebergCatalogAccessDenied:
		return "user"
	case codes.RuntimeMainWorkerRestart, codes.RuntimePodRestart:
		return "service"
	default:
		return "unknown"
	}
}
