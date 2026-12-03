package pgerrors

import (
	"regexp"

	"github.com/jackc/pgconn"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/errors/coded"
	error_codes "github.com/transferia/transferia/pkg/errors/codes"
)

// Wrap marks well-known PostgreSQL failures with error codes; already coded and unknown errors are returned unchanged.
func Wrap(err error) error {
	var alreadyCoded coded.CodedError
	if code := errorCode(err); code != "" && !xerrors.As(err, &alreadyCoded) {
		return coded.New(code, err)
	}
	return err
}

func errorCode(err error) coded.Code {
	var pgErr *pgconn.PgError
	if !xerrors.As(err, &pgErr) {
		return ""
	}
	switch PgErrorCode(pgErr.Code) {
	case ErrcTooManyConnections:
		return error_codes.PostgresTooManyConnections
	case ErrcLockNotAvailable:
		return error_codes.PostgresLockTimeout
	case ErrcInvalidCatalogName:
		return error_codes.PostgresDatabaseNotFound
	case ErrcInsufficientPrivilege:
		// During a query, 42501 can refer to an individual table or schema.
		if pgErr.Severity != "FATAL" {
			return ""
		}
	}
	return LoginErrorCode(err)
}

var odysseyUserBlocked = regexp.MustCompile(`^odyssey: ([[:alnum:]]+: )?user blocked:`)

// LoginErrorCode prefers an explicit database access denial when several host probes failed.
func LoginErrorCode(errs ...error) coded.Code {
	var code coded.Code
	for _, err := range errs {
		var pgErr *pgconn.PgError
		if !xerrors.As(err, &pgErr) {
			continue
		}
		switch PgErrorCode(pgErr.Code) {
		case ErrcInsufficientPrivilege:
			return error_codes.DatabaseAccessDenied
		case ErrcInvalidAuthSpec:
			if odysseyUserBlocked.MatchString(pgErr.Message) {
				return error_codes.DatabaseAccessDenied
			}
			code = error_codes.InvalidCredential
		case ErrcInvalidPassword:
			code = error_codes.InvalidCredential
		}
	}
	return code
}
