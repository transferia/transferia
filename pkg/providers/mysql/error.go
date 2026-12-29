package mysql

import (
	"strings"

	mysql_driver "github.com/go-mysql-org/go-mysql/mysql"
	mysql_driver2 "github.com/go-sql-driver/mysql"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/errors/coded"
	"github.com/transferia/transferia/pkg/errors/codes"
	"github.com/transferia/transferia/pkg/util"
)

func init() {}

func wrapReplicationError(err error) error {
	var classified coded.CodedError
	code := replicationErrorCode(err)
	if code == "" || xerrors.As(err, &classified) {
		return err
	}
	if code == codes.MySQLBinlogFirstFileMissing && !abstract.IsFatal(err) {
		return abstract.NewFatalError(coded.New(code, err))
	}
	return coded.New(code, err)
}

func replicationErrorCode(err error) coded.Code {
	var cause *mysql_driver.MyError
	if (!xerrors.As(err, &cause) && !xerrors.As(util.Unwrap(err), &cause)) || cause == nil {
		return ""
	}
	switch cause.Code {
	case mysql_driver.ER_ACCESS_DENIED_ERROR:
		return codes.InvalidCredential
	case mysql_driver.ER_DBACCESS_DENIED_ERROR, mysql_driver.ER_SPECIFIC_ACCESS_DENIED_ERROR:
		return codes.DatabaseAccessDenied
	case mysql_driver.ER_MASTER_FATAL_ERROR_READING_BINLOG:
		// 1236 also covers oversized transactions and malformed binlog events.
		if util.ContainsAnySubstrings(strings.ToLower(cause.Message),
			"could not find first log file",
			"purged required binary logs",
			"purged binary logs containing gtids",
			"required binlog files have been purged",
		) {
			return codes.MySQLBinlogFirstFileMissing
		}
	}
	return ""
}

func IsErrorCode(err error, errNumber uint16) bool {
	var mErr = new(mysql_driver2.MySQLError)
	if !xerrors.As(err, &mErr) {
		return false
	}
	return mErr.Number == errNumber
}

func IsErrorCodes(err error, codes map[int]bool) bool {
	var mErr = new(mysql_driver2.MySQLError)
	if !xerrors.As(err, &mErr) {
		return false
	}
	return codes[int(mErr.Number)]
}
