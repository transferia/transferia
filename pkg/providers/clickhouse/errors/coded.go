package errors

import (
	"net"

	"github.com/ClickHouse/ch-go/proto"
	clickhouse_go "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/errors/coded"
	error_codes "github.com/transferia/transferia/pkg/errors/codes"
)

// WrapConnectError marks connection-stage failures with error codes; already coded and unknown errors are returned unchanged.
func WrapConnectError(err error) error {
	var alreadyCoded coded.CodedError
	var opErr *net.OpError
	var dnsErr *net.DNSError
	if (xerrors.As(err, &opErr) || xerrors.As(err, &dnsErr)) && !xerrors.As(err, &alreadyCoded) {
		return coded.New(error_codes.Dial, err)
	}
	return WrapQueryError(err)
}

func WrapQueryError(err error) error {
	var alreadyCoded coded.CodedError
	if code := queryErrorCode(err); code != "" && !xerrors.As(err, &alreadyCoded) {
		return coded.New(code, err)
	}
	return err
}

// WrapDistributedDDLError recognizes errors specific to executing distributed DDL.
func WrapDistributedDDLError(err error) error {
	var alreadyCoded coded.CodedError
	var exception *clickhouse_go.Exception
	// Code 701 identifies a missing cluster without changing the existing DDL fallback criteria.
	if !xerrors.As(err, &alreadyCoded) &&
		(IsDistributedDDLError(err) || (xerrors.As(err, &exception) && proto.Error(exception.Code) == proto.ErrClusterDoesntExist)) {
		return coded.New(error_codes.ClickHouseDistributedDDLUnavailable, err)
	}
	return err
}

func queryErrorCode(err error) coded.Code {
	var exception *clickhouse_go.Exception
	if !xerrors.As(err, &exception) {
		return ""
	}
	switch proto.Error(exception.Code) {
	case proto.ErrAuthenticationFailed:
		return error_codes.InvalidCredential
	case proto.ErrQueryIsProhibited:
		if IsDistributedDDLError(err) {
			return error_codes.ClickHouseDistributedDDLUnavailable
		}
	case proto.ErrAccessDenied:
		return error_codes.DatabaseAccessDenied
	}
	return ""
}
