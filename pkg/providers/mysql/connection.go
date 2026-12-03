package mysql

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"fmt"
	"net"
	"time"

	mysql_driver2 "github.com/go-sql-driver/mysql"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/errors/coded"
	error_codes "github.com/transferia/transferia/pkg/errors/codes"
	"github.com/transferia/transferia/pkg/util"
	"github.com/transferia/transferia/pkg/xtls"
)

func CreateCertPool(certPEMFile string, rootCAFiles []string) (*x509.CertPool, error) {
	if certPEMFile == "" {
		return xtls.Pool(rootCAFiles)
	} else {
		pool := x509.NewCertPool()
		if ok := pool.AppendCertsFromPEM([]byte(certPEMFile)); !ok {
			return nil, xerrors.New("Can't add cert PEM to pool")
		}
		return pool, nil
	}
}

func decorateIPv6HostWithBraces(host string) string {
	ip := net.ParseIP(host)
	if ip != nil && ip.To4() == nil {
		// it's ipv6 address
		return fmt.Sprintf("[%v]", host)
	}
	return host
}

func Connect(params *ConnectionParams, configAction func(config *mysql_driver2.Config) error) (*sql.DB, error) {
	return ConnectContext(context.Background(), params, configAction)
}

func ConnectContext(ctx context.Context, params *ConnectionParams, configAction func(config *mysql_driver2.Config) error) (*sql.DB, error) {
	config := mysql_driver2.NewConfig()

	// default settings
	config.Net = "tcp"

	// user settings
	config.Addr = fmt.Sprintf("%v:%v", decorateIPv6HostWithBraces(params.Host), params.Port)
	config.User = params.User
	config.Passwd = params.Password
	config.DBName = params.Database
	config.Loc = params.Location

	if params.TLS {
		certPool, err := CreateCertPool(params.CertPEMFile, params.RootCAFiles)
		if err != nil {
			return nil, xerrors.Errorf("Can't configure TLS: %w", err)
		}
		tlsConfig := &tls.Config{
			InsecureSkipVerify: true,
			RootCAs:            certPool,
		}
		config.TLSConfig = "custom"
		if err := mysql_driver2.RegisterTLSConfig("custom", tlsConfig); err != nil {
			return nil, xerrors.Errorf("Can't configure TLS: %w", err)
		}
	}

	if configAction != nil {
		if err := configAction(config); err != nil {
			return nil, xerrors.Errorf("Config custom action error: %w", err)
		}
	}

	if config.AllowAllFiles {
		return nil, xerrors.New("Config parameter 'AllowAllFiles' is not allowed ")
	}

	connector, err := mysql_driver2.NewConnector(config)
	if err != nil {
		return nil, xerrors.Errorf("Can't create connector: %w", err)
	}

	rollbacks := util.Rollbacks{}
	defer rollbacks.Do()

	db := sql.OpenDB(connector)
	rollbacks.AddCloser(db, logger.Log, "cannot close database")

	pingCtx, cancel := context.WithTimeout(ctx, time.Second*10)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		// DNS resolution errors (match by type or by common message patterns from drivers)
		var dnsErr *net.DNSError
		if xerrors.As(err, &dnsErr) {
			return nil, coded.Errorf(error_codes.MySQLDNSResolutionFailed, "Can't ping server: %w", err)
		}
		// Check for connection timeout / dial errors
		var opErr *net.OpError
		if (xerrors.As(err, &opErr) && opErr.Op == "dial") || xerrors.Is(err, context.DeadlineExceeded) {
			return nil, coded.Errorf(error_codes.Dial, "Can't ping server: %w", err)
		}
		// MySQL error 1049 (42000): Unknown database
		if IsErrorCode(err, ErrCodeUnknownDatabase) {
			return nil, coded.Errorf(error_codes.MySQLUnknownDatabase, "Can't ping server: %w", err)
		}
		if IsErrorCode(err, ErrCodeDBAccessDenied) {
			return nil, coded.Errorf(error_codes.DatabaseAccessDenied, "Can't ping server: %w", err)
		}
		// MySQL error 1045 (28000): Access denied for user ...
		if IsErrorCode(err, ErrCodeInvalidCredential) {
			return nil, coded.Errorf(error_codes.InvalidCredential, "Can't ping server: %w", err)
		}
		return nil, xerrors.Errorf("Can't ping server: %w", err)
	}

	_, err = db.ExecContext(ctx, "SET NAMES 'utf8mb4';")
	if err != nil {
		return nil, xerrors.Errorf("Can't set names: %w", err)
	}

	rollbacks.Cancel()
	return db, nil
}
