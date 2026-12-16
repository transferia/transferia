package dblog

import (
	"context"
	"slices"

	"github.com/jackc/pgconn"
	"github.com/jackc/pgx/v4"
	"github.com/transferia/transferia/library/go/core/xerrors"
)

// RoutingRequiresUTF8 reports whether any range routes rows by a text key.
func RoutingRequiresUTF8(parts ...Part) bool {
	return slices.ContainsFunc(parts, func(part Part) bool {
		return part.Mode == TableModeRanges && HasTextKey(part.PrimaryKey)
	})
}

// SnapshotConnectionConfig validates each snapshot connection against the saved key metadata.
func SnapshotConnectionConfig(part Part) func(*pgx.ConnConfig) *pgx.ConnConfig {
	requireUTF8 := RoutingRequiresUTF8(part)
	return func(config *pgx.ConnConfig) *pgx.ConnConfig {
		config = ReaderConnectionConfig(config, requireUTF8)
		// Stored chunk cursors use ordinary SQL string literals.
		config.RuntimeParams["standard_conforming_strings"] = "on"
		// This pgconn hook runs before the pool's separate AfterConnect initializes codecs.
		previous := config.Config.AfterConnect
		config.Config.AfterConnect = func(ctx context.Context, conn *pgconn.PgConn) error {
			if previous != nil {
				if err := previous(ctx, conn); err != nil {
					return err
				}
			}
			// Use ISO output for text cursors only after PostgreSQL applies the role's
			// and database's date order, which also affects snapshot filter literals.
			if _, err := conn.Exec(ctx, "SET SESSION DateStyle TO ISO").ReadAll(); err != nil {
				return xerrors.Errorf("set DBLog snapshot DateStyle: %w", err)
			}
			return nil
		}
		return config
	}
}

func ReaderConnectionConfig(config *pgx.ConnConfig, requireUTF8 bool) *pgx.ConnConfig {
	config = config.Copy()
	config.RuntimeParams["extra_float_digits"] = "3"
	if !requireUTF8 {
		return config
	}
	previous := config.AfterConnect
	config.AfterConnect = func(ctx context.Context, conn *pgconn.PgConn) error {
		if previous != nil {
			if err := previous(ctx, conn); err != nil {
				return err
			}
		}
		if conn.ParameterStatus("server_encoding") != "UTF8" || conn.ParameterStatus("client_encoding") != "UTF8" {
			return xerrors.New("DBLog text routing requires UTF8 on the actual source connection")
		}
		return nil
	}
	return config
}

func (p *Planner) walEncoding(ctx context.Context) (string, string, error) {
	walConfig, err := p.WALConfig()
	if err != nil {
		return "", "", xerrors.Errorf("WAL connection configuration: %w", err)
	}
	conn, err := pgconn.ConnectConfig(ctx, walConfig)
	if err != nil {
		return "", "", xerrors.Errorf("actual WAL connection preflight: %w", err)
	}
	defer conn.Close(context.Background())
	server, client := conn.ParameterStatus("server_encoding"), conn.ParameterStatus("client_encoding")
	if server == "" || client == "" {
		return "", "", xerrors.Errorf("actual WAL handshake did not report server/client encoding")
	}
	return server, client, nil
}
