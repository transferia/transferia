package mysql

import (
	"context"
	"database/sql"

	"github.com/transferia/transferia/library/go/core/xerrors"
)

type binlogSettings struct {
	flavor   string
	gtid     bool
	logBin   bool
	format   string
	rowImage string
}

const binlogSettingsQuery = "SELECT @@GLOBAL.log_bin, @@GLOBAL.binlog_format, @@GLOBAL.binlog_row_image"

func readBinlogSettings(ctx context.Context, conn *sql.Conn) (binlogSettings, error) {
	var settings binlogSettings
	flavor, _, err := readMySQLVersion(ctx, conn)
	if err != nil {
		return settings, xerrors.Errorf("read MySQL version: %w", err)
	}
	settings.flavor = flavor
	settings.gtid, err = isGtidModeEnabled(ctx, conn, flavor)
	if err != nil {
		return settings, xerrors.Errorf("read GTID mode: %w", err)
	}
	err = conn.QueryRowContext(ctx, binlogSettingsQuery).Scan(&settings.logBin, &settings.format, &settings.rowImage)
	if err != nil {
		return settings, xerrors.Errorf("read binlog settings: %w", err)
	}
	return settings, nil
}

// Check the reader's own server. A new attempt can connect to a different host.
func (c *Canal) checkReaderSettings(gtid bool, check func(binlogSettings) error) error {
	result, err := c.Execute(binlogSettingsQuery)
	if err != nil {
		return xerrors.Errorf("read reader binlog settings: %w", err)
	}
	defer result.Close()
	if result.RowNumber() != 1 {
		return xerrors.New("missing reader binlog settings")
	}
	logBin, err := result.GetInt(0, 0)
	if err != nil {
		return xerrors.Errorf("read log_bin: %w", err)
	}
	format, err := result.GetString(0, 1)
	if err != nil {
		return xerrors.Errorf("read binlog_format: %w", err)
	}
	image, err := result.GetString(0, 2)
	if err != nil {
		return xerrors.Errorf("read binlog_row_image: %w", err)
	}
	return check(binlogSettings{flavor: c.cfg.Flavor, gtid: gtid, logBin: logBin != 0, format: format, rowImage: image})
}
