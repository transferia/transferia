package mysql

import (
	"context"
	"strings"

	mysql_driver "github.com/go-mysql-org/go-mysql/mysql"
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
)

func CheckMySQLBinlogRowImageFormat(source *MysqlSource, registry core_metrics.Registry) error {
	storage, err := NewStorage(source.ToStorageParams(), registry)
	if err != nil {
		return xerrors.Errorf("Cannot connect to the source database: %w", err)
	}
	defer storage.Close()
	return checkStorageRowImage(storage.DB, checkHomogeneousRowImage)
}

func checkStorageRowImage(db Queryable, check func(string) error) error {
	rows, err := db.QueryContext(context.Background(), "SELECT @@GLOBAL.binlog_row_image;")
	if err != nil {
		return xerrors.Errorf("Unable to check 'binlog_row_image': %w", err)
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return xerrors.Errorf("Unable to check 'binlog_row_image': %w", err)
		}
		return xerrors.New("Unable to check 'binlog_row_image': empty result")
	}
	var image string
	if err := rows.Scan(&image); err != nil {
		return xerrors.Errorf("Unable to parse 'binlog_row_image': %w", err)
	}
	return check(image)
}

func checkHomogeneousRowImage(image string) error {
	if strings.EqualFold(image, "minimal") {
		return xerrors.Errorf("Unsupported 'binlog_row_image': '%v', preferred value is 'full'", image)
	}
	return nil
}

func (c *Canal) checkBinlogRowFormat(check func(string) error) error {
	res, err := c.Execute("SHOW GLOBAL VARIABLES LIKE \"binlog_format\";")
	if err != nil {
		return xerrors.Errorf("failed to query binlog_format: %w", err)
	}
	var format string
	if res.RowNumber() > 0 {
		format, err = res.GetString(0, 1)
		if err != nil {
			return xerrors.Errorf("failed to read binlog_format: %w", err)
		}
	}
	return check(format)
}

func requireRowFormat(format string) error {
	if format != "ROW" {
		return abstract.NewFatalError(xerrors.Errorf("Expected binlog_format to be 'ROW' but got '%s'", format))
	}
	return nil
}

// CheckBinlogRowImage checks that MySQL's binlog_row_image matches image,
// ignoring case. It returns nil for non-MySQL servers and for MySQL versions
// before 5.6, which do not expose this variable.
func (c *Canal) CheckBinlogRowImage(image string) error {
	if c.cfg.Flavor != mysql_driver.MySQLFlavor {
		return nil
	}
	return c.checkRowImage(func(actual string) error {
		if actual != "" && !strings.EqualFold(actual, image) {
			return xerrors.Errorf("MySQL uses %s binlog row image, but we want %s", actual, image)
		}
		return nil
	})
}

func (c *Canal) checkRowImage(check func(string) error) error {
	res, err := c.Execute("SHOW GLOBAL VARIABLES LIKE \"binlog_row_image\"")
	if err != nil {
		return xerrors.Errorf("failed to execute SQL SHOW GLOBAL VARIABLES: %w", err)
	}
	var image string
	if res.RowNumber() > 0 {
		image, err = res.GetString(0, 1)
		if err != nil {
			return xerrors.Errorf("failed to read binlog_row_image: %w", err)
		}
	}
	return check(image)
}
