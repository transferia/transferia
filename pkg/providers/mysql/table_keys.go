package mysql

import (
	"slices"
	"strings"

	mysql_schema "github.com/go-mysql-org/go-mysql/schema"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/util/set"
	"go.ytsaurus.tech/library/go/core/log"
)

type tableKey struct {
	names     []string
	allowFake bool
}

type tableKeyPolicy interface {
	snapshotKey(abstract.TableID, []constraintColumn) (tableKey, error)
	// A nil result keeps the driver's PKColumns in their original order.
	binlogKey(id abstract.TableID, primaryKeySize int, columns []constraintColumn) ([]string, error)
	needsConstraints(primaryKeySize int) bool
}

type standardTableKeys struct {
	useFake bool
}

var _ tableKeyPolicy = standardTableKeys{useFake: false}

func (k standardTableKeys) snapshotKey(_ abstract.TableID, constraints []constraintColumn) (tableKey, error) {
	var primary, other []string
	for _, column := range constraints {
		if column.ConstraintName.Valid && column.ConstraintName.String == "PRIMARY" {
			primary = append(primary, column.Col.ColumnName)
		} else {
			other = append(other, column.Col.ColumnName)
		}
	}
	names := primary
	if len(names) == 0 {
		names = other
	}
	return tableKey{names: uniq(names), allowFake: k.useFake}, nil
}

func (standardTableKeys) needsConstraints(primaryKeySize int) bool {
	return primaryKeySize != 1
}

// Canal uses one fallback constraint. Snapshot historically combines their columns.
func (standardTableKeys) binlogKey(id abstract.TableID, primaryKeySize int, columns []constraintColumn) ([]string, error) {
	constraints := groupConstraints(columns)
	for name, names := range constraints {
		if primaryKeySize == 0 {
			// A UNIQUE key and a same-named foreign key can share a column at different positions.
			fallback := uniq(names)
			logger.Log.Infof("use %v(%v) constraint as primary key for %v", name, fallback, id)
			return fallback, nil
		}
		if strings.EqualFold(name, "primary") {
			if len(names) != primaryKeySize {
				logger.Log.Warnf("primary constraint %v on %v differs in size from the %d columns reported by the driver", names, id, primaryKeySize)
				return nil, nil
			}
			return names, nil
		}
	}
	return nil, nil
}

func groupConstraints(columns []constraintColumn) map[string][]string {
	// Within one table, UNIQUE and FOREIGN KEY rows can differ only in ReferencesTable.
	type constraintPosition struct {
		name     string
		column   string
		position int
	}
	seen := set.New[constraintPosition]()
	grouped := make(map[string][]string)
	for _, column := range columns {
		if !column.ConstraintName.Valid {
			continue
		}
		key := constraintPosition{
			name:     column.ConstraintName.String,
			column:   column.Col.ColumnName,
			position: column.Position,
		}
		if seen.Contains(key) {
			continue
		}
		seen.Add(key)
		grouped[key.name] = append(grouped[key.name], key.column)
	}
	return grouped
}

func (c *Canal) resolveTableKey(id abstract.TableID, table *mysql_schema.Table) error {
	// A concurrent ALTER between SHOW FULL COLUMNS and SHOW INDEX can leave a -1 index.
	for _, index := range table.PKColumns {
		if index < 0 || index >= len(table.Columns) {
			return xerrors.Errorf("invalid driver primary key column index %d for table %v (column count %d)", index, id, len(table.Columns))
		}
	}
	primaryKeySize := len(table.PKColumns)
	if !c.keys.needsConstraints(primaryKeySize) {
		return nil
	}
	columns, err := c.loadTableConstraints(id.Namespace, id.Name)
	if err != nil {
		return xerrors.Errorf("Unable to load constraints for table %v: %w", id, err)
	}
	names, err := c.keys.binlogKey(id, primaryKeySize, columns)
	if err != nil {
		return xerrors.Errorf("cannot select binlog key for %v: %w", id, err)
	}
	if names == nil {
		return nil
	}
	if inferred := keyNamesFromConstraints(columns)[id]; !slices.Equal(names, inferred) {
		logger.Log.Info("DEBUG TM-9031 REPLICATION: new inferred key columns differs from current cols",
			log.String("table", id.String()), log.Strings("old_keys", names), log.Strings("new_keys", inferred))
	}
	indices := make(map[string]int, len(table.Columns))
	for i, col := range table.Columns {
		indices[col.Name] = i
	}
	key := make([]int, len(names))
	for i, name := range names {
		index, ok := indices[name]
		if !ok {
			return xerrors.Errorf("cannot use unknown column %v as part of primary key, table = %v", name, id)
		}
		key[i] = index
	}
	table.PKColumns = key
	return nil
}
