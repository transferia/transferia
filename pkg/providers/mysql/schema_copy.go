package mysql

import (
	"github.com/jmoiron/sqlx"
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/providers/mysql/schemacopy"
)

const indexBuildConcurrency = 4

// schemaTableFilter limits schema extraction to a subset of source tables.
// A nil filter includes every table selected by the source endpoint.
type schemaTableFilter map[abstract.TableID]struct{}

func newSchemaTableFilter(tables []abstract.TableDescription) schemaTableFilter {
	result := make(schemaTableFilter, len(tables))
	for _, table := range tables {
		result[table.ID()] = struct{}{}
	}
	return result
}

func (f schemaTableFilter) includes(table abstract.TableID) bool {
	if f == nil {
		return true
	}
	_, ok := f[table]
	return ok
}

func copySchema(
	source *MysqlSource,
	steps *MysqlDumpSteps,
	pushers []abstract.Pusher,
	objectFilter abstract.Includeable,
	tableFilter schemaTableFilter,
	registry core_metrics.Registry,
) error {
	if !steps.AnyStepIsTrue() {
		return nil
	}

	storage, err := NewStorage(source.ToStorageParams(), registry)
	if err != nil {
		return xerrors.Errorf("unable to create mysql storage: %w", err)
	}
	defer storage.Close()

	databases, err := listDatabases(source, storage)
	if err != nil {
		return xerrors.Errorf("Cannot discover databases list to be transfered: %w", err)
	}

	request := schemacopy.Request{
		Connection:   sqlx.NewDb(storage.DB, "mysql"),
		Databases:    databases,
		RoutineUser:  storage.ConnectionParams.User,
		ObjectFilter: objectFilter.Include,
		TableFilter:  tableFilter.includes,
		Plan: schemacopy.Plan{
			Tables:                steps.Tables,
			Views:                 steps.View,
			Routines:              steps.Routine,
			Triggers:              steps.Trigger,
			IndexesAndForeignKeys: steps.IndexesAndForeignKeysEnabled(),
		},
		Pushers: pushers,
	}
	if err := schemacopy.Copy(request); err != nil {
		return xerrors.Errorf("unable to copy MySQL schema: %w", err)
	}
	return nil
}

func listDatabases(source *MysqlSource, storage *Storage) ([]string, error) {
	allTables, err := storage.TableList(nil)
	if err != nil {
		return nil, xerrors.Errorf("unable to list tables for inferring databases: %w", err)
	}

	databases := make(map[string]bool)
	for table := range allTables {
		if source.Include(table) {
			databases[table.Namespace] = true
		}
	}

	result := make([]string, 0, len(databases))
	for database := range databases {
		result = append(result, database)
	}
	return result, nil
}
