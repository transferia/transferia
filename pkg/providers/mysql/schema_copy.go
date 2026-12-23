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

// SchemaCopyPlan translates the phase settings for both capture and application.
func (s *MysqlDumpSteps) SchemaCopyPlan() schemacopy.Plan {
	return schemacopy.Plan{
		Tables:                s.Tables,
		Views:                 s.View,
		Routines:              s.Routine,
		Triggers:              s.Trigger,
		IndexesAndForeignKeys: s.IndexesAndForeignKeys,
	}
}

func copySchema(
	source *MysqlSource,
	load mysqlSchemaLoadRequest,
	pushers []abstract.Pusher,
	objectFilter abstract.Includeable,
	registry core_metrics.Registry,
) error {
	request := schemacopy.Request{
		Connection:     nil,
		Databases:      nil,
		RoutineUser:    "",
		ObjectFilter:   objectFilter.Include,
		TableFilter:    load.tableFilter.includes,
		Plan:           load.steps.SchemaCopyPlan(),
		Pushers:        pushers,
		CapturedTables: load.capturedTables,
	}
	if request.NeedsSource() {
		storage, err := NewStorage(source.ToStorageParams(), registry)
		if err != nil {
			return xerrors.Errorf("unable to create mysql storage: %w", err)
		}
		defer storage.Close()

		request.Databases, err = listDatabases(source, storage)
		if err != nil {
			return xerrors.Errorf("cannot discover databases to transfer: %w", err)
		}
		request.Connection = sqlx.NewDb(storage.DB, "mysql")
		request.RoutineUser = storage.ConnectionParams.User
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
