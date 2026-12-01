package schemacopy

import (
	"github.com/jmoiron/sqlx"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
)

// Plan identifies the schema object types copied by a request.
type Plan struct {
	Tables                bool
	Views                 bool
	Routines              bool
	Triggers              bool
	IndexesAndForeignKeys bool
}

type Request struct {
	Connection   *sqlx.DB
	Databases    []string
	RoutineUser  string
	ObjectFilter func(abstract.TableID) bool
	TableFilter  func(abstract.TableID) bool
	Plan         Plan
	Pushers      []abstract.Pusher
}

// Copy extracts, parses, and applies the schema objects selected by request.
func Copy(request Request) error {
	if !request.Plan.any() {
		return nil
	}
	if request.Connection == nil {
		return xerrors.New("schema copy connection is nil")
	}

	selectedObjects := tableFilter(request.ObjectFilter)
	selectedTables := tableFilter(request.TableFilter)
	if request.Plan.Routines {
		routineDDLs, err := extractRoutineDDLs(request.Connection, request.Databases, request.RoutineUser)
		if err != nil {
			return xerrors.Errorf("unable to extract routine DDL: %w", err)
		}
		if err := applyDDLs(routineDDLs, request.Pushers[0]); err != nil {
			return xerrors.Errorf("unable to apply routine DDL: %w", err)
		}
	}

	if request.Plan.Tables || request.Plan.IndexesAndForeignKeys {
		objects, err := extractTableDDLs(request.Connection, request.Databases, selectedObjects, selectedTables)
		if err != nil {
			return xerrors.Errorf("unable to extract table DDL: %w", err)
		}
		if request.Plan.Tables {
			if err := applyDDLs(objects.tables, request.Pushers[0]); err != nil {
				return xerrors.Errorf("unable to apply table DDL: %w", err)
			}
		}
		if request.Plan.IndexesAndForeignKeys {
			if err := applyDDLsConcurrently(objects.indexes, request.Pushers); err != nil {
				return xerrors.Errorf("unable to apply index DDL: %w", err)
			}
			if err := applyDDLs(objects.constraints, request.Pushers[0]); err != nil {
				return xerrors.Errorf("unable to apply foreign key DDL: %w", err)
			}
		}
	}

	if request.Plan.Views {
		viewDDLs, err := extractViewDDLs(request.Connection, request.Databases, selectedObjects)
		if err != nil {
			return xerrors.Errorf("unable to extract view DDL: %w", err)
		}
		if err := applyDDLs(viewDDLs, request.Pushers[0]); err != nil {
			return xerrors.Errorf("unable to apply view DDL: %w", err)
		}
	}

	if request.Plan.Triggers {
		triggerDDLs, err := extractTriggerDDLs(request.Connection, request.Databases)
		if err != nil {
			return xerrors.Errorf("unable to extract trigger DDL: %w", err)
		}
		if err := applyDDLs(triggerDDLs, request.Pushers[0]); err != nil {
			return xerrors.Errorf("unable to apply trigger DDL: %w", err)
		}
	}

	return nil
}

func (p Plan) any() bool {
	return p.Tables || p.IndexesAndForeignKeys || p.Views || p.Routines || p.Triggers
}

type tableFilter func(abstract.TableID) bool

func (f tableFilter) includes(table abstract.TableID) bool {
	return f == nil || f(table)
}
