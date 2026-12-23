package schemacopy

import (
	"context"
	"database/sql"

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
	// Copy uses CapturedTables instead of discovering tables, even for an empty selection.
	CapturedTables *TableDDL
}

// NeedsSource reports whether this plan still has objects to read from MySQL.
func (r Request) NeedsSource() bool {
	return r.Plan.Routines || r.Plan.Views || r.Plan.Triggers ||
		(r.CapturedTables == nil && (r.Plan.Tables || r.Plan.IndexesAndForeignKeys))
}

// Copy extracts, parses, and applies the schema objects selected by request.
func Copy(request Request) error {
	if !request.Plan.any() {
		return nil
	}
	if request.NeedsSource() && request.Connection == nil {
		return xerrors.New("schema copy connection is nil")
	}

	tables := request.CapturedTables
	if tables != nil {
		if err := tables.checkPlan(request.Plan); err != nil {
			return xerrors.Errorf("cannot apply captured table DDL: %w", err)
		}
		tables = tables.forPlan(request.Plan)
	}

	selectedObjects := tableFilter(request.ObjectFilter)
	if request.Plan.Routines {
		routineDDLs, err := extractRoutineDDLs(request.Connection, request.Databases, request.RoutineUser)
		if err != nil {
			return xerrors.Errorf("unable to extract routine DDL: %w", err)
		}
		if err := applyDDLs(routineDDLs, request.Pushers[0]); err != nil {
			return xerrors.Errorf("unable to apply routine DDL: %w", err)
		}
	}

	if tables == nil {
		var err error
		tables, err = ReadTableDDL(request)
		if err != nil {
			return xerrors.Errorf("unable to extract table DDL: %w", err)
		}
	}
	if err := tables.Apply(request.Pushers); err != nil {
		return err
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

// ReadTableDDL captures the requested table definitions without contacting the destination.
func ReadTableDDL(request Request) (*TableDDL, error) {
	if !request.Plan.Tables && !request.Plan.IndexesAndForeignKeys {
		return new(TableDDL).forPlan(request.Plan), nil
	}
	if request.Connection == nil {
		return nil, xerrors.New("schema copy connection is nil")
	}
	objects, err := extractTableDDLs(request.Connection, request.Databases, request.ObjectFilter, request.TableFilter)
	if err != nil {
		return nil, err
	}
	return objects.forPlan(request.Plan), nil
}

// ReadTableDDLInTx captures only the tables that DBLog has locked with SELECT ... LIMIT 0.
// Reading SQL mode and SHOW CREATE through tx avoids waiting for a second connection
// when tx owns the last one. The caller keeps the metadata locks until the starting
// binlog position is saved, then ends tx before applying the captured DDL.
// To reuse a capture across phases, include all required table steps in plan.
func ReadTableDDLInTx(ctx context.Context, tx *sql.Tx, tables []abstract.TableID, plan Plan) (*TableDDL, error) {
	if len(tables) == 0 || (!plan.Tables && !plan.IndexesAndForeignKeys) {
		return new(TableDDL).forPlan(plan), nil
	}
	if tx == nil {
		return nil, xerrors.New("schema copy transaction is nil")
	}
	ids := make([]statementID, len(tables))
	for i, table := range tables {
		ids[i] = statementID(table)
	}
	objects, err := readTableDDLs(ctx, tx, ids, nil)
	if err != nil {
		return nil, err
	}
	return objects.forPlan(plan), nil
}

func (objects *TableDDL) checkPlan(plan Plan) error {
	if plan.Tables && !objects.plan.Tables {
		return xerrors.New("table definitions were not captured")
	}
	if plan.IndexesAndForeignKeys && !objects.plan.IndexesAndForeignKeys {
		return xerrors.New("indexes and foreign keys were not captured")
	}
	return nil
}

func (objects TableDDL) forPlan(plan Plan) *TableDDL {
	objects.plan = plan
	if !plan.Tables {
		objects.tables = nil
	}
	if !plan.IndexesAndForeignKeys {
		objects.indexes = nil
		objects.constraints = nil
	}
	return &objects
}

// Apply builds secondary indexes after tables and before foreign keys.
func (objects *TableDDL) Apply(pushers []abstract.Pusher) error {
	if len(objects.tables) == 0 && len(objects.indexes) == 0 && len(objects.constraints) == 0 {
		return nil
	}
	if len(pushers) == 0 {
		return xerrors.New("table DDL requires at least one pusher")
	}
	if err := applyDDLs(objects.tables, pushers[0]); err != nil {
		return xerrors.Errorf("unable to apply table DDL: %w", err)
	}
	if err := applyDDLsConcurrently(objects.indexes, pushers); err != nil {
		return xerrors.Errorf("unable to apply index DDL: %w", err)
	}
	if err := applyDDLs(objects.constraints, pushers[0]); err != nil {
		return xerrors.Errorf("unable to apply foreign key DDL: %w", err)
	}
	return nil
}
