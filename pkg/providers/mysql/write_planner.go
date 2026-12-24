package mysql

import (
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/providers/mysql/internal/writeplan"
)

type tableWritePlanner interface {
	Plan([]abstract.ChangeItem, []abstract.ColSchema) (writeplan.Plan, error)
}

type standardWritePlanner struct {
	skipKeyChecks bool
}

var _ tableWritePlanner = (*standardWritePlanner)(nil)

func newStandardWritePlanner(skipKeyChecks bool) standardWritePlanner {
	return standardWritePlanner{skipKeyChecks: skipKeyChecks}
}

func (p standardWritePlanner) Plan(items []abstract.ChangeItem, columns []abstract.ColSchema) (writeplan.Plan, error) {
	deleteKind := writeplan.DeleteWithKeyChecks
	if p.skipKeyChecks {
		deleteKind = writeplan.Delete
	}
	ops := make([]writeplan.Operation, 0, len(items))
	for i := range items {
		item := &items[i]
		var kind writeplan.Kind
		switch item.Kind {
		case abstract.InsertKind, abstract.UpdateKind:
			kind = writeplan.Upsert
			if len(item.ColumnNames) != len(columns) || item.KeysChanged() {
				kind = writeplan.UpdateIgnore
			}
		case abstract.DeleteKind:
			kind = deleteKind
		default:
			continue
		}
		ops = append(ops, writeplan.NewOperation(kind, item))
	}
	return writeplan.NewPlan(ops, false), nil
}
