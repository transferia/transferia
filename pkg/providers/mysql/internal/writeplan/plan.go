// Package writeplan describes the ordered operations for a single destination table.
package writeplan

import "github.com/transferia/transferia/pkg/abstract"

// SnapshotPlanner splits each input batch before the sink groups changes by table.
// The sink finishes each part before starting the next one.
type SnapshotPlanner interface {
	// SplitBatch may return slices sharing the input's backing array.
	SplitBatch(items []abstract.ChangeItem) [][]abstract.ChangeItem
	// Plan may run concurrently for different tables within a part.
	Plan(items []abstract.ChangeItem, columns []abstract.ColSchema) (Plan, error)
}

// SnapshotPlannerFactory creates a planner per sink. The argument is the
// destination's SkipKeyChecks setting before snapshot overrides are applied.
type SnapshotPlannerFactory func(skipKeyChecks bool) SnapshotPlanner

type Kind uint8

const (
	Upsert Kind = iota
	UpdateIgnore
	// Delete preserves the current session setting for foreign key checks.
	Delete
	DeleteWithKeyChecks
	DeleteWithoutKeyChecks
)

// Operation borrows Item as read-only input. For a delete, Item.OldKeys is the
// exact predicate. A planner that needs a different predicate must copy the
// item and give the copy its own key slices.
type Operation struct {
	Kind Kind
	Item *abstract.ChangeItem
}

func NewOperation(kind Kind, item *abstract.ChangeItem) Operation {
	return Operation{Kind: kind, Item: item}
}

type Plan struct {
	Operations []Operation
	// Sequential keeps the operations in a single transaction even for large inputs.
	Sequential bool
}

func NewPlan(operations []Operation, sequential bool) Plan {
	return Plan{Operations: operations, Sequential: sequential}
}
