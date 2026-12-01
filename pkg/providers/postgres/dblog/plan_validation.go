package dblog

import (
	"context"
	"reflect"
	"slices"

	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
)

// ValidateParts checks that the saved parts of one operation partition each table.
func (*Planner) ValidateParts(_ context.Context, savedParts []Part) error {
	if len(savedParts) == 0 {
		return xerrors.Errorf("DBLog plan has no parts")
	}
	operationID := savedParts[0].OperationID
	if operationID == "" {
		return xerrors.Errorf("DBLog plan has no operation ID")
	}
	seen := make(map[string]bool, len(savedParts))
	tables := make(map[abstract.TableID][]Part)
	for _, part := range savedParts {
		if part.OperationID != operationID || part.ID == "" || part.Table.Name == "" || len(part.PrimaryKey) == 0 {
			return xerrors.Errorf("DBLog plan has an incomplete part identity")
		}
		if seen[part.ID] {
			return xerrors.Errorf("duplicate DBLog part %s", part.ID)
		}
		seen[part.ID] = true
		tables[part.Table] = append(tables[part.Table], part)
	}
	for tableID, parts := range tables {
		for _, part := range parts[1:] {
			if part.Mode != parts[0].Mode || !reflect.DeepEqual(part.PrimaryKey, parts[0].PrimaryKey) {
				return xerrors.Errorf("table %s has inconsistent DBLog ownership", tableID.Fqtn())
			}
		}
		if err := validateTableCover(tableID, parts); err != nil {
			return err
		}
	}
	return nil
}

func validateTableCover(table abstract.TableID, parts []Part) error {
	switch parts[0].Mode {
	case TableModeUnsharded:
		if len(parts) != 1 || parts[0].Lower != nil || parts[0].Upper != nil {
			return xerrors.Errorf("unsharded table %s has bounds or multiple owners", table.Fqtn())
		}
		return nil
	case TableModeRanges:
		return validateRangeCover(table, parts)
	default:
		return xerrors.Errorf("unknown DBLog part mode %q", parts[0].Mode)
	}
}

func validateRangeCover(table abstract.TableID, parts []Part) error {
	ranges := make([]*PartRouter, 0, len(parts))
	for _, part := range parts {
		r, err := NewPartRouter(part)
		if err != nil {
			return xerrors.Errorf("validate DBLog ranges for %s: %w", table.Fqtn(), err)
		}
		ranges = append(ranges, r)
	}
	order := ranges[0].order
	slices.SortFunc(ranges, func(a, b *PartRouter) int {
		switch {
		case a.lower == nil && b.lower == nil:
			return 0
		case a.lower == nil:
			return -1
		case b.lower == nil:
			return 1
		default:
			return order.compare(a.lower, b.lower)
		}
	})
	if ranges[0].lower != nil || ranges[len(ranges)-1].upper != nil {
		return xerrors.Errorf("table %s is missing an open external range", table.Fqtn())
	}
	for i := 1; i < len(ranges); i++ {
		prev, next := ranges[i-1].upper, ranges[i].lower
		if prev == nil || next == nil || order.compare(prev, next) != 0 {
			return xerrors.Errorf("table %s has a range gap or overlap", table.Fqtn())
		}
	}
	return nil
}
