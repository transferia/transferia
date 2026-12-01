package dblog

import "github.com/transferia/transferia/library/go/core/xerrors"

// PartRouter owns one immutable half-open PK range, without a SQL dependency.
type PartRouter struct {
	order        *LocalKeyOrder
	lower, upper []localKeyValue
}

// NewPartRouter validates the half-open bounds.
func NewPartRouter(part Part) (*PartRouter, error) {
	if part.Mode != TableModeRanges {
		return nil, xerrors.Errorf("local router requires ranges mode, got %q", part.Mode)
	}
	order, err := NewLocalKeyOrder(part.PrimaryKey)
	if err != nil {
		return nil, xerrors.Errorf("construct router for part %s: %w", part.ID, err)
	}
	prepareBound := func(bound []BoundValue) ([]localKeyValue, error) {
		if bound == nil {
			return nil, nil
		}
		return order.decodeBound(bound)
	}
	lower, err := prepareBound(part.Lower)
	if err != nil {
		return nil, xerrors.Errorf("lower bound: %w", err)
	}
	upper, err := prepareBound(part.Upper)
	if err != nil {
		return nil, xerrors.Errorf("upper bound: %w", err)
	}
	if lower != nil && upper != nil && order.compare(lower, upper) >= 0 {
		return nil, xerrors.New("range lower bound must be strictly less than upper bound")
	}
	return &PartRouter{order: order, lower: lower, upper: upper}, nil
}

// Contains validates all components and applies lower <= key < upper locally.
func (r *PartRouter) Contains(key []any) (bool, error) {
	values, err := r.order.normalize(key)
	if err != nil {
		return false, err
	}
	return r.contains(values), nil
}

func (r *PartRouter) contains(key []localKeyValue) bool {
	return (r.lower == nil || r.order.compare(r.lower, key) <= 0) &&
		(r.upper == nil || r.order.compare(key, r.upper) < 0)
}
