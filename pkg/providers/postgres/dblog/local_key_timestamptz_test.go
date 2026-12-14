package dblog

import (
	"testing"
	"time"

	"github.com/jackc/pgtype"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
)

func TestTimestamptzOrder(t *testing.T) {
	columns := []KeyColumn{{TypeOID: pgtype.TimestamptzOID, Schema: abstract.ColSchema{OriginalType: "pg:timestamptz"}}}
	order, err := NewLocalKeyOrder(columns)
	require.NoError(t, err)
	tm := time.Date(2026, 1, 1, 3, 0, 0, 123456000, time.FixedZone("+03", 3*3600))
	cut := []any{&pgtype.Timestamptz{Time: tm, Status: pgtype.Present}}
	bound, err := order.EncodeBound(cut)
	require.NoError(t, err)
	id, err := order.KeyID(cut)
	require.NoError(t, err)
	for _, v := range []any{tm.UTC(), "2025-12-31 19:00:00.123456-05", "2026-01-01T00:00:00.123456Z"} {
		key := []any{v}
		sign, err := order.Compare(cut, key)
		require.NoError(t, err)
		require.Zero(t, sign)
		got, err := order.KeyID(key)
		require.NoError(t, err)
		require.Equal(t, id, got)
		b, err := order.EncodeBound(key)
		require.NoError(t, err)
		require.Equal(t, bound, b)
	}

	// The saved boundary must agree with the snapshot SQL and route WAL in instant order.
	router, err := NewPartRouter(Part{Mode: TableModeRanges, PrimaryKey: columns, Lower: bound})
	require.NoError(t, err)
	for _, tc := range []struct {
		key    any
		inside bool
	}{
		{pgtype.NegativeInfinity, false}, {tm.Add(-time.Microsecond), false},
		{tm, true}, {tm.Add(time.Microsecond), true}, {pgtype.Infinity, true},
	} {
		got, err := router.Contains([]any{tc.key})
		require.NoError(t, err)
		require.Equal(t, tc.inside, got)
	}
	for _, tc := range []struct {
		key  any
		text string
	}{
		{tm, "2026-01-01 00:00:00.123456+00:00"},
		{time.Date(0, 2, 29, 0, 0, 0, 0, time.UTC), "0001-02-29 00:00:00+00:00 BC"},
		{time.Date(294276, 12, 31, 0, 0, 0, 0, time.UTC), "294276-12-31 00:00:00+00:00"},
		{pgtype.Timestamptz{Status: pgtype.Present, InfinityModifier: pgtype.Infinity}, "infinity"},
		{"-infinity", "-infinity"},
	} {
		b, err := order.EncodeBound([]any{tc.key})
		require.NoError(t, err)
		sql, err := boundValuesSQL(columns, b)
		require.NoError(t, err)
		require.Equal(t, "E'"+tc.text+"'::timestamptz", sql)
	}
	for _, invalid := range []any{nil, pgtype.Timestamptz{}, "2026-01-01 00:00:00", "not a date"} {
		_, err := order.EncodeBound([]any{invalid})
		require.Error(t, err)
	}
}
