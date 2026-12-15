package columntypes

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColumntPrecision(t *testing.T) {
	require.Equal(t, NewTypeDescription("DateTime64(1)").DateTime64Precision(), 1)
	require.Equal(t, NewTypeDescription("DateTime64(2)").DateTime64Precision(), 2)
	require.Equal(t, NewTypeDescription("DateTime64(3)").DateTime64Precision(), 3)
	require.Equal(t, NewTypeDescription("DateTime64(4)").DateTime64Precision(), 4)
	require.Equal(t, NewTypeDescription("DateTime64(5)").DateTime64Precision(), 5)
	require.Equal(t, NewTypeDescription("DateTime64(6)").DateTime64Precision(), 6)
	require.Equal(t, NewTypeDescription("DateTime64").DateTime64Precision(), 0)
	require.Equal(t, NewTypeDescription("DateTime64(6, 'Asia/Istanbul')").DateTime64Precision(), 6)
	require.Equal(t, NewTypeDescription("Nullable(DateTime64(5, 'Asia/Istanbul'))").DateTime64Precision(), 5)
}

func TestSourceType(t *testing.T) {
	type mapping struct {
		ytType   string
		required bool
	}
	for _, tc := range []struct {
		chType string
		v10    mapping
		v11    mapping
	}{
		{"Bool", mapping{"any", true}, mapping{"boolean", true}},
		{"Nullable(Bool)", mapping{"any", false}, mapping{"boolean", false}},
		{"Nullable(String)", mapping{"string", false}, mapping{"string", false}},
		{"LowCardinality(String)", mapping{"string", true}, mapping{"string", true}},
		{"LowCardinality(Nullable(String))", mapping{"any", true}, mapping{"string", false}},
		{"Array(String)", mapping{"any", true}, mapping{"any", true}},
		{"Array(Nullable(String))", mapping{"any", true}, mapping{"any", true}},
	} {
		t.Run(tc.chType, func(t *testing.T) {
			oldType, oldRequired := ToYtType(tc.chType)
			require.Equal(t, tc.v10, mapping{oldType, oldRequired})

			newType, newRequired := SourceType(tc.chType)
			require.Equal(t, tc.v11, mapping{newType, newRequired})
		})
	}
}
