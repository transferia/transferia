package clickhouse

import (
	_ "embed"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/abstract/typesystem"
	clickhouse_model "github.com/transferia/transferia/pkg/providers/clickhouse/model"
	"go.ytsaurus.tech/yt/go/schema"
)

var (
	//go:embed typesystem.md
	canonDoc string
)

func TestTypeSystem(t *testing.T) {
	rules := typesystem.RuleFor(ProviderType)
	require.NotNil(t, rules.Source)
	require.NotNil(t, rules.Target)
	doc := typesystem.Doc(ProviderType, "ClickHouse")
	fmt.Print(doc)
	require.Equal(t, canonDoc, doc)
}

func TestStorageTypeMapper(t *testing.T) {
	src := &clickhouse_model.ChSource{}
	dst := &clickhouse_model.ChDestination{}
	for _, tc := range []struct {
		name     string
		transfer *model.Transfer
		want     schema.Type
	}{
		{"standalone", nil, schema.TypeAny},
		{"target", &model.Transfer{Dst: dst, TypeSystemVersion: 11}, schema.TypeAny},
		{"homogeneous", &model.Transfer{Src: src, Dst: dst, TypeSystemVersion: 11}, schema.TypeAny},
		{"source", &model.Transfer{Src: src, Dst: &model.MockDestination{}, TypeSystemVersion: 10}, schema.TypeBoolean},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := storageTypeMapper(tc.transfer)("Bool")
			require.Equal(t, tc.want.String(), got)
		})
	}
}

func TestIsAlterPossible(t *testing.T) {
	makeCol := func(originalType, dataType string, required bool) abstract.ColSchema {
		return abstract.ColSchema{
			ColumnName:   "col",
			OriginalType: originalType,
			DataType:     dataType,
			Required:     required,
		}
	}

	t.Run("reject nullable change", func(t *testing.T) {
		require.Error(t, isAlterPossible(
			makeCol("Int8", schema.TypeInt8.String(), true),
			makeCol("Int8", schema.TypeInt8.String(), false),
		))
	})

	t.Run("reject same type", func(t *testing.T) {
		require.Error(t, isAlterPossible(
			makeCol("Int8", schema.TypeInt8.String(), true),
			makeCol("Int8", schema.TypeInt8.String(), true),
		))
	})

	t.Run("reject disallowed type change", func(t *testing.T) {
		require.Error(t, isAlterPossible(
			makeCol("Int8", schema.TypeInt8.String(), true),
			makeCol("String", schema.TypeString.String(), true),
		))
	})

	t.Run("allow widening integer type", func(t *testing.T) {
		require.NoError(t, isAlterPossible(
			makeCol("Int8", schema.TypeInt8.String(), true),
			makeCol("Int16", schema.TypeInt16.String(), true),
		))
	})

	t.Run("allow widening integer type without original type", func(t *testing.T) {
		require.NoError(t, isAlterPossible(
			makeCol("Int8", schema.TypeInt8.String(), true),
			makeCol("", schema.TypeInt16.String(), true),
		))
	})

	t.Run("disallow composite type change", func(t *testing.T) {
		require.Error(t, isAlterPossible(
			makeCol("ch:LowCardinality(Int8)", schema.TypeInt8.String(), true),
			makeCol("", schema.TypeInt16.String(), true),
		))
	})

	t.Run("disallow composite type change with original type", func(t *testing.T) {
		require.Error(t, isAlterPossible(
			makeCol("ch:LowCardinality(Int8)", schema.TypeInt8.String(), true),
			makeCol("ch:LowCardinality(Int16)", schema.TypeInt16.String(), true),
		))
	})

	t.Run("disallow limiting integer type", func(t *testing.T) {
		require.Error(t, isAlterPossible(
			makeCol("Int16", schema.TypeInt16.String(), true),
			makeCol("Int8", schema.TypeInt8.String(), true),
		))
	})
}
