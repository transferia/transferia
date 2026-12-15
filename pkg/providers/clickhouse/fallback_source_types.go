package clickhouse

import (
	"slices"
	"strings"

	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/typesystem"
	"github.com/transferia/transferia/pkg/providers/clickhouse/columntypes"
	"go.ytsaurus.tech/yt/go/schema"
)

func init() {
	typesystem.AddFallbackSourceFactory(func() typesystem.Fallback {
		// Consecutive rows usually share a schema.
		var source, legacy *abstract.TableSchema
		return typesystem.Fallback{
			To:     10,
			Picker: typesystem.ProviderType(ProviderType),
			Function: func(item *abstract.ChangeItem) (*abstract.ChangeItem, error) {
				if item.TableSchema != source {
					source = item.TableSchema
					legacy = legacySourceSchema(source)
				}
				if legacy == nil {
					return item, typesystem.FallbackDoesNotApplyErr
				}
				item.SetTableSchema(legacy)
				return item, nil
			},
		}
	})
}

func legacySourceSchema(source *abstract.TableSchema) *abstract.TableSchema {
	var legacy *abstract.TableSchema
	for i, col := range source.Columns() {
		chType, ok := getCHOriginalType(col.OriginalType)
		if !ok || (col.DataType != schema.TypeBoolean.String() && !strings.HasPrefix(chType, "LowCardinality(Nullable(")) {
			continue
		}
		// A transformer can change the column type while keeping OriginalType.
		dataType, required := columntypes.SourceType(chType)
		if col.DataType != dataType || col.Required != required {
			continue
		}
		if legacy == nil {
			legacy = abstract.NewTableSchema(slices.Clone(source.Columns()))
			legacy.SetTableID(source.TableID())
		}
		column := &legacy.Columns()[i]
		column.DataType, column.Required = columntypes.ToYtType(chType)
	}
	return legacy
}
