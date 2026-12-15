package clickhouse

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/abstract/typesystem"
	provider_clickhouse "github.com/transferia/transferia/pkg/providers/clickhouse"
	"github.com/transferia/transferia/pkg/providers/clickhouse/columntypes"
	clickhouse_model "github.com/transferia/transferia/pkg/providers/clickhouse/model"
	"github.com/transferia/transferia/pkg/transformer"
	"github.com/transferia/transferia/pkg/transformer/registry/filter"
	tostring "github.com/transferia/transferia/pkg/transformer/registry/to_string"
	"github.com/transferia/transferia/tests/canon/validator"
	"github.com/transferia/transferia/tests/helpers/delivery"
	_ "github.com/transferia/transferia/tests/helpers/registration/clickhouse"
	"github.com/transferia/transferia/tests/helpers/testenv"
	transferhelpers "github.com/transferia/transferia/tests/helpers/transfer"
	"go.ytsaurus.tech/yt/go/schema"
)

func getID(item abstract.ChangeItem) uint64 {
	var index int
	var found bool
	for i, name := range item.ColumnNames {
		if name == "id" {
			index = i
			found = true
			break
		}
	}

	if !found {
		return 0
	}

	id, ok := item.ColumnValues[index].(uint64)
	if !ok {
		return 0
	}

	return id
}

func sortItems(item []abstract.ChangeItem) []abstract.ChangeItem {
	sort.Slice(item, func(i, j int) bool {
		return getID(item[i]) < getID(item[j])
	})
	return item
}

func getBaseType(colSchema abstract.ColSchema) string {
	return columntypes.BaseType(strings.TrimPrefix(colSchema.OriginalType, "ch:"))
}

func canonSource(table string) *clickhouse_model.ChSource {
	source := &clickhouse_model.ChSource{
		ShardsList: []clickhouse_model.ClickHouseShard{
			{
				Name: "_",
				Hosts: []string{
					"localhost",
				},
			},
		},
		User:          "default",
		Password:      "",
		Database:      "canon",
		IncludeTables: []string{table},
		HTTPPort:      testenv.GetIntFromEnv("RECIPE_CLICKHOUSE_HTTP_PORT"),
		NativePort:    testenv.GetIntFromEnv("RECIPE_CLICKHOUSE_NATIVE_PORT"),
	}
	source.WithDefaults()
	return source
}

func TestCanonSource(t *testing.T) {
	t.Setenv("YC", "1") // to not go to vanga
	source := canonSource("table")

	transfer := transferhelpers.MakeTransfer(
		transferhelpers.TransferID,
		source,
		&model.MockDestination{
			SinkerFactory: validator.New(
				model.IsStrictSource(source),
				validator.InitDone(t),
				validator.ValuesTypeChecker,
				validator.Canonizator(t, sortItems),
				validator.TypesystemChecker(provider_clickhouse.ProviderType, getBaseType),
			),
			Cleanup: model.DisabledCleanup,
		},
		abstract.TransferTypeSnapshotOnly,
	)
	_ = delivery.Activate(t, transfer)
}

func TestCanonSourceScalarTypeMapping(t *testing.T) {
	t.Setenv("YC", "1")

	for _, tc := range []struct {
		version       int
		flagType      schema.Type
		labelType     schema.Type
		labelRequired bool
	}{
		{10, schema.TypeAny, schema.TypeAny, true},
		{11, schema.TypeBoolean, schema.TypeBytes, false},
	} {
		t.Run(fmt.Sprintf("typesystem_%d", tc.version), func(t *testing.T) {
			sink := runScalarMapping(t, tc.version, nil)
			rows := sink.rows
			require.Contains(t, sink.schemas, abstract.InitShardedTableLoad)
			require.Contains(t, sink.schemas, abstract.InitTableLoad)
			require.Contains(t, sink.schemas, abstract.InsertKind)
			for _, tableSchema := range sink.schemas {
				columns := tableSchema.FastColumns()
				flag := columns["flag"]
				require.Equal(t, "ch:Bool", flag.OriginalType)
				require.Equal(t, tc.flagType.String(), flag.DataType)
				require.True(t, flag.Required)
				label := columns["label"]
				require.Equal(t, "ch:LowCardinality(Nullable(String))", label.OriginalType)
				require.Equal(t, tc.labelType.String(), label.DataType)
				require.Equal(t, tc.labelRequired, label.Required)
			}
			if tc.version == typesystem.NewTransfersVersion {
				rules := typesystem.RuleFor(provider_clickhouse.ProviderType).Source
				boolType, ok := rules["Bool"]
				if !ok {
					boolType = rules[typesystem.RestPlaceholder]
				}
				require.Equal(t, tc.flagType, boolType)
			}
			require.Equal(t, map[string]interface{}{"id": uint64(1), "flag": true, "label": "text"}, rows[0].AsMap())
			require.Equal(t, map[string]interface{}{"id": uint64(2), "flag": false, "label": nil}, rows[1].AsMap())
		})
	}
}

func TestCanonSourceFallbackPreservesTransformedType(t *testing.T) {
	t.Setenv("YC", "1")
	sink := runScalarMapping(t, 10, &model.Transformation{Transformers: &transformer.Transformers{
		Transformers: []transformer.Transformer{{
			tostring.Type: tostring.Config{Columns: filter.Columns{IncludeColumns: []string{"^label$"}}},
		}},
	}})
	for _, row := range sink.rows {
		columns := row.TableSchema.FastColumns()
		require.Equal(t, schema.TypeString.String(), columns["label"].DataType)
		require.Equal(t, schema.TypeAny.String(), columns["flag"].DataType)
	}
}

func runScalarMapping(t *testing.T, version int, transformation *model.Transformation) *scalarTypeMappingSink {
	t.Helper()
	sink := &scalarTypeMappingSink{schemas: make(map[abstract.Kind]*abstract.TableSchema)}
	transfer := transferhelpers.MakeTransfer(
		transferhelpers.TransferID,
		canonSource("scalar_type_mapping"),
		&model.MockDestination{SinkerFactory: func() abstract.Sinker { return sink }},
		abstract.TransferTypeSnapshotOnly,
	)
	transfer.TypeSystemVersion = version
	transfer.Transformation = transformation
	delivery.Activate(t, transfer)
	require.Len(t, sink.rows, 2)
	sortItems(sink.rows)
	return sink
}

type scalarTypeMappingSink struct {
	mu      sync.Mutex
	rows    []abstract.ChangeItem
	schemas map[abstract.Kind]*abstract.TableSchema
}

func (s *scalarTypeMappingSink) Push(items []abstract.ChangeItem) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, item := range items {
		if item.TableSchema != nil {
			s.schemas[item.Kind] = item.TableSchema
		}
		if item.IsRowEvent() {
			s.rows = append(s.rows, item)
		}
	}
	return nil
}

func (s *scalarTypeMappingSink) Close() error {
	return nil
}
