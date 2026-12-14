package transformer_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/middlewares"
	"github.com/transferia/transferia/pkg/sink_factory"
	"github.com/transferia/transferia/pkg/transformer"
	"github.com/transferia/transferia/pkg/transformer/registry/batch_splitter"
	transformer_filter "github.com/transferia/transferia/pkg/transformer/registry/filter"
	"github.com/transferia/transferia/pkg/transformer/registry/filter_rows"
	mongopkextender "github.com/transferia/transferia/pkg/transformer/registry/mongo_pk_extender"
	"github.com/transferia/transferia/pkg/transformer/registry/problem_item_detector"
	"github.com/transferia/transferia/pkg/transformer/registry/regex_replace"
	"github.com/transferia/transferia/pkg/transformer/registry/rename"
	transformer_replace_primary_key "github.com/transferia/transferia/pkg/transformer/registry/replace_primary_key"
	"github.com/transferia/transferia/pkg/transformer/registry/system_fields_adder"
	"github.com/transferia/transferia/pkg/transformer/registry/to_string"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	ya_zap "go.ytsaurus.tech/library/go/core/log/zap"
)

type mockSinker struct {
	gotItems   []abstract.ChangeItem
	batchSizes []int
}

func (m *mockSinker) Close() error { return nil }
func (m *mockSinker) Push(items []abstract.ChangeItem) error {
	m.gotItems = append(m.gotItems, items...)
	m.batchSizes = append(m.batchSizes, len(items))
	return nil
}

func TestMultipleTransformers(t *testing.T) {
	tableName := "test_table"
	trans := &model.Transformation{
		Transformers: &transformer.Transformers{
			DebugMode: true,
			Transformers: []transformer.Transformer{
				{
					transformer_replace_primary_key.Type: transformer_replace_primary_key.Config{
						Keys: []string{
							"field2",
							"field1",
						},
						Tables: transformer_filter.Tables{
							IncludeTables: []string{tableName},
						},
					},
				},
				{
					transformer_filter.FilterColumnsTransformerType: transformer_filter.FilterColumnsConfig{
						Tables: transformer_filter.Tables{
							IncludeTables: []string{tableName},
						},
						Columns: transformer_filter.Columns{
							IncludeColumns: []string{
								"field2",
								"field1",
								"field4",
							},
						},
					},
				},
			},
			ErrorsOutput: nil,
		},
		ExtraTransformers: nil,
	}

	mockSinker := new(mockSinker)
	transfer := &model.Transfer{
		Src: &model.MockSource{},
		Dst: &model.MockDestination{
			SinkerFactory: func() abstract.Sinker { return mockSinker },
			Cleanup:       model.Drop,
		},
		Transformation: trans,
	}
	asink, err := sink_factory.MakeAsyncSink(
		transfer,
		&model.TransferOperation{},
		logger.Log,
		solomon.NewRegistry(solomon.NewRegistryOpts()),
		coordinator.NewFakeClient(),
		middlewares.MakeConfig(middlewares.WithNoData),
	)
	require.NoError(t, err)
	var data = []abstract.ChangeItem{
		abstract.ChangeItemFromMap(nil, nil, tableName, string(abstract.InitTableLoad)),
		abstract.ChangeItemFromMap(map[string]interface{}{
			"field1": "test",
			"field2": 2,
			"field3": 1.23,
			"field4": "{}",
		}, abstract.NewTableSchema([]abstract.ColSchema{
			{ColumnName: "field1", PrimaryKey: true},
			{ColumnName: "field2", PrimaryKey: true},
			{ColumnName: "field3", PrimaryKey: true},
			{ColumnName: "field4", PrimaryKey: true},
		}), tableName, string(abstract.InsertKind)),
	}

	require.NoError(t, <-asink.AsyncPush(data))
	require.NoError(t, asink.Close())
	require.Equal(t, len(mockSinker.gotItems), 2)
	require.Equal(t, mockSinker.gotItems[1].Kind, abstract.InsertKind)
	require.Equal(t, mockSinker.gotItems[1].TableSchema,
		abstract.NewTableSchema([]abstract.ColSchema{
			{ColumnName: "field2", PrimaryKey: true},
			{ColumnName: "field1", PrimaryKey: true},
			{ColumnName: "field4", PrimaryKey: false},
		}), tableName, string(abstract.InsertKind))
	require.Equal(t, mockSinker.gotItems[1].ColumnValues, []interface{}{"test", 2, "{}"})

}

func TestFilterColumnsAfterRenameUsesSourceName(t *testing.T) {
	orders := abstract.TableID{Namespace: "public", Name: "orders"}
	archive := abstract.TableID{Namespace: "archive", Name: "history"}
	filter, err := transformer.New(transformer_filter.FilterColumnsTransformerType, transformer_filter.FilterColumnsConfig{
		Tables:  transformer_filter.Tables{IncludeTables: []string{`^public\.orders$`}},
		Columns: transformer_filter.Columns{ExcludeColumns: []string{"secret"}},
	}, logger.Log, abstract.TransformationRuntimeOpts{})
	require.NoError(t, err)
	chain := []abstract.Transformer{
		&rename.RenameTableTransformer{AltNames: map[abstract.TableID]abstract.TableID{orders: archive}},
		filter,
	}
	target := new(mockSinker)
	registry := solomon.NewRegistry(solomon.NewRegistryOpts())
	sink := transformer.Sinker(nil, abstract.TransformationRuntimeOpts{}, chain, logger.Log, registry)(target)
	schema := abstract.NewTableSchema([]abstract.ColSchema{
		abstract.MakeTypedColSchema("id", "int64", true),
		abstract.MakeTypedColSchema("secret", "string", false),
	})
	require.NoError(t, sink.Push([]abstract.ChangeItem{{
		Kind: abstract.InsertKind, Schema: orders.Namespace, Table: orders.Name, TableSchema: schema,
		ColumnNames: []string{"id", "secret"}, ColumnValues: []any{1, "secret"},
	}}))
	require.Len(t, target.gotItems, 1)
	require.Equal(t, archive, target.gotItems[0].TableID())
	require.Equal(t, []string{"id"}, target.gotItems[0].ColumnNames)
}

func TestSnapshotTransformersUseSourceNameAfterRename(t *testing.T) {
	transfer := &model.Transfer{Transformation: &model.Transformation{Transformers: &transformer.Transformers{
		Transformers: []transformer.Transformer{
			{rename.RenameTablesTransformerType: rename.Config{RenameTables: []rename.RenameTable{{
				OriginalName: rename.Table{Name: "orders"},
				NewName:      rename.Table{Name: "archive"},
			}}}},
			{regexreplace.Type: regexreplace.Config{
				Tables:      transformer_filter.Tables{IncludeTables: []string{"^orders$"}},
				RegexMatch:  "_",
				ReplaceRule: "-",
			}},
			{systemfields.Type: systemfields.Config{
				Tables: transformer_filter.Tables{IncludeTables: []string{"^orders$"}},
				Fields: []systemfields.SystemField{{ColumnName: "source_lsn", FieldType: systemfields.FieldTypeLsn}},
			}},
		},
	}}}
	runtime := abstract.TransformationRuntimeOpts{ExactlyOnceSnapshot: true}
	registry := solomon.NewRegistry(solomon.NewRegistryOpts())
	middleware, err := middlewares.TransformationWithRuntimeOptions(transfer, logger.Log, registry, runtime)
	require.NoError(t, err)
	target := new(mockSinker)
	sink := middleware(target)
	schema := abstract.NewTableSchema([]abstract.ColSchema{abstract.MakeTypedColSchema("name", "utf8", true)})
	begin := abstract.ChangeItem{Kind: abstract.InitTableLoad, Table: "orders", PartID: "1", TableSchema: schema}
	row := begin
	row.Kind = abstract.InsertKind
	row.LSN = 42
	row.ColumnNames = []string{"name"}
	row.ColumnValues = []any{"some_name"}
	end := begin
	end.Kind = abstract.DoneTableLoad

	require.NoError(t, sink.Push([]abstract.ChangeItem{begin, row, end}))
	require.Len(t, target.gotItems, 3)
	for index, kind := range []abstract.Kind{abstract.InitTableLoad, abstract.InsertKind, abstract.DoneTableLoad} {
		item := target.gotItems[index]
		require.Equal(t, "archive", item.Table)
		require.Equal(t, "1", item.PartID)
		require.Equal(t, []string{"name", "source_lsn"}, item.TableSchema.ColumnNames())
		require.Equal(t, kind, item.Kind)
	}
	require.Equal(t, []any{"some-name", uint64(42)}, target.gotItems[1].ColumnValues)
}

func TestSnapshotRenameRegistration(t *testing.T) {
	abstract.RegisterSystemTables("__snapshot_test_reserved")
	for _, tc := range []struct {
		name, target, wantError string
	}{
		{"existing source table", "archive", "map to the same table"},
		{"reserved name", "__snapshot_test_reserved", "reserved table name"},
		{"empty name", "", "empty or reserved table name"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := rename.Config{RenameTables: []rename.RenameTable{{
				OriginalName: rename.Table{Name: "orders"}, NewName: rename.Table{Name: tc.target},
			}}}
			transfer := &model.Transfer{Transformation: &model.Transformation{Transformers: &transformer.Transformers{
				Transformers: []transformer.Transformer{{"renameTables": cfg, transformer.ID: "rename"}},
			}}}
			registry := solomon.NewRegistry(solomon.NewRegistryOpts())
			runtime := abstract.TransformationRuntimeOpts{JobIndex: 0, ExactlyOnceSnapshot: true}
			middleware, err := middlewares.TransformationWithRuntimeOptions(transfer, logger.Log, registry, runtime)
			require.NoError(t, err)
			target := new(mockSinker)
			sink := middleware(target)
			schema := abstract.NewTableSchema([]abstract.ColSchema{abstract.MakeTypedColSchema("id", "int64", true)})
			require.NoError(t, sink.Push([]abstract.ChangeItem{{Kind: abstract.InitShardedTableLoad, Table: "archive", TableSchema: schema}}))
			err = sink.Push([]abstract.ChangeItem{{Kind: abstract.InitShardedTableLoad, Table: "orders", TableSchema: schema}})
			require.ErrorContains(t, err, tc.wantError)
			require.True(t, abstract.IsFatal(err))
			require.Len(t, target.gotItems, 1)
		})
	}
}

func TestSnapshotRejectsUnmarkedTransformation(t *testing.T) {
	cfg := transformer.Transformer{problemitemdetector.TransformerType: problemitemdetector.Config{}}
	transfer := &model.Transfer{Transformation: &model.Transformation{Transformers: &transformer.Transformers{
		Transformers: []transformer.Transformer{cfg},
	}}}
	registry := solomon.NewRegistry(solomon.NewRegistryOpts())
	runtime := abstract.TransformationRuntimeOpts{JobIndex: 0, ExactlyOnceSnapshot: true}
	_, err := middlewares.TransformationWithRuntimeOptions(transfer, logger.Log, registry, runtime)
	require.ErrorContains(t, err, "does not support exactly-once snapshots")
	require.True(t, abstract.IsFatal(err))
	_, err = middlewares.Transformation(transfer, logger.Log, registry)
	require.NoError(t, err)
}

func TestSnapshotTransformerConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cfg       transformer.Transformer
		supported bool
	}{
		{"batch splitter", transformer.Transformer{batchsplitter.Type: batchsplitter.Config{MaxItemsPerBatch: 2}}, true},
		{"skip data events", transformer.Transformer{transformer_filter.SkipEventsTransformerType: transformer_filter.SkipEventsConfig{Events: []string{string(abstract.InsertKind)}}}, true},
		{"skip end of part", transformer.Transformer{transformer_filter.SkipEventsTransformerType: transformer_filter.SkipEventsConfig{Events: []string{string(abstract.DoneTableLoad)}}}, false},
		{"expand Mongo key", transformer.Transformer{mongopkextender.Type: mongopkextender.Config{Expand: true}}, true},
		{"collapse Mongo key", transformer.Transformer{mongopkextender.Type: mongopkextender.Config{}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transfer := &model.Transfer{Transformation: &model.Transformation{Transformers: &transformer.Transformers{
				Transformers: []transformer.Transformer{tc.cfg},
			}}}
			registry := solomon.NewRegistry(solomon.NewRegistryOpts())
			runtime := abstract.TransformationRuntimeOpts{JobIndex: 0, ExactlyOnceSnapshot: true}
			_, err := middlewares.TransformationWithRuntimeOptions(transfer, logger.Log, registry, runtime)
			if tc.supported {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "does not support exactly-once snapshots")
			require.True(t, abstract.IsFatal(err))
		})
	}
}

func TestTransformationWarningsOmitRowValues(t *testing.T) {
	core, warnings := observer.New(zap.WarnLevel)
	lgr := ya_zap.NewWithCore(core)
	filter, err := filterrows.NewFilterRowsTransformer(filterrows.Config{Filter: "id > 0"}, lgr)
	require.NoError(t, err)
	config := &transformer.Transformers{ErrorsOutput: &transformer.ErrorsOutput{Type: transformer.DevnullErrorsOutput}}
	registry := solomon.NewRegistry(solomon.NewRegistryOpts())
	sink := transformer.Sinker(config, abstract.TransformationRuntimeOpts{}, []abstract.Transformer{filter}, lgr, registry)(new(mockSinker))

	const privateValue = "private-row-value"
	row := abstract.ChangeItem{
		Kind:         abstract.InsertKind,
		Table:        "orders",
		TableSchema:  abstract.NewTableSchema([]abstract.ColSchema{abstract.MakeTypedColSchema("id", "int64", true)}),
		ColumnNames:  []string{"id"},
		ColumnValues: []any{privateValue},
	}
	require.NoError(t, sink.Push([]abstract.ChangeItem{row}))
	require.Positive(t, warnings.FilterMessageSnippet("transformation plan applied for table").FilterMessageSnippet("Unsupported type pair").Len())
	require.Zero(t, warnings.FilterMessageSnippet(privateValue).Len())
}

func TestSnapshotTransformationFailurePreventsFinishingPart(t *testing.T) {
	filter, err := filterrows.NewFilterRowsTransformer(filterrows.Config{Filter: "id > 0"}, logger.Log)
	require.NoError(t, err)
	target := new(mockSinker)
	runtime := abstract.TransformationRuntimeOpts{JobIndex: 0, ExactlyOnceSnapshot: true}
	registry := solomon.NewRegistry(solomon.NewRegistryOpts())
	sink := transformer.Sinker(nil, runtime, []abstract.Transformer{filter}, logger.Log, registry)(target)
	schema := abstract.NewTableSchema([]abstract.ColSchema{abstract.MakeTypedColSchema("id", "int64", true)})
	begin := abstract.ChangeItem{Kind: abstract.InitTableLoad, Table: "orders", PartID: "1", TableSchema: schema}
	require.NoError(t, sink.Push([]abstract.ChangeItem{begin}))
	row := begin
	row.Kind = abstract.InsertKind
	row.ColumnNames = []string{"id"}
	row.ColumnValues = []any{"invalid integer"}
	err = sink.Push([]abstract.ChangeItem{row})
	require.ErrorContains(t, err, "snapshot transformation failed")
	done := begin
	done.Kind = abstract.DoneTableLoad
	require.ErrorIs(t, sink.Push([]abstract.ChangeItem{done}), err)
	require.Equal(t, []abstract.ChangeItem{begin}, target.gotItems)
}

func TestSnapshotPassesCleanupBeforeSchemaDiscovery(t *testing.T) {
	target := new(mockSinker)
	runtime := abstract.TransformationRuntimeOpts{JobIndex: 0, ExactlyOnceSnapshot: true}
	registry := solomon.NewRegistry(solomon.NewRegistryOpts())
	sink := transformer.Sinker(nil, runtime, []abstract.Transformer{&tostring.ToStringTransformer{}}, logger.Log, registry)(target)

	cleanup := abstract.ChangeItem{Kind: abstract.TruncateTableKind, Table: "orders"}
	require.NoError(t, sink.Push([]abstract.ChangeItem{cleanup}))
	require.Equal(t, []abstract.ChangeItem{cleanup}, target.gotItems)
}

func TestSnapshotRejectsRowWithoutSchema(t *testing.T) {
	target := new(mockSinker)
	runtime := abstract.TransformationRuntimeOpts{JobIndex: 0, ExactlyOnceSnapshot: true}
	registry := solomon.NewRegistry(solomon.NewRegistryOpts())
	sink := transformer.Sinker(nil, runtime, []abstract.Transformer{&tostring.ToStringTransformer{}}, logger.Log, registry)(target)

	row := abstract.ChangeItem{Kind: abstract.InsertKind, Table: "orders", ColumnNames: []string{"id"}, ColumnValues: []any{123}}
	err := sink.Push([]abstract.ChangeItem{row})
	require.ErrorContains(t, err, `requires a schema for event "insert"`)
	require.True(t, abstract.IsFatal(err))
	require.Empty(t, target.gotItems)
}

func TestBatchSplitterConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name        string
		exactlyOnce bool
		want        []int
	}{
		{"ordinary", false, []int{3, 2}},
		{"exactly-once", true, []int{2, 2, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := &model.Transformation{Transformers: &transformer.Transformers{
				Transformers: []transformer.Transformer{
					{"batchSplitter": batchsplitter.Config{MaxItemsPerBatch: 2}},
					{batchsplitter.Type: batchsplitter.Config{MaxItemsPerBatch: 3}},
				},
			}}
			target := new(mockSinker)
			runtime := abstract.TransformationRuntimeOpts{ExactlyOnceSnapshot: tc.exactlyOnce}
			middleware := batchsplitter.PluggableBatchSplitterTransformer(&model.Transfer{Transformation: config}, nil, nil, runtime)
			require.NoError(t, middleware(target).Push(make([]abstract.ChangeItem, 5)))
			require.Equal(t, tc.want, target.batchSizes)
		})
	}
	_, err := transformer.New(batchsplitter.Type, batchsplitter.Config{}, logger.Log, abstract.TransformationRuntimeOpts{})
	require.NoError(t, err)
}

func TestTransformationRejectsMultipleTypesInOneStep(t *testing.T) {
	config := &model.Transformation{Transformers: &transformer.Transformers{
		Transformers: []transformer.Transformer{{
			"renameTables":  rename.Config{},
			"batchSplitter": batchsplitter.Config{MaxItemsPerBatch: 2},
			transformer.ID:  "step",
		}},
	}}
	registry := solomon.NewRegistry(solomon.NewRegistryOpts())
	_, err := middlewares.TransformationWithRuntimeOptions(&model.Transfer{Transformation: config}, logger.Log, registry, abstract.TransformationRuntimeOpts{ExactlyOnceSnapshot: true})
	require.ErrorContains(t, err, "expected exactly one transformer type, got 2")
}

func TestSystemFieldsAdderFiltersRenamedRowsInOrdinaryTransfers(t *testing.T) {
	tr, err := systemfields.NewSystemFieldsAdder(systemfields.Config{
		Tables: transformer_filter.Tables{IncludeTables: []string{"^orders$"}},
		Fields: []systemfields.SystemField{{ColumnName: "source_lsn", FieldType: systemfields.FieldTypeLsn}},
	}, logger.Log)
	require.NoError(t, err)

	schema := abstract.NewTableSchema([]abstract.ColSchema{abstract.MakeTypedColSchema("id", "int64", true)})
	require.True(t, tr.Suitable(abstract.TableID{Name: "orders"}, schema))
	renamed := abstract.ChangeItem{
		Kind: abstract.InsertKind, Table: "archive", TableSchema: schema,
		ColumnNames: []string{"id"}, ColumnValues: []any{int64(1)}, LSN: 42,
	}
	result := tr.Apply([]abstract.ChangeItem{renamed})
	require.Empty(t, result.Errors)
	require.Equal(t, []abstract.ChangeItem{renamed}, result.Transformed)
}
