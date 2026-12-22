package cdc

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
)

func TestSchemaResolverRefreshesUnknownColumns(t *testing.T) {
	loads := 0
	loadedSchema := abstract.NewTableSchema([]abstract.ColSchema{{ColumnName: "a"}})
	resolver, err := newSchemaResolver(context.Background(), func(_ context.Context, _ string) (*abstract.TableSchema, error) {
		loads++
		return loadedSchema, nil
	}, []string{"table"})
	require.NoError(t, err)
	original, err := resolver.Resolve(context.Background(), "table", &cdcEvent{Update: map[string]any{"a": 1}})
	require.NoError(t, err)
	require.Equal(t, 1, loads)

	loadedSchema = abstract.NewTableSchema([]abstract.ColSchema{{ColumnName: "b"}, {ColumnName: "a", PrimaryKey: true}})

	schema, err := resolver.Resolve(context.Background(), "table", &cdcEvent{Update: map[string]any{"b": 1}})
	require.NoError(t, err)
	require.Equal(t, []string{"b", "a"}, schema.ColumnNames())
	require.Equal(t, []string{"a"}, schema.keyNames)
	require.Equal(t, map[string]int{"b": 0, "a": 1}, schema.columnIndex)
	require.Equal(t, map[string]int{"a": 0}, original.columnIndex)
	require.Equal(t, 2, loads)
}

func TestSchemaResolverRejectsUnknownColumnsAfterRefresh(t *testing.T) {
	resolver, err := newSchemaResolver(context.Background(), func(_ context.Context, _ string) (*abstract.TableSchema, error) {
		return abstract.NewTableSchema([]abstract.ColSchema{{ColumnName: "a"}}), nil
	}, []string{"table"})
	require.NoError(t, err)
	_, err = resolver.Resolve(context.Background(), "table", &cdcEvent{
		NewImage: map[string]any{"z": 1, "b": 2},
		OldImage: map[string]any{"z": 3, "a": 4},
	})
	require.ErrorContains(t, err, "unknown columns for table table: [b z]")
}

func TestSchemaResolverSerializesRefresh(t *testing.T) {
	loads := 0
	loadedSchema := abstract.NewTableSchema([]abstract.ColSchema{{ColumnName: "a"}})
	resolver, err := newSchemaResolver(context.Background(), func(_ context.Context, _ string) (*abstract.TableSchema, error) {
		loads++
		return loadedSchema, nil
	}, []string{"table"})
	require.NoError(t, err)

	loadedSchema = abstract.NewTableSchema([]abstract.ColSchema{{ColumnName: "a"}, {ColumnName: "b"}})

	const goroutines = 10
	var waitGroup sync.WaitGroup
	errors := make(chan error, goroutines)
	waitGroup.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer waitGroup.Done()
			_, resolveErr := resolver.Resolve(context.Background(), "table", &cdcEvent{Update: map[string]any{"b": 1}})
			errors <- resolveErr
		}()
	}
	waitGroup.Wait()
	close(errors)
	for resolveErr := range errors {
		require.NoError(t, resolveErr)
	}
	require.Equal(t, 2, loads)
}

func TestSchemaResolverRecognizesEventColumns(t *testing.T) {
	tableSchema := abstract.NewTableSchema([]abstract.ColSchema{{ColumnName: "a"}})
	check := func(t *testing.T, event *cdcEvent, expectedError bool) {
		loads := 0
		resolver, err := newSchemaResolver(context.Background(), func(_ context.Context, _ string) (*abstract.TableSchema, error) {
			loads++
			return tableSchema, nil
		}, []string{"table"})
		require.NoError(t, err)

		_, err = resolver.Resolve(context.Background(), "table", event)
		if expectedError {
			require.ErrorContains(t, err, "unknown columns")
			require.Equal(t, 2, loads)
			return
		}
		require.NoError(t, err)
		require.Equal(t, 1, loads)
	}

	t.Run("UnknownOldImageColumn", func(t *testing.T) {
		check(t, &cdcEvent{NewImage: map[string]any{"a": 1}, OldImage: map[string]any{"b": 2}}, true)
	})

	t.Run("KnownUpdate", func(t *testing.T) {
		check(t, &cdcEvent{Update: map[string]interface{}{"a": 1}}, false)
	})

	t.Run("UpdateContainsUnknownColumn", func(t *testing.T) {
		check(t, &cdcEvent{Update: map[string]interface{}{"a": 1, "b": 2}}, true)
	})

	t.Run("UnknownUpdateColumn", func(t *testing.T) {
		check(t, &cdcEvent{Update: map[string]interface{}{"b": 1}}, true)
	})

	t.Run("KnownNewImage", func(t *testing.T) {
		check(t, &cdcEvent{NewImage: map[string]interface{}{"a": 1}}, false)
	})

	t.Run("NewImageContainsUnknownColumn", func(t *testing.T) {
		check(t, &cdcEvent{NewImage: map[string]interface{}{"a": 1, "b": 2}}, true)
	})

	t.Run("UnknownNewImageColumn", func(t *testing.T) {
		check(t, &cdcEvent{NewImage: map[string]interface{}{"b": 1}}, true)
	})
}

func TestSchemaResolverKeepsCachedSchemasAfterCanceledRefresh(t *testing.T) {
	schema := abstract.NewTableSchema([]abstract.ColSchema{{ColumnName: "a"}})
	loads := 0
	tables := []string{"first", "second"}
	resolver, err := newSchemaResolver(context.Background(), func(ctx context.Context, _ string) (*abstract.TableSchema, error) {
		loads++
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return schema, nil
	}, tables)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = resolver.Resolve(ctx, "first", &cdcEvent{Update: map[string]any{"b": 1}})
	require.ErrorIs(t, err, context.Canceled)

	for _, table := range tables {
		cached, err := resolver.Resolve(context.Background(), table, &cdcEvent{Update: map[string]any{"a": 1}})
		require.NoError(t, err)
		require.Same(t, schema, cached.TableSchema)
	}
	require.Equal(t, 3, loads)
}
