package cdc

import (
	"context"
	"path"
	"sort"
	"sync"
	"time"

	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	ydbschema "github.com/transferia/transferia/pkg/providers/ydb/schema"
)

type schemaLoader func(ctx context.Context, tablePath string) (*abstract.TableSchema, error)

type schemaResolver struct {
	mutex  sync.RWMutex
	loader schemaLoader
	tables map[string]*cachedSchema
}

func (r *schemaResolver) Resolve(ctx context.Context, tablePath string, event *cdcEvent) (*cachedSchema, error) {
	r.mutex.RLock()
	current := r.tables[tablePath]
	r.mutex.RUnlock()
	if current == nil {
		return nil, xerrors.Errorf("unknown table path: %s", tablePath)
	}
	if current.matches(event) {
		return current, nil
	}

	r.mutex.Lock()
	defer r.mutex.Unlock()

	if current = r.tables[tablePath]; current.matches(event) {
		return current, nil
	}

	cache, err := r.load(ctx, tablePath)
	if err != nil {
		return nil, err
	}
	if !cache.matches(event) {
		return nil, xerrors.Errorf("changefeed contains unknown columns for table %s: %v", tablePath, cache.unknownColumns(event))
	}

	return cache, nil
}

func (r *schemaResolver) load(ctx context.Context, tablePath string) (*cachedSchema, error) {
	loadCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	loadedSchema, err := r.loader(loadCtx, tablePath)
	if err != nil {
		return nil, xerrors.Errorf("unable to load schema for table %s: %w", tablePath, err)
	}
	cache := newCachedSchema(loadedSchema)
	r.tables[tablePath] = cache
	return cache, nil
}

func (r *schemaResolver) preload(ctx context.Context, tablePaths []string) error {
	for _, tablePath := range tablePaths {
		if _, ok := r.tables[tablePath]; ok {
			continue
		}
		if _, err := r.load(ctx, tablePath); err != nil {
			return xerrors.Errorf("unable to preload schema for table %s: %w", tablePath, err)
		}
	}
	return nil
}

type cachedSchema struct {
	*abstract.TableSchema
	columnIndex map[string]int
	keyNames    []string
}

func (s *cachedSchema) matches(event *cdcEvent) bool {
	for _, values := range event.columnValues() {
		for column := range values {
			if _, ok := s.columnIndex[column]; !ok {
				return false
			}
		}
	}
	return true
}

func (s *cachedSchema) unknownColumns(event *cdcEvent) []string {
	unknownColumnSet := make(map[string]struct{})
	for _, values := range event.columnValues() {
		for column := range values {
			if _, ok := s.columnIndex[column]; !ok {
				unknownColumnSet[column] = struct{}{}
			}
		}
	}

	unknownColumns := make([]string, 0, len(unknownColumnSet))
	for column := range unknownColumnSet {
		unknownColumns = append(unknownColumns, column)
	}
	sort.Strings(unknownColumns)

	return unknownColumns
}

func newCachedSchema(schema *abstract.TableSchema) *cachedSchema {
	return &cachedSchema{
		TableSchema: schema,
		columnIndex: abstract.MakeMapColNameToIndex(schema.Columns()),
		keyNames:    abstract.KeyNames(schema.Columns()),
	}
}

func newSchemaResolver(ctx context.Context, loader schemaLoader, tablePaths []string) (*schemaResolver, error) {
	resolver := &schemaResolver{
		mutex:  sync.RWMutex{},
		loader: loader,
		tables: make(map[string]*cachedSchema, len(tablePaths)),
	}
	if err := resolver.preload(ctx, tablePaths); err != nil {
		return nil, err
	}
	return resolver, nil
}

func newYDBSchemaLoader(describer TableDescriber, database string) schemaLoader {
	return func(ctx context.Context, tablePath string) (*abstract.TableSchema, error) {
		fullTablePath := path.Join(database, tablePath)
		description, err := describer.DescribeTable(ctx, fullTablePath)
		if err != nil {
			return nil, xerrors.Errorf("unable to describe table %s: %w", fullTablePath, err)
		}
		return abstract.NewTableSchema(ydbschema.FromYDB(description.Columns, description.PrimaryKey)), nil
	}
}
