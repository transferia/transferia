package cdc

import (
	"context"
	"strings"

	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/parsers"
	"github.com/transferia/transferia/pkg/util/jsonx"
	"github.com/ydb-platform/ydb-go-sdk/v3/table/options"
)

type TableDescriber interface {
	DescribeTable(ctx context.Context, path string, opts ...options.DescribeTableOption) (*options.Description, error)
}

type Parser struct {
	resolver *schemaResolver
	database string
	feedName string
}

func (p *Parser) Parse(ctx context.Context, batches []parsers.MessageBatch, fillDefaults bool) ([]abstract.ChangeItem, error) {
	count := 0
	for _, batch := range batches {
		count += len(batch.Messages)
	}
	items := make([]abstract.ChangeItem, 0, count)
	for _, batch := range batches {
		tablePath := makeTablePathFromTopicPath(batch.Topic, p.feedName, p.database)
		for i := range batch.Messages {
			message := &batch.Messages[i]
			var event cdcEvent
			if err := jsonx.Unmarshal(message.Value, &event); err != nil {
				return nil, xerrors.Errorf("unable to deserialize json, err: %w", err)
			}

			schema, err := p.resolver.Resolve(ctx, tablePath, &event)
			if err != nil {
				return nil, xerrors.Errorf("unable to resolve schema for CDC event for table %s at partition %d offset %d: %w", tablePath, batch.Partition, message.Offset, err)
			}

			item, err := convertToChangeItem(
				tablePath,
				schema,
				&event,
				message.WriteTime,
				int64(message.Offset),
				int64(batch.Partition),
				uint64(len(message.Value)),
				fillDefaults,
			)
			if err != nil {
				return nil, xerrors.Errorf("unable to convert CDC event for table %s at partition %d offset %d: %w", tablePath, batch.Partition, message.Offset, err)
			}
			items = append(items, *item)
		}
	}
	return items, nil
}

func makeTablePathFromTopicPath(topicPath, feedName, database string) string {
	result := strings.TrimSuffix(topicPath, "/"+feedName)
	if !strings.HasPrefix(database, "/") {
		database = "/" + database
	}
	result = strings.TrimPrefix(result, database)
	result = strings.TrimPrefix(result, "/")
	return result
}

func NewParser(ctx context.Context, describer TableDescriber, database, feedName string, tablePaths []string) (*Parser, error) {
	resolver, err := newSchemaResolver(ctx, newYDBSchemaLoader(describer, database), tablePaths)
	if err != nil {
		return nil, xerrors.Errorf("unable to initialize table schemas: %w", err)
	}

	return &Parser{
		resolver: resolver,
		database: database,
		feedName: feedName,
	}, nil
}
