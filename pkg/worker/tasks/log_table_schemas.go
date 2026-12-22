package tasks

import (
	"context"
	"encoding/json"
	"runtime/debug"

	"github.com/transferia/transferia/library/go/core/metrics/nop"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/providers"
	"go.ytsaurus.tech/library/go/core/log"
)

func logTableSchemas(lgr log.Logger, tables abstract.TableMap) {
	for tableID, tableInfo := range tables {
		jsonSchema, _ := json.Marshal(tableInfo.Schema.Columns())
		lgr.Info("got table schema", log.String("table", tableID.Fqtn()), log.ByteString("table_schema", jsonSchema))
	}
}

// LogReplicationSchemas finishes the metadata lookup before replication opens its own connections.
func LogReplicationSchemas(ctx context.Context, transfer *model.Transfer, lgr log.Logger) {
	if ctx.Err() != nil {
		return
	}
	provider, ok := providers.Source[providers.ReplicationTableLister](
		lgr, nop.Registry{}, coordinator.NewFakeClient(), transfer,
	)
	if !ok {
		return
	}
	if rt, ok := transfer.RuntimeForReplication().(abstract.ShardingTaskRuntime); ok && rt.CurrentJobIndex() != 0 {
		return
	}
	list, err := provider.NewReplicationTableLister()
	if err != nil {
		lgr.Warn("unable to prepare replication schema lookup", log.Error(err))
		return
	}
	logReplicationSchemas(ctx, list, lgr)
}

func logReplicationSchemas(ctx context.Context, list providers.TableListFunc, lgr log.Logger) {
	defer func() {
		if recover() != nil {
			lgr.Warn("panic while listing replication table schemas", log.String("stacktrace", string(debug.Stack())))
		}
	}()
	if ctx.Err() != nil {
		return
	}
	tables, err := list(ctx)
	if err != nil {
		lgr.Warn("unable to list replication table schemas", log.Error(err))
		return
	}
	if ctx.Err() != nil {
		return
	}
	model.ExcludeViews(tables)
	logTableSchemas(lgr, tables)
}
