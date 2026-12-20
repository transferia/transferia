package tasks

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/providers/postgres"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	ya_zap "go.ytsaurus.tech/library/go/core/log/zap"
)

func TestLogReplicationSchemas(t *testing.T) {
	id := abstract.TableID{Namespace: "", Name: "dir/empty"}
	cols := abstract.TableColumns{abstract.MakeOriginallyTypedColSchema("data", "any", "ydb:Yson")}
	list := func(context.Context) (abstract.TableMap, error) {
		return abstract.TableMap{
			id:             {Schema: abstract.NewTableSchema(cols)},
			{Name: "view"}: {IsView: true},
		}, nil
	}
	core, logs := observer.New(zap.InfoLevel)
	lgr := ya_zap.NewWithCore(core)
	logReplicationSchemas(t.Context(), list, lgr)

	entries := logs.FilterMessage("got table schema").All()
	require.Len(t, entries, 1)
	fields := entries[0].ContextMap()
	require.Equal(t, id.Fqtn(), fields["table"])
	var got abstract.TableColumns
	require.NoError(t, json.Unmarshal([]byte(fields["table_schema"].(string)), &got))
	require.Equal(t, cols, got)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	logReplicationSchemas(ctx, func(context.Context) (abstract.TableMap, error) {
		t.Fatal("canceled lookup started")
		return nil, nil
	}, lgr)
	logReplicationSchemas(t.Context(), func(context.Context) (abstract.TableMap, error) {
		return nil, errors.New("metadata unavailable")
	}, lgr)
	require.Equal(t, 1, logs.FilterMessage("got table schema").Len())
	require.Equal(t, 1, logs.FilterLevelExact(zap.WarnLevel).Len())
}

func TestLogReplicationSchemasOnlyOnMainWorker(t *testing.T) {
	transfer := new(model.Transfer)
	transfer.Src = new(postgres.PgSource)
	// Invalid filter fails during preparation, before any connection is opened.
	transfer.DataObjects = &model.DataObjects{IncludeObjects: []string{"a.b.c"}}
	core, logs := observer.New(zap.WarnLevel)
	lgr := ya_zap.NewWithCore(core)
	transfer.ReplicationRuntime = &abstract.LocalRuntime{CurrentJob: 1}
	LogReplicationSchemas(t.Context(), transfer, lgr)
	require.Zero(t, logs.Len())

	transfer.ReplicationRuntime = &abstract.LocalRuntime{CurrentJob: 0}
	LogReplicationSchemas(t.Context(), transfer, lgr)
	require.Equal(t, 1, logs.FilterMessage("unable to prepare replication schema lookup").Len())
}
