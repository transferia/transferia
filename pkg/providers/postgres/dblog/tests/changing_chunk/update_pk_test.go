package changing_chunk

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	dt_metrics "github.com/transferia/transferia/internal/metrics"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	provider_postgres "github.com/transferia/transferia/pkg/providers/postgres"
	postgres_dblog "github.com/transferia/transferia/pkg/providers/postgres/dblog"
	"github.com/transferia/transferia/pkg/stats"
	"github.com/transferia/transferia/tests/helpers/changeitem"
	"github.com/transferia/transferia/tests/helpers/network"
	"github.com/transferia/transferia/tests/helpers/testmetrics"
	transferhelpers "github.com/transferia/transferia/tests/helpers/transfer"
	ytschema "go.ytsaurus.tech/yt/go/schema"
)

var (
	numberOfUpdates = 10
)

func init() {
	_ = os.Setenv("YC", "1") // to not go to vanga
	Source.WithDefaults()
}

func TestUpdateKey(t *testing.T) {
	defer func() {
		require.NoError(t, network.CheckConnections(
			network.LabeledPort{Label: "PG source", Port: Source.Port},
		))
	}()

	transferID := transferhelpers.GenerateTransferID("TestUpdateKey")
	Source.SlotID += transferID

	sinkParams := Source.ToSinkParams()
	sink, err := provider_postgres.NewSink(logger.Log, transferID, sinkParams, testmetrics.EmptyRegistry())
	require.NoError(t, err)

	arrColSchema := abstract.NewTableSchema([]abstract.ColSchema{
		{ColumnName: "id", DataType: ytschema.TypeInt32.String(), PrimaryKey: true},
		{ColumnName: "num", DataType: ytschema.TypeInt32.String(), PrimaryKey: false},
	})
	changeItemBuilder := changeitem.NewChangeItemsBuilder("public", testTableName, arrColSchema)

	cnt := 0

	opt := func() {
		for i := 1; cnt == 0 && i <= numberOfUpdates; i++ {
			require.NoError(t, sink.Push(changeItemBuilder.Updates(t, []map[string]interface{}{{"id": i - 10, "num": i}}, []map[string]interface{}{{"id": i, "num": i}})))
		}
		cnt++
	}

	pgStorage, err := provider_postgres.NewStorage(Source.ToStorageParams(nil))
	require.NoError(t, err)

	err = provider_postgres.CreateReplicationSlot(&Source)
	require.NoError(t, err)

	src, err := provider_postgres.NewSourceWrapper(
		&Source,
		Source.SlotID,
		nil,
		logger.Log,
		stats.NewSourceStats(dt_metrics.NewRegistry()),
		coordinator.NewFakeClient(),
		true,
	)
	require.NoError(t, err)

	storage, err := postgres_dblog.NewStorage(
		logger.Log, src, pgStorage, pgStorage.Conn, incrementalLimit, Source.SlotID, "public", provider_postgres.Represent,
		postgres_dblog.WithBetweenWatermarks(opt),
	)
	require.NoError(t, err)

	sourceTables, err := storage.TableList(nil)
	require.NoError(t, err)

	var numTable *abstract.TableDescription = nil
	tables := sourceTables.ConvertToTableDescriptions()

	for _, table := range tables {
		if table.Name == testTableName {
			numTable = &table
		}
	}

	require.NotNil(t, numTable)

	var output []abstract.ChangeItem

	pusher := func(items []abstract.ChangeItem) error {
		output = append(output, items...)

		return nil
	}

	err = storage.LoadTable(context.Background(), *numTable, pusher)
	require.NoError(t, err)

	// UPDATE by the old PK may affect zero rows on an empty destination.
	// Each moved key must also arrive as a complete snapshot row before S.
	var want, got []string
	for i := 1; i <= numberOfUpdates; i++ {
		values := fmt.Sprintf(":%d:%d", i-10, i)
		want = append(want, string(abstract.UpdateKind)+values, string(abstract.InsertKind)+values)
	}
	for _, item := range output {
		require.Equal(t, []string{"id", "num"}, item.ColumnNames)
		require.Len(t, item.ColumnValues, 2)
		got = append(got, fmt.Sprintf("%s:%v:%v", item.Kind, item.ColumnValues[0], item.ColumnValues[1]))
	}
	require.ElementsMatch(t, want, got)
}
