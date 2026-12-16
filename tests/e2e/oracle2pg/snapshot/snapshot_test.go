package snapshot

import (
	"context"
	_ "embed"
	"fmt"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	provider_oracle "github.com/transferia/transferia/pkg/providers/oracle"
	"github.com/transferia/transferia/pkg/providers/oracle/oraclerecipe"
	provider_postgres "github.com/transferia/transferia/pkg/providers/postgres"
	"github.com/transferia/transferia/tests/helpers/delivery"
	"github.com/transferia/transferia/tests/helpers/network"
	_ "github.com/transferia/transferia/tests/helpers/registration/oracle"
	_ "github.com/transferia/transferia/tests/helpers/registration/postgres"
	"github.com/transferia/transferia/tests/helpers/storage/storagecomparison"
	transferhelpers "github.com/transferia/transferia/tests/helpers/transfer"
)

//go:embed dump/init.sql
var initSQL string

func TestSnapshot(t *testing.T) {
	t.Setenv("YC", "1")
	source := *oraclerecipe.RecipeOracleSource()
	dstPort, err := strconv.Atoi(os.Getenv("PG_LOCAL_PORT"))
	require.NoError(t, err)
	target := provider_postgres.PgDestination{
		Hosts:    []string{"localhost"},
		User:     os.Getenv("PG_LOCAL_USER"),
		Password: model.SecretString(os.Getenv("PG_LOCAL_PASSWORD")),
		Database: os.Getenv("PG_LOCAL_DATABASE"),
		Port:     dstPort,
		Cleanup:  model.Drop,
	}
	transferhelpers.InitSrcDst(transferhelpers.TransferID, &source, &target, abstract.TransferTypeSnapshotOnly)
	require.NoError(t, oraclerecipe.ExecSQL(context.Background(), &source, initSQL))

	defer func() {
		require.NoError(t, network.CheckConnections(
			network.LabeledPort{Label: "Oracle source", Port: source.Port},
			network.LabeledPort{Label: "PG target", Port: target.Port},
		))
	}()

	t.Run("Group", func(t *testing.T) {
		t.Run("Snapshot", func(t *testing.T) {
			snapshot(t, source, target)
		})
		t.Run("TNSSnapshot", func(t *testing.T) {
			tnsSource := source
			tnsSource.ConnectionType = provider_oracle.OracleTNSConnection
			tnsSource.TNSConnectString = fmt.Sprintf(`
				(DESCRIPTION=
					(ADDRESS=(PROTOCOL=TCP)(HOST=%s)(PORT=%d))
					(CONNECT_DATA=(SERVICE_NAME=%s)))`, source.Host, source.Port, source.ServiceName)
			snapshot(t, tnsSource, target)
		})
		t.Run("EasyConnectNetworkOptionsSnapshot", func(t *testing.T) {
			tnsSource := source
			tnsSource.ConnectionType = provider_oracle.OracleTNSConnection
			tnsSource.TNSConnectString = fmt.Sprintf("%s/%s?sdu=16384&recv_buf_size=32768&send_buf_size=32768&enable=broken&source_route=off",
				net.JoinHostPort(source.Host, strconv.Itoa(source.Port)), source.ServiceName)
			snapshot(t, tnsSource, target)
		})
		t.Run("TNSFailoverSnapshot", func(t *testing.T) {
			// Reserve a local address which accepts TCP but never speaks Oracle.
			// The connect timeout must make the client try the second address.
			unresponsive, err := net.Listen("tcp4", "127.0.0.1:0")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, unresponsive.Close()) })

			tnsSource := source
			tnsSource.ConnectionType = provider_oracle.OracleTNSConnection
			tnsSource.TNSConnectString = fmt.Sprintf(`
				(DESCRIPTION=
					(CONNECT_TIMEOUT=2)(TRANSPORT_CONNECT_TIMEOUT=1)(RETRY_COUNT=0)
					(ADDRESS_LIST=(LOAD_BALANCE=OFF)(FAILOVER=ON)
						(ADDRESS=(PROTOCOL=TCP)(HOST=127.0.0.1)(PORT=%d))
						(ADDRESS=(PROTOCOL=TCP)(HOST=%s)(PORT=%d)))
					(CONNECT_DATA=(SERVICE_NAME=%s)))`,
				unresponsive.Addr().(*net.TCPAddr).Port, source.Host, source.Port, source.ServiceName)
			snapshot(t, tnsSource, target)
		})
	})
}

func snapshot(t *testing.T, source provider_oracle.OracleSource, target provider_postgres.PgDestination) {
	t.Helper()
	source.IncludeTables = []string{"DT_TEST.TEST_SNAPSHOT"}

	transfer := transferhelpers.MakeTransfer(transferhelpers.TransferID, &source, &target, abstract.TransferTypeSnapshotOnly)

	worker := delivery.Activate(t, transfer)
	defer worker.Close(t)

	storagecomparison.CheckRowsCount(t, &target, "dt_test", "test_snapshot", 3)

	pool, err := provider_postgres.MakeConnPoolFromDst(&target, logger.Log)
	require.NoError(t, err)
	defer pool.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var rowsJSON string
	require.NoError(t, pool.QueryRow(ctx, `
		SELECT json_agg(json_build_array(id, name, num_val, ts_val IS NOT NULL) ORDER BY id)::text
		FROM dt_test.test_snapshot`).Scan(&rowsJSON))
	// With ConvertNumberToInt64 disabled, Oracle NUMBER columns are transferred as decimal strings.
	require.JSONEq(t, `[["1","Alice","100.5",true],["2","Bob","200.25",true],["3","Charlie",null,true]]`, rowsJSON)
}
