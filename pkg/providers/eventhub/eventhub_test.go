package eventhub_test

import (
	"context"
	"fmt"
	"math/rand"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azeventhubs/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	dt_metrics "github.com/transferia/transferia/internal/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	provider_eventhub "github.com/transferia/transferia/pkg/providers/eventhub"
	eventhubmetrics "github.com/transferia/transferia/pkg/providers/eventhub/metrics"
	"github.com/transferia/transferia/pkg/stats"
	sourcecheck "github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
	mocksink "github.com/transferia/transferia/tests/helpers/mock_sink"
	"go.ytsaurus.tech/library/go/core/log"
	ya_zap "go.ytsaurus.tech/library/go/core/log/zap"
)

const (
	testCasesNum     = 30
	firstEventOffset = "-1"
	runTimeout       = 60 // seconds
)

var namespace, hub, consumerGroup string

func TestFirstProbeAllowsTimeForAMQPConnection(t *testing.T) {
	dialBudget := make(chan time.Duration, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := eventhubmetrics.NewProbeClient(func() (*azeventhubs.ConsumerClient, error) {
		return azeventhubs.NewConsumerClientFromConnectionString(
			"Endpoint=sb://test.servicebus.windows.net/;SharedAccessKeyName=test;SharedAccessKey=test",
			"orders", "test", &azeventhubs.ConsumerClientOptions{
				RetryOptions: azeventhubs.RetryOptions{MaxRetries: -1},
				NewWebSocketConn: func(ctx context.Context, _ azeventhubs.WebSocketConnParams) (net.Conn, error) {
					deadline, _ := ctx.Deadline()
					dialBudget <- time.Until(deadline)
					return nil, context.Canceled
				},
			})
	})
	defer client.Close()
	check := client.RegisterPartition(sourcecheck.New(dt_metrics.NewRegistry()), "orders", "0")
	defer check.Close()
	check.ProbeIfDue(ctx)
	select {
	case remaining := <-dialBudget:
		require.Greater(t, remaining, time.Second)
	case <-time.After(5 * time.Second):
		t.Fatal("probe did not start dialing")
	}
}

func init() {
	namespace = os.Getenv("EVENTHUB_NAMESPACE")
	hub = os.Getenv("EVENTHUB_NAME")
	consumerGroup = os.Getenv("EVENTHUB_CONSUMER_GROUP")
}

type (
	stat struct {
		sent, received uint
	}
	eventhubSender struct {
		client *azeventhubs.ProducerClient
	}
)

// Manual test based on Azure Eventhub.
// You should create eventhub instance in Azure using Terraform recipes in ./azure/ directory:
//  1. First, you need Azure login and az-cli and terraform
//  2. Login using az cli:
//     $ az login
//  3. Go to directoty with recipes and create eventhub using terraform recipe:
//     $ cd ./azure/
//     $ terraform init
//     $ terraform apply
//  4. Set environment variables for test:
//     $ export EVENTHUB_NAMESPACE=$(terraform output --raw eventhub_namespace)
//     $ export EVENTHUB_NAME=$(terraform output --raw eventhub_name)
//     $ export EVENTHUB_CONSUMER_GROUP=$(terraform output --raw eventhub_consumer_group)
//     $ export EVENTHUB_KEY_NAME=$(terraform output --raw eventhub_key_name)
//     $ export EVENTHUB_KEY_VALUE=$(terraform output --raw eventhub_key_value)
//  5. Go to directory with test and Run test:
//     $ cd ../
//     $ CGO_ENABLED=0 go test ./...
func TestNewSource(t *testing.T) {
	cases := make(map[string]*stat)
	for i := 0; i < testCasesNum; i++ {
		cases[randomString(20)] = &stat{}
	}
	if os.Getenv("EVENTHUB_KEY_NAME") == "" {
		t.Skip()
		return
	}

	transferID, err := uuid.NewUUID()
	require.NoError(t, err)

	cfg := &provider_eventhub.EventHubSource{
		ConsumerGroup:  consumerGroup,
		NamespaceName:  namespace,
		HubName:        hub,
		StartingOffset: firstEventOffset,
		Auth: &provider_eventhub.EventHubAuth{
			Method:   provider_eventhub.EventHubAuthSAS,
			KeyName:  os.Getenv("EVENTHUB_KEY_NAME"),
			KeyValue: model.SecretString(os.Getenv("EVENTHUB_KEY_VALUE")),
		},
	}

	ctx := context.Background()

	logger, err := ya_zap.New(ya_zap.CLIConfig(log.DebugLevel))
	require.NoError(t, err)

	src, err := provider_eventhub.NewSource(transferID.String(), cfg, logger, stats.NewSourceStats(dt_metrics.NewRegistry()))
	require.NoError(t, err)
	logger.Info("eventhub source was initialized")

	sender, err := newEventhubSender(cfg)
	require.NoError(t, err)
	defer sender.Close(ctx)
	logger.Info("eventhub sender was initialized")

	t.Run("sender", func(t *testing.T) {
		for data, counters := range cases {
			err = sender.Send(ctx, []byte(data))
			require.NoError(t, err)
			counters.sent += 1
		}
	})
	logger.Infof("%d messages were sent", len(cases))

	timer := time.NewTimer(runTimeout * time.Second)
	go func() {
		for {
			select {
			case <-timer.C:
				logger.Warn("receiving was stopped by timeout")
				src.Stop()
				return
			default:
				continue
			}
		}
	}()

	sink := mocksink.NewMockAsyncSink(func(items []abstract.ChangeItem) error {
		for _, in := range items {
			dataColumnIdx := -1
			for idx, columnName := range in.ColumnNames {
				if columnName == "data" {
					dataColumnIdx = idx
					break
				}
			}
			if dataColumnIdx < 0 {
				return xerrors.Errorf("there is no \"data\" column in event")
			}

			if len(in.ColumnValues) < dataColumnIdx {
				return xerrors.Errorf("there is no %d'th column in ColumnValues", dataColumnIdx)
			}

			var value string
			switch typed := in.ColumnValues[dataColumnIdx].(type) {
			case string:
				value = typed
			case []byte:
				value = string(typed)
			default:
				return xerrors.Errorf("wrong type of interface: %T", in.ColumnValues[dataColumnIdx])
			}

			counters, ok := cases[value]
			if !ok {
				return xerrors.Errorf("unknown message: %s", value)
			}
			counters.received += 1
		}
		return nil
	})

	err = src.Run(sink)
	require.NoError(t, err)
	logger.Info("eventhub source was started")

	t.Run("receiver", func(t *testing.T) {
		for data, counter := range cases {
			if counter.sent != counter.received {
				t.Errorf("missed event: \"%s\", sent: %d, received: %d", data, counter.sent, counter.received)
			}
		}
	})
}

func newEventhubSender(cfg *provider_eventhub.EventHubSource) (*eventhubSender, error) {
	connString := buildConnectionString(cfg)
	client, err := azeventhubs.NewProducerClientFromConnectionString(connString, cfg.HubName, nil)
	if err != nil {
		return nil, err
	}
	return &eventhubSender{client: client}, nil
}

func buildConnectionString(cfg *provider_eventhub.EventHubSource) string {
	namespace := strings.TrimSpace(cfg.NamespaceName)
	namespace = strings.TrimPrefix(namespace, "sb://")
	namespace = strings.TrimSuffix(namespace, "/")
	if !strings.Contains(namespace, ".") {
		namespace += ".servicebus.windows.net"
	}
	return fmt.Sprintf(
		"Endpoint=sb://%s/;SharedAccessKeyName=%s;SharedAccessKey=%s",
		namespace,
		cfg.Auth.KeyName,
		string(cfg.Auth.KeyValue),
	)
}

func (sender *eventhubSender) Close(ctx context.Context) error {
	if sender == nil || sender.client == nil {
		return nil
	}
	return sender.client.Close(ctx)
}

func (sender *eventhubSender) Send(ctx context.Context, data []byte) error {
	batch, err := sender.client.NewEventDataBatch(ctx, nil)
	if err != nil {
		return err
	}

	err = batch.AddEventData(&azeventhubs.EventData{Body: data}, nil)
	if err != nil {
		if xerrors.Is(err, azeventhubs.ErrEventDataTooLarge) {
			return xerrors.New("event data is too large to send")
		}
		return err
	}

	return sender.client.SendEventDataBatch(ctx, batch, nil)
}

var letters = []rune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")

func randomString(n int) string {
	b := make([]rune, n)
	for i := range b {
		b[i] = letters[rand.Intn(len(letters))]
	}
	return string(b)
}
