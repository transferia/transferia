package kafka

import (
	"context"

	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	yslices "github.com/transferia/transferia/library/go/slices"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/coordinator"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/middlewares"
	"github.com/transferia/transferia/pkg/providers"
	kafka_client "github.com/transferia/transferia/pkg/providers/kafka/client"
	kafka_metrics "github.com/transferia/transferia/pkg/providers/kafka/metrics"
	"github.com/transferia/transferia/pkg/stats"
	"github.com/transferia/transferia/pkg/util/gobwrapper"
	"github.com/transferia/transferia/pkg/util/queues/coherence_check"
	"github.com/transferia/transferia/pkg/util/set"
	"go.ytsaurus.tech/library/go/core/log"
)

func init() {
	destinationFactory := func() model.LoggableDestination {
		return new(KafkaDestination)
	}
	gobwrapper.RegisterName("*server.KafkaSource", new(KafkaSource))
	gobwrapper.RegisterName("*server.KafkaDestination", new(KafkaDestination))
	model.RegisterSource(ProviderType, func() model.LoggableSource {
		return new(KafkaSource)
	})
	model.RegisterDestination(ProviderType, destinationFactory)
	abstract.RegisterProviderName(ProviderType, "Kafka")

	providers.Register(ProviderType, New)
}

const ProviderType = abstract.ProviderType("kafka")

// To verify providers contract implementation
var (
	_ providers.Replication             = (*Provider)(nil)
	_ providers.PartitionableSource     = (*Provider)(nil)
	_ providers.PartitionListerProvider = (*Provider)(nil)
	_ providers.Sniffer                 = (*Provider)(nil)
	_ providers.Sinker                  = (*Provider)(nil)

	_ providers.Activator = (*Provider)(nil)
)

var systemTopics = set.New(
	"__consumer_offsets", // is used to store information about committed offsets for each topic:partition per group of consumers (groupID).
	"_schema",            // is not a default kafka topic (at least at kafka 8,9). This is an internal topic used by the Schema Registry which is a distributed storage layer for Avro schemas.
)

type Provider struct {
	logger          log.Logger
	registry        core_metrics.Registry
	cp              coordinator.Coordinator
	transfer        *model.Transfer
	partitionProbes kafka_metrics.PartitionProbes
}

func (p *Provider) Sniffer(_ context.Context) (abstract.Fetchable, error) {
	src, ok := p.transfer.Src.(*KafkaSource)
	if !ok {
		return nil, xerrors.Errorf("unexpected source type: %T", p.transfer.Src)
	}
	if err := src.WithConnectionID(); err != nil {
		return nil, xerrors.Errorf("unable to resolve connection for sniffer: %w", err)
	}
	topics := src.GroupTopics
	if len(topics) == 0 && src.Topic != "" {
		topics = append(topics, src.Topic)
	}
	var err error
	src.Auth.Password, err = ResolvePassword(src.Connection, src.Auth)
	if err != nil {
		return nil, xerrors.Errorf("unable to get password: %w", err)
	}

	if len(topics) == 0 { // no topics specified, we should sniff all topics
		brokers, err := ResolveBrokers(src.Connection)
		if err != nil {
			return nil, xerrors.Errorf("unable to resolve brokers: %w", err)
		}

		if len(brokers) == 0 {
			return nil, xerrors.New("empty brokers")
		}
		mechanism, err := src.Auth.GetAuthMechanism()
		if err != nil {
			return nil, xerrors.Errorf("unable to define auth mechanism: %w", err)
		}
		tlsCfg, err := src.Connection.TLSConfig()
		if err != nil {
			return nil, xerrors.Errorf("unable to construct tls config: %w", err)
		}
		kafkaClient, err := kafka_client.NewClient(brokers, mechanism, tlsCfg, nil)
		if err != nil {
			return nil, xerrors.Errorf("unable to create kafka client, err: %w", err)
		}
		topics, err = kafkaClient.ListTopics()
		if err != nil {
			return nil, xerrors.Errorf("unable to list topics: %w", err)
		}
		topics = yslices.Filter(topics, func(s string) bool {
			return !systemTopics.Contains(s) // ignore system topics
		})
	}
	return &sourceMultiTopics{
		src:      src,
		topics:   topics,
		logger:   p.logger,
		registry: p.registry,
	}, nil
}

func (p *Provider) Type() abstract.ProviderType {
	return ProviderType
}

func (p *Provider) Source(attemptMetrics *stats.ReplicationAttemptMetrics) (abstract.Source, error) {
	src, ok := p.transfer.Src.(*KafkaSource)
	if !ok {
		return nil, xerrors.Errorf("unexpected source type: %T", p.transfer.Src)
	}
	if err := src.WithConnectionID(); err != nil {
		return nil, xerrors.Errorf("unable to resolve connection for source: %w", err)
	}
	if !src.SynchronizeIsNeeded {
		src.SynchronizeIsNeeded = p.transfer.DstType() == "lb" // sorry for that
	}
	src.GroupTopics = p.inferTopicsFromTransfer(src)
	sourceStats := attemptMetrics.BuildSourceStats(p.registry)
	return NewSource(p.transfer.ID, src, p.logger, sourceStats)
}

func (p *Provider) PartitionLister() (abstract.PartitionLister, error) {
	src, ok := p.transfer.Src.(*KafkaSource)
	if !ok {
		return nil, xerrors.Errorf("unexpected source type: %T", p.transfer.Src)
	}
	listerConfig := *src
	listerConfig.GroupTopics = p.inferTopicsFromTransfer(src)

	return NewPartitionLister(&listerConfig)
}

func (p *Provider) inferTopicsFromTransfer(src *KafkaSource) []string {
	topics := p.transfer.DataObjects.GetIncludeObjects()
	if len(topics) != 0 && len(src.GroupTopics) == 0 {
		return topics
	}
	return src.GroupTopics
}

func (p *Provider) PartitionSource(partition abstract.Partition, attemptMetrics *stats.ReplicationAttemptMetrics) (abstract.QueueToS3Source, error) {
	src, ok := p.transfer.Src.(*KafkaSource)
	if !ok {
		return nil, xerrors.Errorf("unexpected async source type: %T", p.transfer.Src)
	}
	readerConfig := *src
	if err := readerConfig.WithConnectionID(); err != nil {
		return nil, xerrors.Errorf("unable to resolve connection for async source: %w", err)
	}

	partitionDesc := PartitionDescription{
		Topic:     partition.Topic,
		Partition: int32(partition.Partition),
	}

	sourceStats := attemptMetrics.BuildSourceStats(p.registry)
	return newPartitionSource(p.transfer.ID, &readerConfig, partitionDesc, p.logger, sourceStats, &p.partitionProbes)
}

func (p *Provider) Sink(middlewares.Config) (abstract.Sinker, error) {
	dst, ok := p.transfer.Dst.(*KafkaDestination)
	if !ok {
		return nil, xerrors.Errorf("unexpected target type: %T", p.transfer.Dst)
	}
	cfgCopy := *dst
	if err := cfgCopy.WithConnectionID(); err != nil {
		return nil, xerrors.Errorf("unable to resolve connection for sink: %w", err)
	}
	var err error
	cfgCopy.FormatSettings, err = coherence_check.InferFormatSettings(p.logger, p.transfer.Src, cfgCopy.FormatSettings)
	if err != nil {
		return nil, xerrors.Errorf("unable to infer format settings: %w", err)
	}
	return NewReplicationSink(&cfgCopy, p.registry, p.logger)
}

func (p *Provider) SnapshotSink(middlewares.Config) (abstract.Sinker, error) {
	dst, ok := p.transfer.Dst.(*KafkaDestination)
	if !ok {
		return nil, xerrors.Errorf("unexpected target type: %T", p.transfer.Dst)
	}
	cfgCopy := *dst
	if err := cfgCopy.WithConnectionID(); err != nil {
		return nil, xerrors.Errorf("unable to resolve connection for snapshot sink: %w", err)
	}
	var err error
	cfgCopy.FormatSettings, err = coherence_check.InferFormatSettings(p.logger, p.transfer.Src, cfgCopy.FormatSettings)
	if err != nil {
		return nil, xerrors.Errorf("unable to infer format settings: %w", err)
	}
	return NewSnapshotSink(&cfgCopy, p.registry, p.logger)
}

func (p *Provider) Activate(_ context.Context, _ *model.TransferOperation, _ abstract.TableMap, _ providers.ActivateCallbacks) error {
	if p.transfer.SrcType() == ProviderType && !p.transfer.IncrementOnly() {
		return xerrors.New("Only allowed mode for Kafka source is replication")
	}
	return nil
}

func New(lgr log.Logger, registry core_metrics.Registry, cp coordinator.Coordinator, transfer *model.Transfer, _ *model.TransferOperation) providers.Provider {
	return &Provider{
		logger:          lgr,
		registry:        registry,
		cp:              cp,
		transfer:        transfer,
		partitionProbes: kafka_metrics.PartitionProbes{},
	}
}
