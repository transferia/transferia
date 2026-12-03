package metrics

import (
	"context"
	"fmt"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azeventhubs/v2"
	sourcecheck "github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
)

// ProbeClients shards management checks across isolated, reusable connections.
type ProbeClients [8]*ProbeClient

func NewProbeClients(newClient func() (*azeventhubs.ConsumerClient, error)) *ProbeClients {
	clients := new(ProbeClients)
	for index := range clients {
		clients[index] = NewProbeClient(newClient)
	}
	return clients
}

func (p *ProbeClients) RegisterPartition(checks *sourcecheck.Checks, hub string, partition string) *PartitionCheck {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(partition))
	return p[hash.Sum32()%uint32(len(p))].RegisterPartition(checks, hub, partition)
}

func (p *ProbeClients) Close() {
	for _, client := range p {
		client.Close()
	}
}

type PartitionCheck struct {
	check     *sourcecheck.Check
	partition string
	client    *ProbeClient
}

// ProbeClient owns the management client independently of data delivery.
type ProbeClient struct {
	mu        sync.Mutex
	newClient func() (*azeventhubs.ConsumerClient, error)
	client    *azeventhubs.ConsumerClient
	closed    bool
	probing   atomic.Bool
}

func NewProbeClient(newClient func() (*azeventhubs.ConsumerClient, error)) *ProbeClient {
	return &ProbeClient{mu: sync.Mutex{}, newClient: newClient, client: nil, closed: false, probing: atomic.Bool{}}
}

func (p *ProbeClient) getClient() (*azeventhubs.ConsumerClient, time.Duration, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, 0, fmt.Errorf("Event Hubs probe client is closed")
	}
	if p.client == nil {
		client, err := p.newClient()
		if err != nil {
			return nil, 0, fmt.Errorf("create Event Hubs probe client: %w", err)
		}
		p.client = client
		// The first request also opens and authenticates the AMQP connection.
		return client, 10 * time.Second, nil
	}
	return p.client, time.Second, nil
}

func (p *ProbeClient) discard(client *azeventhubs.ConsumerClient) {
	p.mu.Lock()
	if p.client != client {
		p.mu.Unlock()
		return
	}
	p.client = nil
	p.mu.Unlock()

	go closeProbeClient(client)
}

func closeProbeClient(client *azeventhubs.ConsumerClient) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = client.Close(ctx)
}

func (p *ProbeClient) Close() {
	p.mu.Lock()
	p.closed = true
	client := p.client
	p.client = nil
	p.mu.Unlock()
	if client != nil {
		go closeProbeClient(client)
	}
}

func (p *ProbeClient) probe(ctx context.Context, partition string) error {
	client, timeout, err := p.getClient()
	if err != nil {
		return fmt.Errorf("get Event Hubs probe client: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	// The management RPC ignores its context, so a timeout invalidates
	// this client and closes the connection to release outstanding probes.
	stop := context.AfterFunc(ctx, func() { p.discard(client) })
	defer func() {
		if !stop() {
			p.discard(client)
		}
	}()
	if _, err := client.GetPartitionProperties(ctx, partition, nil); err != nil {
		p.discard(client)
		return fmt.Errorf("probe Event Hubs partition: %w", err)
	}
	return ctx.Err()
}

// RegisterPartition checks the reader's partition without consuming events.
func (p *ProbeClient) RegisterPartition(checks *sourcecheck.Checks, hub string, partition string) *PartitionCheck {
	if checks == nil {
		return nil
	}
	return &PartitionCheck{
		check:     checks.RegisterPartition(sourcecheck.Partition{Database: "", Topic: hub, Partition: partition}),
		partition: partition,
		client:    p,
	}
}

func (p *PartitionCheck) ProbeIfDue(ctx context.Context) {
	if p == nil || !p.client.probing.CompareAndSwap(false, true) {
		return
	}
	if !p.check.ReserveProbe(time.Now()) {
		p.client.probing.Store(false)
		return
	}
	// The SDK can wait past the probe deadline. Keep it off the receive loop.
	go func() {
		err := ctx.Err()
		if err == nil {
			err = p.client.probe(ctx, p.partition)
		}
		p.finishProbe(err)
	}()
}

func (p *PartitionCheck) finishProbe(err error) {
	if err == nil {
		p.check.RecordResponse()
	}
	p.client.probing.Store(false)
}

func (p *PartitionCheck) Close() {
	if p == nil {
		return
	}
	p.check.Close()
}
