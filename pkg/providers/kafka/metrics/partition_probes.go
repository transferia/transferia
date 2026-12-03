package metrics

import (
	"context"
	"crypto/sha256"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl"
)

// ProbeConnection identifies the resolved broker, TLS and SASL settings within one endpoint.
type ProbeConnection struct {
	clusterID     string
	brokers       string
	user          string
	saslMechanism string
	passwordHash  [sha256.Size]byte
	useTLS        bool
	caHash        [sha256.Size]byte
}

func NewProbeConnection(clusterID string, brokers []string, useTLS bool, caPEM string, mechanism sasl.Mechanism, user string, password string) ProbeConnection {
	// Discovery can return the same seed brokers in a different order.
	sortedBrokers := slices.Clone(brokers)
	slices.Sort(sortedBrokers)
	var key ProbeConnection
	key.clusterID = clusterID
	key.brokers = strings.Join(sortedBrokers, "\x00")
	key.useTLS = useTLS
	if useTLS {
		key.caHash = sha256.Sum256([]byte(caPEM))
	}
	if mechanism != nil {
		key.saslMechanism = mechanism.Name()
		key.user = user
		key.passwordHash = sha256.Sum256([]byte(password))
	}
	return key
}

// PartitionProbes shares ListOffsets and its Kafka metadata cache between
// explicitly assigned readers with matching connection settings.
type PartitionProbes struct {
	mu       sync.Mutex
	sessions map[ProbeConnection]*partitionProbeSession
}

type partitionProbeSession struct {
	connection     ProbeConnection
	client         *kgo.Client
	requestSharded func(context.Context, kmsg.Request) []kgo.ResponseShard
	ctx            context.Context
	cancel         context.CancelFunc
	probeDone      chan struct{}

	assigned  map[sourcecheck.Partition]*PartitionCheck
	nextProbe time.Time
}

type PartitionCheck struct {
	owner   *PartitionProbes
	session *partitionProbeSession
	key     sourcecheck.Partition
	row     *sourcecheck.Check
	polled  bool // reader entered Fetch since the last probe
}

func (p *PartitionProbes) Assign(checks *sourcecheck.Checks, connection ProbeConnection, opts []kgo.Opt, topic string, partition int32) (*PartitionCheck, error) {
	if checks == nil {
		return nil, nil
	}
	p.mu.Lock()
	s := p.sessions[connection]
	if s == nil {
		client, err := kgo.NewClient(probeClientOptions(opts)...)
		if err != nil {
			p.mu.Unlock()
			return nil, err
		}
		ctx, cancel := context.WithCancel(context.Background())
		s = &partitionProbeSession{
			connection:     connection,
			client:         client,
			requestSharded: client.RequestSharded,
			ctx:            ctx,
			cancel:         cancel,
			probeDone:      nil,
			assigned:       make(map[sourcecheck.Partition]*PartitionCheck),
			nextProbe:      time.Now().Add(sourcecheck.ProbeInterval),
		}
		if p.sessions == nil {
			p.sessions = make(map[ProbeConnection]*partitionProbeSession)
		}
		p.sessions[connection] = s
	}
	key := sourcePartition(topic, partition)
	var retired *partitionProbeSession
	for _, previous := range p.sessions {
		if old := previous.assigned[key]; old != nil {
			old.row.Close()
			if previous != s {
				retired = p.unassign(previous, key)
			}
			break
		}
	}
	c := &PartitionCheck{
		owner:   p,
		session: s,
		key:     key,
		row:     checks.RegisterPartition(key),
		polled:  false,
	}
	s.assigned[key] = c
	p.mu.Unlock()
	retired.close()
	return c, nil
}

func (c *PartitionCheck) Close() {
	if c == nil {
		return
	}
	p := c.owner
	p.mu.Lock()
	if c.session.assigned[c.key] != c {
		p.mu.Unlock()
		return
	}
	c.row.Close()
	retired := p.unassign(c.session, c.key)
	p.mu.Unlock()
	retired.close()
}

// unassign removes an empty session from the pool so the caller can close it outside the lock.
func (p *PartitionProbes) unassign(s *partitionProbeSession, key sourcecheck.Partition) *partitionProbeSession {
	delete(s.assigned, key)
	if len(s.assigned) > 0 {
		return nil
	}
	delete(p.sessions, s.connection)
	return s
}

func (s *partitionProbeSession) close() {
	if s == nil {
		return
	}
	s.cancel()
	if s.probeDone != nil {
		<-s.probeDone
	}
	s.client.Close()
}

func (c *PartitionCheck) BeforeFetch(timeout time.Duration) time.Duration {
	if c == nil {
		return timeout
	}
	p := c.owner
	p.mu.Lock()
	defer p.mu.Unlock()
	s := c.session
	if s.assigned[c.key] != c {
		return timeout
	}
	return min(timeout, time.Until(s.probeBeforeFetch(time.Now(), c)))
}

// New assignments join the next shared probe once their readers enter Fetch.
func (s *partitionProbeSession) probeBeforeFetch(now time.Time, caller *PartitionCheck) time.Time {
	caller.polled = true
	if now.Before(s.nextProbe) {
		return s.nextProbe
	}
	if s.probeDone != nil {
		select {
		case <-s.probeDone:
		default:
			return now.Add(time.Second)
		}
	}
	rows := make(map[sourcecheck.Partition]*sourcecheck.Check)
	for key, assigned := range s.assigned {
		if assigned.polled {
			rows[key] = assigned.row
			assigned.polled = false
		}
	}
	s.nextProbe = now.Add(sourcecheck.ProbeInterval)
	// This Fetch also counts towards the next probe.
	caller.polled = true
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	done := make(chan struct{})
	s.probeDone = done
	go func() {
		defer close(done)
		defer cancel()
		probeOffsets(ctx, s.requestSharded, rows)
	}()
	return s.nextProbe
}
