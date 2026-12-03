package metrics

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/pkg/stats/replication_source_checked_at"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type probeClientCount struct {
	opened atomic.Int32
	closed atomic.Int32
}

var (
	_ kgo.HookNewClient    = (*probeClientCount)(nil)
	_ kgo.HookClientClosed = (*probeClientCount)(nil)
)

func (c *probeClientCount) OnNewClient(*kgo.Client)    { c.opened.Add(1) }
func (c *probeClientCount) OnClientClosed(*kgo.Client) { c.closed.Add(1) }

func TestPartitionProbesStaggeredAssignments(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	var probes PartitionProbes
	var clients probeClientCount
	opts := []kgo.Opt{kgo.WithHooks(&clients)}
	assign := func(id int32) *PartitionCheck {
		lease, err := probes.Assign(sourcecheck.New(registry), ProbeConnection{}, opts, "orders", id)
		require.NoError(t, err)
		t.Cleanup(lease.Close)
		return lease
	}

	first := assign(0)
	session := first.session
	var calls [][]int32
	session.requestSharded = func(_ context.Context, r kmsg.Request) []kgo.ResponseShard {
		request := r.(*kmsg.ListOffsetsRequest)
		var ids []int32
		var response kmsg.ListOffsetsResponseTopic
		for _, topic := range request.Topics {
			response.Topic = topic.Topic
			for _, partition := range topic.Partitions {
				ids = append(ids, partition.Partition)
				part := kmsg.NewListOffsetsResponseTopicPartition()
				part.Partition = partition.Partition
				if part.Partition == 4 {
					part.ErrorCode = 6 // NOT_LEADER_OR_FOLLOWER
				}
				response.Partitions = append(response.Partitions, part)
			}
		}
		calls = append(calls, ids)
		return []kgo.ResponseShard{{Resp: &kmsg.ListOffsetsResponse{Topics: []kmsg.ListOffsetsResponseTopic{response}}}}
	}

	start := session.probeBeforeFetch(time.Now(), first)
	require.Nil(t, session.probeDone)
	next := session.probeBeforeFetch(start, first)
	<-session.probeDone
	require.Equal(t, [][]int32{{0}}, calls)

	var allIDs []int32
	for id := int32(0); id < 100; id++ {
		allIDs = append(allIDs, id)
		if id > 0 {
			lease := assign(id)
			require.Equal(t, next, session.probeBeforeFetch(start.Add(time.Duration(id)*500*time.Millisecond), lease))
		}
	}
	require.EqualValues(t, 1, clients.opened.Load())
	// All readers that entered Fetch join the next probe, regardless of their start time.
	require.Equal(t, next.Add(sourcecheck.ProbeInterval), session.probeBeforeFetch(next, first))
	<-session.probeDone
	require.Len(t, calls, 2)
	require.ElementsMatch(t, allIDs, calls[1])
	snapshot, err := registry.Gather()
	require.NoError(t, err)
	require.Len(t, snapshot.List(), 100)
	for _, m := range snapshot.List() {
		if m.Labels()["partition"] == "4" {
			require.Zero(t, m.Value())
		} else {
			require.Positive(t, m.Value())
		}
	}
}

func TestPartitionProbesOnlyPollActiveReaders(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	var probes PartitionProbes
	assign := func(id int32) *PartitionCheck {
		lease, err := probes.Assign(sourcecheck.New(registry), ProbeConnection{}, nil, "orders", id)
		require.NoError(t, err)
		t.Cleanup(lease.Close)
		return lease
	}
	active := assign(0)
	idle := assign(1)
	assign(2) // Constructed, never entered Run.
	s := active.session
	var calls [][]int32
	s.requestSharded = func(_ context.Context, r kmsg.Request) []kgo.ResponseShard {
		var ids []int32
		for _, topic := range r.(*kmsg.ListOffsetsRequest).Topics {
			for _, part := range topic.Partitions {
				ids = append(ids, part.Partition)
			}
		}
		calls = append(calls, ids)
		return nil
	}
	start := time.Now()
	firstDue := s.probeBeforeFetch(start, active)
	require.Equal(t, firstDue, s.probeBeforeFetch(start.Add(time.Millisecond), idle))
	nextFull := s.probeBeforeFetch(firstDue, active)
	<-s.probeDone
	require.ElementsMatch(t, []int32{0, 1}, calls[0])
	// One long Fetch on the idle partition is enough for the next shared check.
	require.Equal(t, nextFull, s.probeBeforeFetch(firstDue.Add(time.Millisecond), idle))
	nextFull = s.probeBeforeFetch(nextFull, active)
	<-s.probeDone
	require.ElementsMatch(t, []int32{0, 1}, calls[1])
	// The same reader has stopped making progress. Healthy siblings cannot keep it fresh.
	s.probeBeforeFetch(nextFull, active)
	<-s.probeDone
	require.Equal(t, []int32{0}, calls[2])
	require.Len(t, calls, 3)
}

func TestPartitionProbesReassignmentAndLastRelease(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	var probes PartitionProbes
	var clients probeClientCount
	opts := []kgo.Opt{kgo.WithHooks(&clients)}
	original, err := probes.Assign(sourcecheck.New(registry), ProbeConnection{}, opts, "orders", 7)
	require.NoError(t, err)
	s := original.session
	started, reply := make(chan struct{}), make(chan struct{})
	s.requestSharded = func(ctx context.Context, _ kmsg.Request) []kgo.ResponseShard {
		close(started)
		select {
		case <-reply:
		case <-ctx.Done():
			return nil
		}
		return []kgo.ResponseShard{{Resp: &kmsg.ListOffsetsResponse{Topics: []kmsg.ListOffsetsResponseTopic{{
			Topic: "orders", Partitions: []kmsg.ListOffsetsResponseTopicPartition{{Partition: 7}},
		}}}}}
	}
	s.probeBeforeFetch(s.nextProbe, original)
	<-started
	current, err := probes.Assign(sourcecheck.New(registry), ProbeConnection{}, opts, "orders", 7)
	require.NoError(t, err)
	original.Close()
	close(reply)
	<-s.probeDone
	snapshot, err := registry.Gather()
	require.NoError(t, err)
	require.Len(t, snapshot.List(), 1)
	require.Zero(t, snapshot.List()[0].Value(), "discard reply for the replaced assignment")
	require.EqualValues(t, 0, clients.closed.Load())

	started = make(chan struct{})
	s.requestSharded = func(ctx context.Context, _ kmsg.Request) []kgo.ResponseShard {
		close(started)
		<-ctx.Done()
		return nil
	}
	s.probeBeforeFetch(s.nextProbe, current)
	<-started
	current.Close()
	require.Empty(t, probes.sessions)
	require.EqualValues(t, 1, clients.closed.Load())
	snapshot, err = registry.Gather()
	require.NoError(t, err)
	require.Empty(t, snapshot.List())
	// Reassigning after the last release creates a fresh session.
	restore, err := probes.Assign(sourcecheck.New(registry), ProbeConnection{}, opts, "orders", 7)
	require.NoError(t, err)
	require.EqualValues(t, 2, clients.opened.Load())
	original.Close()
	current.Close()
	require.EqualValues(t, 1, clients.closed.Load())
	restore.Close()
	require.EqualValues(t, 2, clients.closed.Load())
}

func TestPartitionProbesCredentialRotation(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	var probes PartitionProbes
	before := ProbeConnection{passwordHash: [32]byte{1}}
	after := ProbeConnection{passwordHash: [32]byte{2}}
	clients := map[ProbeConnection]*probeClientCount{before: {}, after: {}}
	assign := func(connection ProbeConnection, partition int32) *PartitionCheck {
		opts := []kgo.Opt{kgo.WithHooks(clients[connection])}
		check, err := probes.Assign(sourcecheck.New(registry), connection, opts, "orders", partition)
		require.NoError(t, err)
		t.Cleanup(check.Close)
		return check
	}
	original := assign(before, 0)
	other := assign(before, 1)
	fresh := assign(after, 2)
	require.Same(t, original.session, other.session)
	require.NotSame(t, original.session, fresh.session)

	// A reply for the previous credentials can arrive after the partition moves.
	current := assign(after, 0)
	require.Same(t, fresh.session, current.session)
	original.row.RecordResponse()
	original.Close()
	snapshot, err := registry.Gather()
	require.NoError(t, err)
	require.Len(t, snapshot.List(), 3)
	for _, m := range snapshot.List() {
		require.Zero(t, m.Value())
	}

	last := assign(after, 1)
	require.Same(t, fresh.session, last.session)
	require.Len(t, probes.sessions, 1)
	require.EqualValues(t, 1, clients[before].opened.Load())
	require.EqualValues(t, 1, clients[after].opened.Load())
	require.EqualValues(t, 1, clients[before].closed.Load())
	require.Zero(t, clients[after].closed.Load())
	other.Close()
	fresh.Close()
	current.Close()
	last.Close()
	require.Empty(t, probes.sessions)
	require.EqualValues(t, 1, clients[after].closed.Load())
}

func TestPartitionProbesConcurrentAssignments(t *testing.T) {
	registry := solomon.NewRegistry(nil)
	var probes PartitionProbes
	var clients probeClientCount
	opts := []kgo.Opt{kgo.WithHooks(&clients)}
	disabled, err := probes.Assign(nil, ProbeConnection{}, opts, "orders", 0)
	require.NoError(t, err)
	require.Nil(t, disabled)
	require.EqualValues(t, 0, clients.opened.Load())

	var wg sync.WaitGroup
	leases := make([]*PartitionCheck, 20)
	for i := range leases {
		wg.Go(func() {
			var err error
			leases[i], err = probes.Assign(sourcecheck.New(registry), ProbeConnection{}, opts, "orders", int32(i))
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, clients.opened.Load())
	for i, lease := range leases {
		require.NotNil(t, lease)
		require.Equal(t, strconv.Itoa(i), lease.key.Partition)
		wg.Go(lease.Close)
	}
	wg.Wait()
	require.EqualValues(t, 1, clients.closed.Load())
}
