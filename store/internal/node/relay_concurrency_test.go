package node

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func TestRelayVerificationAllowsConcurrentAck(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationClusterWithStores(t, "off", true, "default:80", 3)
	policy, err := messaging.Parse(`[{"keyspace":"default","id":"events","partitions":1,"publishers":["test-coordinator"],"groups":{"workers":["test-coordinator"]},"retention_bytes":8192,"retain_until_ack":true}]`)
	if err != nil {
		t.Fatal(err)
	}
	// The first head and its receipt are local to shard 2. Shard 3's
	// handoff requires a remote proof. Hold the actual quorum-confirmed
	// reply so the ACK changes the partition after the proof was read.
	var armed atomic.Bool
	var proofs atomic.Int32
	verified := make(chan struct{})
	hold, release := context.WithCancel(f.ctx)
	defer release()
	wrap := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if armed.Load() {
				switch r.URL.Path {
				case clusterv1connect.MessagingServiceRelayProcedure:
					// Drive one authenticated attempt explicitly, independent
					// of the background sender's short route-hint deadline.
					if r.Header.Get("Test-Relay") == "" {
						http.Error(w, "background relay paused", http.StatusServiceUnavailable)
						return
					}
				case clusterv1connect.MessagingServiceVerifySourceProcedure:
					reply := httptest.NewRecorder()
					next.ServeHTTP(reply, r)
					if reply.Code == http.StatusOK && proofs.Add(1) == 1 {
						close(verified)
						select {
						case <-hold.Done():
						case <-r.Context().Done():
							return
						}
					}
					for k, v := range reply.Header() {
						w.Header()[k] = v
					}
					w.WriteHeader(reply.Code)
					_, _ = w.Write(reply.Body.Bytes())
					return
				}
			}
			next.ServeHTTP(w, r)
		})
	}
	for _, p := range f.stores[1:] {
		p.cfg.Messaging = policy
		f.startWith(p.ID, nil, wrap)
	}
	dst, src := f.leader(2), f.leader(3)
	if src == dst {
		next := src.ID%3 + 1
		if err := src.node.localReplica(3).raft.TransferLeader(f.ctx, next); err != nil {
			t.Fatal(err)
		}
		src = f.stores[next]
		f.wait("separate source and destination leaders", func() bool {
			return src.node.localReplica(3).raft.IsLeader()
		})
	}
	topic := &cluster.TopicPartition{Keyspace: "default", TopicId: "events"}
	source := src.node.localReplica(3).shardState.Target()
	target := dst.node.localReplica(2).shardState.Target()
	publish := func(route *cluster.ShardTarget, key []byte) {
		r := f.onePhase(route, key, key)
		r.Request.Publications = []*kv.Publication{{TopicId: topic.TopicId, Key: key}}
		f.apply(route.ShardId, r)
	}
	retired := func(owner *qualificationStore, route *cluster.ShardTarget, key []byte) {
		f.wait("durable source retirement", func() bool {
			q, _, err := owner.node.localReplica(route.ShardId).shardState.QueueSnapshot(f.ctx, route, topic.Keyspace, key)
			return err == nil && len(q.Events) == 0
		})
	}
	first, second := []byte{0x10}, []byte{0x90}
	publish(target, first)
	retired(dst, target, first)
	ctx, cancel := context.WithTimeout(f.ctx, 15*time.Second)
	defer cancel()
	client := clusterv1connect.NewMessagingServiceClient(f.client(dst, f.writer), dst.origin)
	sub := &cluster.SubscribeRequest{Target: target, Topic: topic, Group: "workers", Consumer: "worker", MaxEvents: 2, MaxBytes: 4096}
	stream, err := client.Subscribe(ctx, connect.NewRequest(sub))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	receive := func(offset uint64, key []byte) *cluster.SubscribeResponse {
		t.Helper()
		if !stream.Receive() {
			t.Fatalf("receive offset %d: %v", offset, stream.Err())
		}
		d := stream.Msg()
		if d.NextOffset != offset || d.OldestOffset != offset || d.EndOffset != offset+1 ||
			len(d.Events) != 1 || !bytes.Equal(d.Events[0].Publication.Key, key) {
			t.Fatalf("lost cursor or duplicated append at %d: %v", offset, d)
		}
		return d
	}
	ack := func(d *cluster.SubscribeResponse) {
		t.Helper()
		res, err := client.Ack(ctx, connect.NewRequest(&cluster.AckRequest{Target: target, Topic: topic, Group: sub.Group, Consumer: sub.Consumer, AckToken: d.AckToken}))
		if err != nil || res.Msg.NextOffset != d.NextOffset+1 {
			t.Fatalf("ACK at %d: %v, %v", d.NextOffset, res, err)
		}
	}
	d := receive(0, first)
	armed.Store(true)
	publish(source, second)
	qs, term, err := src.node.source(ctx, source, topic.Keyspace, []*cluster.PrefixRequest{{Key: second, Count: messaging.MaxTransferEvents}})
	if err != nil || len(qs) != 1 || len(qs[0].Events) != 1 {
		t.Fatalf("missing second source head: %v, %v", qs, err)
	}
	in := connect.NewRequest(&cluster.RelayRequest{Target: target, Source: source, SourceTerm: term, Topic: topic, Batches: []*cluster.SourcePrefix{{Key: second, Events: qs[0].Events, Generation: qs[0].Generation, First: qs[0].First}}})
	in.Header().Set("Test-Relay", "manual")
	done := make(chan struct{})
	var out *connect.Response[cluster.RelayResponse]
	go func() {
		defer close(done)
		out, err = src.node.storePeer(dst.ID).messaging.Relay(ctx, in)
	}()
	select {
	case <-verified:
	case <-done:
		t.Fatalf("Relay returned before remote verification: %v, %v", out, err)
	case <-ctx.Done():
		t.Fatal("remote verification never started")
	}
	ack(d)
	release()
	<-done
	if err != nil || len(out.Msg.Receipts) != 1 || out.Msg.Receipts[0].Offset != 1 || proofs.Load() != 1 {
		t.Fatalf("ACK invalidated the handoff: %v, %v, proofs=%d", out, err, proofs.Load())
	}
	// The sender did not observe the manual receipt. Retrying the exact
	// head must retire it without appending a second copy.
	armed.Store(false)
	retired(src, source, second)
	ack(receive(1, second))
}

// A whole page of keys aimed at a stalled partition must not occupy every
// transfer slot. Both destinations are on shard 2, both sources on shard 3.
func TestRelaySkipsStalledPartitionAcrossPages(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationClusterWithStores(t, "off", true, "default:80", 3)
	policy, err := messaging.Parse(`[
		{"keyspace":"default","id":"slow","partitions":1,"publishers":["test-coordinator"],"groups":{"workers":["test-coordinator"]},"retention_bytes":65536,"retain_until_ack":true},
		{"keyspace":"default","id":"fast","partitions":1,"publishers":["test-coordinator"],"groups":{"workers":["test-coordinator"]},"retention_bytes":65536,"retain_until_ack":true}]`)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range f.stores[1:] {
		p.cfg.Messaging = policy
		f.start(p.ID)
	}
	dst, src := f.leader(2), f.leader(3)
	gate := dst.node.messages.gate(policy.Topic("default", "slow"), 0)
	gate <- struct{}{}
	defer func() { <-gate }()
	target := src.node.localReplica(3).shardState.Target()
	slow := []byte{0x80}
	req := f.onePhase(target, slow, slow)
	for i := range 34 {
		key := []byte{0x80 + byte(i)}
		if i > 0 {
			req.Request.Mutations = append(req.Request.Mutations, &kv.Mutation{Key: key, Operation: &kv.Mutation_PutValue{PutValue: key}})
		}
		req.Request.Publications = append(req.Request.Publications, &kv.Publication{TopicId: "slow", Key: key, Payload: key})
	}
	fast := []byte{0xfe}
	req.Request.Mutations = append(req.Request.Mutations, &kv.Mutation{Key: fast, Operation: &kv.Mutation_PutValue{PutValue: fast}})
	for i := range 7 {
		req.Request.Publications = append(req.Request.Publications, &kv.Publication{TopicId: "fast", Key: fast, Payload: []byte{byte(i)}})
	}
	f.apply(3, req)
	source := src.node.localReplica(3).shardState
	f.wait("independent transfer and grouped retirement while another destination is blocked", func() bool {
		q, _, err := source.QueueSnapshot(f.ctx, target, "default", fast)
		return err == nil && len(q.Events) == 0 && src.node.relayHandoffs.Load() == 7
	})
	q, _, err := source.QueueSnapshot(f.ctx, target, "default", slow)
	if err != nil || len(q.Events) != 1 {
		t.Fatalf("blocked source was retired: %v %v", q, err)
	}
	part := policy.Topic("default", "fast").Route(fast)
	dest := dst.node.localReplica(2).shardState
	s, err := dest.MessageReceipt(f.ctx, dest.Target(), "default", contract.TopicAnchor(part))
	if err != nil || s.Next != 7 || len(s.Lanes) != 1 || len(s.Lanes[0].Prefixes) != 1 || s.Lanes[0].Prefixes[0].Count != 7 {
		t.Fatalf("expected one handoff covering exactly seven events: %v, %v", s, err)
	}
}

// Hold the first committed response while two ready keys on the same
// Shard and destination complete one grouped transfer.
func TestRelayPipelinesReadyKeysOnOnePartition(t *testing.T) {
	var held atomic.Pointer[[]byte]
	ready := make(chan struct{})
	release := make(chan struct{})
	wrap := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != clusterv1connect.MessagingServiceRelayProcedure {
				next.ServeHTTP(w, r)
				return
			}
			reply := httptest.NewRecorder()
			next.ServeHTTP(reply, r)
			body := reply.Body.Bytes()
			if reply.Code == http.StatusOK && held.CompareAndSwap(nil, &body) {
				close(ready)
			}
			// A short route deadline can cause another identical reply.
			if first := held.Load(); first != nil && bytes.Equal(body, *first) {
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
			}
			for k, v := range reply.Header() {
				w.Header()[k] = v
			}
			w.WriteHeader(reply.Code)
			_, _ = w.Write(reply.Body.Bytes())
		})
	}
	f := openProducerCluster(t, wrap)
	defer close(release)
	a, b, c := []byte{0x90}, []byte{0x91}, []byte{0x92}
	f.publish(a, "first")
	select {
	case <-ready:
	case <-f.ctx.Done():
		t.Fatal("missing first append")
	}
	req := f.onePhase(f.source, b, b)
	req.Request.Mutations = append(req.Request.Mutations, &kv.Mutation{Key: c, Operation: &kv.Mutation_PutValue{PutValue: c}})
	for _, key := range [][]byte{b, c} {
		req.Request.Publications = append(req.Request.Publications, &kv.Publication{TopicId: f.topic.TopicId, Key: key})
	}
	f.apply(3, req)
	f.waitRetired(b)
	f.waitRetired(c)
	state := f.snapshot(f.dst)
	if state.Next != 3 || len(state.Lanes) != 2 || state.Lanes[1].Sequence != 1 || len(state.Lanes[1].Prefixes) != 2 {
		t.Fatalf("expected one pending receipt and one two-key interval: %v", state)
	}
	if q, _, err := f.src.node.localReplica(3).shardState.QueueSnapshot(f.ctx, f.source, f.topic.Keyspace, a); err != nil || len(q.Events) != 1 {
		t.Fatalf("first retirement raced the held response: %v %v", q, err)
	}
}

// Two maximal prefixes leave no space for a later replay in their
// source read. Advancing to the last dispatch of a wrapped pass could
// cycle between A and B forever, while only C+D+E can free the table.
func TestRelayRotatesPastFullOffersAtCapacity(t *testing.T) {
	var resume atomic.Bool
	f := openProducerCluster(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == clusterv1connect.MessagingServiceRelayProcedure && r.Header.Get("Test-Relay") == "" && !resume.Load() {
				http.Error(w, "pause background offers", http.StatusServiceUnavailable)
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	a, b := []byte{0x81}, []byte{0x82}
	pinned := [][]byte{bytes.Repeat([]byte{0x83}, 16384), bytes.Repeat([]byte{0x84}, 16384), bytes.Repeat([]byte{0x85}, 16384-32-3*96)}
	for _, key := range pinned {
		f.publish(key, "pinned")
	}
	if out, err := f.relay(f.offer(1, pinned...), "manual"); err != nil || len(out.Msg.Receipts) != 3 {
		t.Fatalf("pin table: %v", err)
	}
	for _, key := range [][]byte{a, b} {
		req := f.onePhase(f.source, key, key)
		for range messaging.MaxTransferEvents {
			req.Request.Publications = append(req.Request.Publications, &kv.Publication{TopicId: f.topic.TopicId, Key: key})
		}
		f.apply(3, req)
	}
	p := relayPool{keys: make(map[string]bool), busy: make(map[partitionKey]int), done: make(chan relayJob, relaySlots)}
	cursor := mvcc.PhysicalPosition(f.topic.Keyspace, a)
	for _, want := range [][]byte{b, pinned[0]} {
		next, _, err := p.scan(f.src.node, f.src.node.localReplica(3), f.source, cursor)
		for p.running > 0 {
			p.finish(<-p.done)
		}
		if err != nil || !bytes.Equal(next, mvcc.PhysicalPosition(f.topic.Keyspace, want)) {
			t.Fatalf("wrapped scan skipped %x: %x, %v", want[0], next, err)
		}
		cursor = next
	}
	resume.Store(true)
	for _, key := range pinned {
		f.waitRetired(key)
	}
	f.waitRetired(a)
	f.waitRetired(b)
	if s := f.snapshot(f.dst); s.Next != 3+2*messaging.MaxTransferEvents {
		t.Fatalf("wrong end after recovery: %d", s.Next)
	}
}
