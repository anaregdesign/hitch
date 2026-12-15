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
	q, _, term, err := src.node.source(ctx, source, topic.Keyspace, second, messaging.MaxTransferEvents)
	if err != nil || len(q.Events) != 1 {
		t.Fatalf("missing second source head: %v, %v", q, err)
	}
	in := connect.NewRequest(&cluster.RelayRequest{Target: target, Source: source, SourceTerm: term, Topic: topic, Events: q.Events, Generation: q.Generation, First: q.First})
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
	if err != nil || out.Msg.Offset != 1 || proofs.Load() != 1 {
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
	if err != nil || s.Next != 7 || len(s.Producers) != 1 || s.Producers[0].Count != 7 {
		t.Fatalf("expected one handoff covering exactly seven events: %v, %v", s, err)
	}
}
