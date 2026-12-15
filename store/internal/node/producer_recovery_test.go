package node

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"google.golang.org/protobuf/proto"
)

type producerCluster struct {
	*qualificationCluster
	src, dst       *qualificationStore
	topic          *cluster.TopicPartition
	target, source *cluster.ShardTarget
}

func openProducerCluster(t *testing.T, wrap func(http.Handler) http.Handler) *producerCluster {
	t.Helper()
	ensureTestPKI(t)
	f := newQualificationClusterWithStores(t, "off", true, "default:80", 3)
	policy, err := messaging.Parse(`[{"keyspace":"default","id":"events","partitions":1,"publishers":["test-coordinator"],"groups":{"readers":["test-coordinator"]},"retention_bytes":131072,"retain_until_ack":true}]`)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range f.stores[1:] {
		p.cfg.Messaging = policy
		f.startWith(p.ID, nil, wrap)
	}
	dst, src := f.leader(2), f.leader(3)
	if src == dst {
		src = f.stores[src.ID%3+1]
		moveProducerLeader(f, 3, src)
	}
	topic := &cluster.TopicPartition{Keyspace: "default", TopicId: "events"}
	target := dst.node.localReplica(2).shardState.Target()
	source := src.node.localReplica(3).shardState.Target()
	return &producerCluster{f, src, dst, topic, target, source}
}

func moveProducerLeader(f *qualificationCluster, shard uint64, next *qualificationStore) {
	t := f.t
	t.Helper()
	owner := f.leader(shard)
	if err := owner.node.localReplica(shard).raft.TransferLeader(f.ctx, next.ID); err != nil {
		t.Fatal(err)
	}
	f.wait("Raft leadership transfer", func() bool {
		return next.node.localReplica(shard).raft.IsLeader() && !owner.node.localReplica(shard).raft.IsLeader()
	})
}

func (f *producerCluster) publish(key []byte, body string) {
	t := f.t
	t.Helper()
	r := f.onePhase(f.source, key, []byte(body))
	r.Request.Publications = []*kv.Publication{{TopicId: f.topic.TopicId, Key: key, Payload: []byte(body)}}
	f.apply(3, r)
}

func (f *producerCluster) offer(key []byte, count int) *cluster.RelayRequest {
	f.t.Helper()
	q, _, term, err := f.src.node.source(f.ctx, f.source, f.topic.Keyspace, key, messaging.MaxTransferEvents)
	if err != nil || len(q.Events) != count || q.Generation == 0 || q.First != 0 {
		f.t.Fatalf("unexpected head for %x: %v, %v", key, q, err)
	}
	return &cluster.RelayRequest{Target: f.target, Topic: f.topic, Source: f.source, SourceTerm: term,
		Generation: q.Generation, First: q.First, Events: q.Events}
}

func (f *producerCluster) waitRetired(key []byte) {
	f.t.Helper()
	f.wait("background Relay and retirement", func() bool {
		q, _, err := f.src.node.localReplica(3).shardState.QueueSnapshot(f.ctx, f.source, f.topic.Keyspace, key)
		return err == nil && len(q.Events) == 0
	})
}

func (f *producerCluster) relay(in *cluster.RelayRequest, mode string) (*connect.Response[cluster.RelayResponse], error) {
	req := connect.NewRequest(in)
	req.Header().Set("Test-Relay", mode)
	return f.src.node.storePeer(f.dst.ID).messaging.Relay(f.ctx, req)
}

func (f *producerCluster) snapshot(p *qualificationStore) *cluster.TopicPartitionState {
	t := f.t
	target, topic := f.target, f.topic
	t.Helper()
	raw, _, err := p.node.localReplica(2).shardState.MessageSnapshot(f.ctx, target, topic.Keyspace, contract.TopicAnchor(topic), true)
	s := new(cluster.TopicPartitionState)
	if err == nil {
		err = proto.Unmarshal(raw, s)
	}
	if err != nil {
		t.Fatalf("partition snapshot: %v", err)
	}
	return s
}

// Lose A's successful response between the actual quorum commit and the
// caller. B must progress on the same partition before A can retire. Then
// trim every payload, reopen a replica and change both Leaders before retry.
func TestRelayProducerRecovery(t *testing.T) {
	var dropped, resume atomic.Bool
	wrap := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == clusterv1connect.MessagingServiceRelayProcedure {
				switch r.Header.Get("Test-Relay") {
				case "lose":
					reply := httptest.NewRecorder()
					next.ServeHTTP(reply, r)
					dropped.Store(reply.Code == http.StatusOK)
					panic(http.ErrAbortHandler)
				case "":
					if !resume.Load() {
						http.Error(w, "background retry paused", http.StatusServiceUnavailable)
						return
					}
				}
			}
			next.ServeHTTP(w, r)
		})
	}

	f := openProducerCluster(t, wrap)
	topic, target, dst := f.topic, f.target, f.dst
	standby := f.stores[(1+2+3)-f.src.ID-dst.ID]
	a, b := []byte{0x90}, []byte{0x91}
	f.publish(a, "first")
	first := f.offer(a, 1)
	if _, err := f.relay(first, "lose"); err == nil || !dropped.Load() {
		t.Fatalf("did not lose a committed response: %v", err)
	}
	f.publish(b, "second")
	second := f.offer(b, 1)
	if out, err := f.relay(second, "manual"); err != nil || out.Msg.Offset != 1 || out.Msg.Count != 1 {
		t.Fatalf("pending A blocked B or changed its interval: %v, %v", out, err)
	}
	// ACK both messages while neither source prefix has retired.
	ctx, cancel := context.WithTimeout(f.ctx, 10*time.Second)
	defer cancel()
	client := clusterv1connect.NewMessagingServiceClient(f.client(dst, f.writer), dst.origin)
	sub := &cluster.SubscribeRequest{Target: target, Topic: topic, Group: "readers", Consumer: "worker", MaxEvents: 2, MaxBytes: 4096}
	stream, err := client.Subscribe(ctx, connect.NewRequest(sub))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if !stream.Receive() {
		t.Fatalf("missing committed messages: %v", stream.Err())
	}
	d := stream.Msg()
	if len(d.Events) != 2 || d.NextOffset != 0 || d.EndOffset != 2 ||
		!bytes.Equal(d.Events[0].EventId, first.Events[0].EventId) || !bytes.Equal(d.Events[1].EventId, second.Events[0].EventId) {
		t.Fatalf("unexpected pre-trim history: %v", d)
	}
	ack, err := client.Ack(ctx, connect.NewRequest(&cluster.AckRequest{
		Target: target, Topic: topic, Group: sub.Group, Consumer: sub.Consumer, AckToken: d.AckToken}))
	if err != nil || ack.Msg.NextOffset != 2 {
		t.Fatalf("trim: %v, %v", ack, err)
	}
	cancel()
	f.publish(a, "third")
	persisted := func() bool {
		s := f.snapshot(standby)
		return s.Next == 2 && len(s.History) == 0 && len(s.Producers) == 2 &&
			bytes.Equal(s.Producers[0].Key, a) && bytes.Equal(s.Producers[1].Key, b)
	}
	f.wait("both receipts and complete trim on standby", persisted)
	f.stop(standby)
	f.startWith(standby.ID, nil, wrap)
	moveProducerLeader(f.qualificationCluster, 2, standby)
	moveProducerLeader(f.qualificationCluster, 3, dst)
	f.src, f.dst = dst, standby
	if !persisted() {
		t.Fatal("reopening the destination lost a trimmed producer receipt")
	}
	if _, err := f.relay(first, "manual"); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("previous source term authorized a retry: %v", err)
	}
	longer := f.offer(a, 2)
	if longer.Generation != first.Generation || longer.SourceTerm == first.SourceTerm {
		t.Fatalf("source generation or leadership mismatch: %v", longer)
	}
	if out, err := f.relay(longer, "manual"); err != nil || out.Msg.Offset != 0 || out.Msg.Count != 1 {
		t.Fatalf("retry did not recover exactly the first interval: %v, %v", out, err)
	}
	if !persisted() {
		t.Fatal("replay changed the trimmed partition")
	}
	resume.Store(true)
	f.waitRetired(a)
	f.waitRetired(b)
	final := f.snapshot(f.dst)
	if final.Next != 3 || len(final.History) != 1 || final.History[0].Offset != 2 ||
		!bytes.Equal(final.History[0].EventId, longer.Events[1].EventId) {
		t.Fatalf("missing suffix or duplicate after recovery: %v", final)
	}
	// An identical payload after drain is a new admission at position
	// zero. Its generation must exceed the prior one, even after restart.
	f.publish(a, "first")
	f.waitRetired(a)
	fresh := f.snapshot(f.dst)
	if fresh.Next != 4 || len(fresh.History) != 2 || len(fresh.Producers) != 2 ||
		fresh.Producers[1].Generation <= first.Generation || fresh.Producers[1].First != 0 ||
		fresh.Producers[1].Offset != 3 || bytes.Equal(fresh.History[1].EventId, first.Events[0].EventId) {
		t.Fatalf("new generation mistaken for old replay: %v", fresh)
	}
}

// The same never-seen slot is absent before a verification and after an
// intervening append, retirement and reclamation. The old quorum reply
// cannot authorize a second append even though the key fits again.
func TestRelayProducerReclamationFencesDelayedProof(t *testing.T) {
	var paused atomic.Bool
	verified := make(chan struct{})
	hold, release := context.WithCancel(t.Context())
	defer release()
	wrap := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case clusterv1connect.MessagingServiceRelayProcedure:
				if !paused.Load() && r.Header.Get("Test-Relay") == "" {
					http.Error(w, "manual offer must verify first", http.StatusServiceUnavailable)
					return
				}
			case clusterv1connect.MessagingServiceVerifySourceProcedure:
				if !paused.Load() {
					reply := httptest.NewRecorder()
					next.ServeHTTP(reply, r)
					if reply.Code == http.StatusOK {
						paused.Store(true)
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
	f := openProducerCluster(t, wrap)
	a := []byte{0x90}
	f.publish(a, "first")
	offer := f.offer(a, 1)
	done := make(chan error, 1)
	go func() {
		_, err := f.relay(offer, "manual")
		done <- err
	}()
	select {
	case <-verified:
	case err := <-done:
		t.Fatalf("first request returned before delayed proof: %v", err)
	case <-f.ctx.Done():
		t.Fatal("missing source verification")
	}
	f.waitRetired(a)
	// Four quarter-budget keys plus framing force collection of A
	// and one large key. That leaves room to erroneously re-admit A.
	for i := range 4 {
		key := bytes.Repeat([]byte{0xa0 + byte(i)}, messaging.MaxProducerBytes/4)
		f.publish(key, "pressure")
		f.waitRetired(key)
	}
	before := f.snapshot(f.dst)
	if before.Next != 5 || before.ReclaimedAt != 5 || len(before.Producers) != 3 {
		t.Fatalf("unexpected eviction state: next=%d fence=%d producers=%d", before.Next, before.ReclaimedAt, len(before.Producers))
	}
	for _, p := range before.Producers {
		if bytes.Equal(p.Key, a) {
			t.Fatal("the first record was not evicted")
		}
	}
	release()
	if err := <-done; connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "reclaimed") {
		t.Fatalf("stale verification not fenced: %v", err)
	}
	if after := f.snapshot(f.dst); !proto.Equal(before, after) {
		t.Fatalf("stale verification mutated partition, next=%d", after.Next)
	}
}
