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

func (f *producerCluster) offer(count int, keys ...[]byte) *cluster.RelayRequest {
	f.t.Helper()
	prefixes := make([]*cluster.PrefixRequest, len(keys))
	for i, key := range keys {
		prefixes[i] = &cluster.PrefixRequest{Key: key, Count: uint32(count)}
	}
	queues, term, err := f.src.node.source(f.ctx, f.source, f.topic.Keyspace, prefixes)
	if err != nil || len(queues) != len(keys) || term == 0 {
		f.t.Fatalf("source cut for %x: %v term=%d, %v", keys, queues, term, err)
	}
	in := &cluster.RelayRequest{Target: f.target, Topic: f.topic, Source: f.source, SourceTerm: term}
	for i, q := range queues {
		if len(q.GetEvents()) != count || q.Generation == 0 || q.First != 0 {
			f.t.Fatalf("unexpected head for %x: %v", keys[i], q)
		}
		in.Batches = append(in.Batches, &cluster.SourcePrefix{
			Key: keys[i], Generation: q.Generation, First: q.First, Events: q.Events,
		})
	}
	return in
}

func (f *producerCluster) receipt(batch *cluster.SourcePrefix, offset uint64) *cluster.PrefixReceipt {
	f.t.Helper()
	digest, err := messaging.PrefixDigest(batch.Events)
	if err != nil {
		f.t.Fatal(err)
	}
	return &cluster.PrefixReceipt{
		Key: batch.Key, Generation: batch.Generation, First: batch.First,
		Count: uint32(len(batch.Events)), Digest: digest, Offset: offset,
	}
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

// Lose the response for A+B after one actual quorum commit. Retry only
// B, trim every payload, reopen a replica and change both Leaders. Retry
// A with a longer queue and mix B with a new key, all before retirement.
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
	a, b, c := []byte{0x90}, []byte{0x91}, []byte{0x92}
	f.publish(a, "first")
	f.publish(b, "second")
	first := f.offer(1, a, b)
	wantA, wantB := f.receipt(first.Batches[0], 0), f.receipt(first.Batches[1], 1)
	if _, err := f.relay(first, "lose"); err == nil || !dropped.Load() {
		t.Fatalf("did not lose a committed response: %v", err)
	}
	state := f.snapshot(dst)
	if state.Next != 2 || len(state.Lanes) != 1 || state.Lanes[0].Sequence != 0 ||
		len(state.Lanes[0].Prefixes) != 2 || !proto.Equal(state.Lanes[0].Prefixes[0], wantA) ||
		!proto.Equal(state.Lanes[0].Prefixes[1], wantB) {
		t.Fatalf("expected one contiguous lane for A and B: %v", state)
	}
	if out, err := f.relay(f.offer(1, b), "manual"); err != nil || len(out.Msg.Receipts) != 1 || !proto.Equal(out.Msg.Receipts[0], wantB) {
		t.Fatalf("B could not recover its subinterval independently: %v, %v", out, err)
	}
	if !proto.Equal(state, f.snapshot(dst)) {
		t.Fatal("subset replay mutated the partition")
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
		!bytes.Equal(d.Events[0].EventId, first.Batches[0].Events[0].EventId) ||
		!bytes.Equal(d.Events[1].EventId, first.Batches[1].Events[0].EventId) {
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
		return s.Next == 2 && len(s.History) == 0 && len(s.Lanes) == 1 &&
			proto.Equal(s.Lanes[0], state.Lanes[0])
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
	longer := f.offer(2, a)
	if longer.Batches[0].Generation != wantA.Generation || longer.SourceTerm == first.SourceTerm {
		t.Fatalf("source generation or leadership mismatch: %v", longer)
	}
	if out, err := f.relay(longer, "manual"); err != nil || len(out.Msg.Receipts) != 1 || !proto.Equal(out.Msg.Receipts[0], wantA) {
		t.Fatalf("retry did not recover exactly the first interval: %v, %v", out, err)
	}
	if !persisted() {
		t.Fatal("replay changed the trimmed partition")
	}
	f.publish(c, "independent")
	mixed := f.offer(1, b, c)
	wantC := f.receipt(mixed.Batches[1], 2)
	out, err := f.relay(mixed, "manual")
	if err != nil || len(out.Msg.Receipts) != 2 {
		t.Fatalf("mixed replay and fresh transfer: %v, %v", out, err)
	}
	r0, r1 := out.Msg.Receipts[0], out.Msg.Receipts[1]
	if bytes.Equal(r0.Key, c) {
		r0, r1 = r1, r0
	}
	if !proto.Equal(r0, wantB) || !proto.Equal(r1, wantC) {
		t.Fatalf("wrong intervals in mixed reply: %v", out.Msg)
	}
	after := f.snapshot(f.dst)
	if after.Next != 3 || len(after.Lanes) != 2 || !proto.Equal(after.Lanes[0], state.Lanes[0]) ||
		after.Lanes[1].Slot == after.Lanes[0].Slot || after.Lanes[1].Sequence != 2 ||
		len(after.Lanes[1].Prefixes) != 1 || !proto.Equal(after.Lanes[1].Prefixes[0], wantC) {
		t.Fatalf("only C should have advanced the partition: %v", after)
	}
	resume.Store(true)
	f.waitRetired(a)
	f.waitRetired(b)
	f.waitRetired(c)
	final := f.snapshot(f.dst)
	if final.Next != 4 || len(final.History) != 2 || final.History[0].Offset != 2 || final.History[1].Offset != 3 ||
		!bytes.Equal(final.History[0].EventId, mixed.Batches[1].Events[0].EventId) ||
		!bytes.Equal(final.History[1].EventId, longer.Batches[0].Events[1].EventId) {
		t.Fatalf("missing suffix or duplicate after recovery: %v", final)
	}
	// An identical payload after drain is a new admission at position
	// zero. Its generation must exceed the prior one, even after restart.
	f.publish(a, "first")
	f.waitRetired(a)
	fresh := f.snapshot(f.dst)
	if fresh.Next != 5 || len(fresh.History) != 3 || len(fresh.Lanes) == 0 ||
		bytes.Equal(fresh.History[2].EventId, first.Batches[0].Events[0].EventId) {
		t.Fatalf("new generation mistaken for old replay: %v", fresh)
	}
	last := fresh.Lanes[len(fresh.Lanes)-1]
	if last.Sequence != 4 || len(last.Prefixes) != 1 || !bytes.Equal(last.Prefixes[0].Key, a) ||
		last.Prefixes[0].Generation <= wantA.Generation || last.Prefixes[0].First != 0 ||
		last.Prefixes[0].Offset != 4 || last.Prefixes[0].Count != 1 {
		t.Fatalf("new generation started at wrong position: %v", last)
	}
}

// Hold one successful VerifySource reply after the quorum read but
// before destination admission. Background Relay is controlled separately.
type producerProofPause struct {
	*producerCluster
	background, armed atomic.Bool
	verified          chan struct{}
	release           context.CancelFunc
}

func openPausedProducerCluster(t *testing.T) *producerProofPause {
	t.Helper()
	hold, release := context.WithCancel(t.Context())
	f := &producerProofPause{verified: make(chan struct{}), release: release}
	f.producerCluster = openProducerCluster(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case clusterv1connect.MessagingServiceRelayProcedure:
				if !f.background.Load() && r.Header.Get("Test-Relay") == "" {
					http.Error(w, "background retry paused", http.StatusServiceUnavailable)
					return
				}
			case clusterv1connect.MessagingServiceVerifySourceProcedure:
				if f.armed.CompareAndSwap(true, false) {
					reply := httptest.NewRecorder()
					next.ServeHTTP(reply, r)
					if reply.Code == http.StatusOK {
						close(f.verified)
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
	})
	t.Cleanup(release)
	return f
}

func (f *producerProofPause) delay(offer *cluster.RelayRequest) func() error {
	f.t.Helper()
	f.armed.Store(true)
	done := make(chan error, 1)
	go func() {
		_, err := f.relay(offer, "manual")
		done <- err
	}()
	select {
	case <-f.verified:
	case err := <-done:
		f.t.Fatalf("first request returned before delayed proof: %v", err)
	case <-f.ctx.Done():
		f.t.Fatal("missing source verification")
	}
	return func() error {
		f.release()
		return <-done
	}
}

// If A was absent at sampling, collecting its new lane raises the
// watermark above the sampled tail. If A was already present, the
// watermark only reaches that tail and the sampled receipt itself
// must fence the retry.
func TestRelayProducerReclamationFencesDelayedProof(t *testing.T) {
	t.Run("absent", func(t *testing.T) { delayedProducerProof(t, false) })
	t.Run("present", func(t *testing.T) { delayedProducerProof(t, true) })
}

func delayedProducerProof(t *testing.T, present bool) {
	t.Helper()
	f := openPausedProducerCluster(t)
	a := []byte{0x90}
	f.publish(a, "first")
	offer := f.offer(1, a)
	if present {
		if out, err := f.relay(offer, "manual"); err != nil || len(out.Msg.Receipts) != 1 ||
			!proto.Equal(out.Msg.Receipts[0], f.receipt(offer.Batches[0], 0)) {
			t.Fatalf("missing initial receipt: %v, %v", out, err)
		}
	}
	resume := f.delay(offer)
	f.background.Store(true)
	f.waitRetired(a)
	prior := f.snapshot(f.dst)
	if prior.Next != 1 || prior.ReclaimedAt != 0 || len(prior.Lanes) != 1 || prior.Lanes[0].Sequence != 0 {
		t.Fatalf("expected a single append before collection: %v", prior)
	}
	// The same owner can prove A is retired when offering B. Reuse A's
	// slot with a distinct sequence and leave capacity for a stale append.
	b := []byte{0x91}
	f.publish(b, "replacement")
	f.waitRetired(b)
	before := f.snapshot(f.dst)
	if before.Next != 2 || before.ReclaimedAt != 1 || len(before.Lanes) != 1 ||
		before.Lanes[0].Slot != prior.Lanes[0].Slot || before.Lanes[0].Sequence != 1 ||
		len(before.Lanes[0].Prefixes) != 1 || !bytes.Equal(before.Lanes[0].Prefixes[0].Key, b) {
		t.Fatalf("expected slot reuse at old exclusive end: %v", before)
	}
	if err := resume(); connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "reclaimed") {
		t.Fatalf("stale verification not fenced: %v", err)
	}
	if after := f.snapshot(f.dst); !proto.Equal(before, after) {
		t.Fatalf("stale verification mutated partition, next=%d", after.Next)
	}
}

// C's source proof can retire the lane that held A. While that proof is
// in flight, B reuses A's slot. An exact slot+sequence comparison keeps
// B replayable without forcing C to repeat an unrelated quorum read.
func TestRelayProducerStaleCollection(t *testing.T) {
	f := openPausedProducerCluster(t)
	a, b, c := []byte{0x90}, []byte{0x91}, []byte{0x92}
	f.background.Store(true)
	f.publish(a, "retired")
	f.waitRetired(a)
	f.background.Store(false)
	prior := f.snapshot(f.dst)
	if prior.Next != 1 || len(prior.Lanes) != 1 {
		t.Fatalf("missing initial lane: %v", prior)
	}
	f.publish(c, "delayed")
	delayed := f.offer(1, c)
	resume := f.delay(delayed)
	f.publish(b, "replacement")
	replacement := f.offer(1, b)
	wantB := f.receipt(replacement.Batches[0], 1)
	if out, err := f.relay(replacement, "manual"); err != nil || len(out.Msg.Receipts) != 1 ||
		!proto.Equal(out.Msg.Receipts[0], wantB) {
		t.Fatalf("failed to collect retired A and append B: %v, %v", out, err)
	}
	before := f.snapshot(f.dst)
	if before.Next != 2 || before.ReclaimedAt != 1 || len(before.Lanes) != 1 ||
		before.Lanes[0].Slot != prior.Lanes[0].Slot || before.Lanes[0].Sequence != 1 {
		t.Fatalf("expected B to occupy A's slot: %v", before)
	}
	if err := resume(); err != nil {
		t.Fatalf("unrelated collection fenced C: %v", err)
	}
	after := f.snapshot(f.dst)
	if after.Next != 3 || after.ReclaimedAt != 1 || len(after.Lanes) != 2 ||
		!proto.Equal(after.Lanes[0], before.Lanes[0]) || after.Lanes[1].Sequence != 2 ||
		len(after.Lanes[1].Prefixes) != 1 || !proto.Equal(after.Lanes[1].Prefixes[0], f.receipt(delayed.Batches[0], 2)) {
		t.Fatalf("delayed C did not preserve B: %v", after)
	}
	if out, err := f.relay(replacement, "manual"); err != nil || len(out.Msg.Receipts) != 1 ||
		!proto.Equal(out.Msg.Receipts[0], wantB) || !proto.Equal(after, f.snapshot(f.dst)) {
		t.Fatalf("B changed on retry: %v, %v", out, err)
	}
}
