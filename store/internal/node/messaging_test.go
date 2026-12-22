package node

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func TestMessagingSignalsAreBoundedAndWakeEverySubscriber(t *testing.T) {
	var m messageSignals
	m.init()
	policy := &messaging.Topic{ID: "first", Partitions: 2}
	gate := m.gate(policy, 0)
	if cap(gate) != 1 ||
		m.gate(policy, 0) != gate || m.gate(policy, 1) == gate ||
		m.gate(&messaging.Topic{ID: "second", Partitions: 2}, 0) == gate {
		t.Fatal("the gate must serialize only the same partition of the same topic")
	}
	topic := &cluster.TopicPartition{Keyspace: "default", TopicId: "events"}
	newWaiter := func(shard uint64, part *cluster.TopicPartition) (*subscriptionWaiter, context.Context) {
		ctx, cancel := context.WithCancelCause(t.Context())
		t.Cleanup(func() { cancel(nil) })
		w := &subscriptionWaiter{shard: shard, topic: part, wake: make(chan struct{}, 1), lost: cancel}
		if !m.register(w) {
			t.Fatal("premature stream rejection")
		}
		return w, ctx
	}
	a, ctxA := newWaiter(2, topic)
	b, ctxB := newWaiter(2, topic)
	c, ctxC := newWaiter(3, &cluster.TopicPartition{Keyspace: "default", TopicId: "events", Partition: 1})
	for range 3 {
		m.applied(nil)
		m.applied(&cluster.TopicPartitionState{Topic: topic})
	}
	if len(m.relay) != 1 || len(a.wake) != 1 || len(b.wake) != 1 || len(c.wake) != 0 {
		t.Fatal("wakeups were lost, duplicated or sent to the wrong partition")
	}
	m.leadershipChanged(2)
	if !errors.Is(context.Cause(ctxA), errSubscriptionLeader) || !errors.Is(context.Cause(ctxB), errSubscriptionLeader) || ctxC.Err() != nil {
		t.Fatal("leadership change failed to fence exactly the affected streams")
	}
	for range m.budget.limit.Streams - 3 {
		newWaiter(3, topic)
	}
	if m.register(&subscriptionWaiter{}) {
		t.Fatal("subscription limit exceeded")
	}
	m.remove(a)
	newWaiter(3, topic)
}

func TestMessagingSignalsOnlyWakeAffectedGroups(t *testing.T) {
	var m messageSignals
	m.init()
	topic := &cluster.TopicPartition{Keyspace: "default", TopicId: "events"}
	workers := &cluster.GroupPosition{Group: "workers", Epoch: 1, LeaseUntilMillis: 100, Ranges: []*cluster.DeliveryRange{{End: 1}}}
	audit := &cluster.GroupPosition{Group: "audit", Epoch: 1, LeaseUntilMillis: 100, Next: 1}
	state := &cluster.TopicPartitionState{Topic: topic, NowMillis: 1, Next: 1,
		History: []*cluster.TopicEvent{{Offset: 0}}, Groups: []*cluster.GroupPosition{workers, audit}}
	subscribe := func(g *cluster.GroupPosition) *subscriptionWaiter {
		w := &subscriptionWaiter{topic: topic, group: g.Group, wake: make(chan struct{}, 1)}
		if !m.register(w) {
			t.Fatal("subscription rejected")
		}
		m.arm(w, g, state.Next, len(g.Ranges) == 0, messaging.ReplayWatch{})
		return w
	}
	held, idle := subscribe(workers), subscribe(audit)
	check := func(change string, wantHeld, wantIdle bool) {
		t.Helper()
		m.applied(state)
		gotHeld, gotIdle := len(held.wake) != 0, len(idle.wake) != 0
		if gotHeld != wantHeld || gotIdle != wantIdle {
			t.Fatalf("%s woke workers=%t audit=%t, want %t %t", change, gotHeld, gotIdle, wantHeld, wantIdle)
		}
		if gotHeld {
			<-held.wake
		}
		if gotIdle {
			<-idle.wake
		}
	}
	check("own assignment", false, false)
	audit.LeaseUntilMillis++
	check("sibling stream renewed its assignment", false, true)
	m.arm(idle, audit, state.Next, len(audit.Ranges) == 0, messaging.ReplayWatch{})
	check("own renewal", false, false)
	state.Next++
	state.History = append(state.History, &cluster.TopicEvent{Offset: 1})
	check("append", false, true)
	audit.Ranges = []*cluster.DeliveryRange{{End: 2}}
	m.arm(idle, audit, state.Next, len(audit.Ranges) == 0, messaging.ReplayWatch{})
	check("both ranges outstanding", false, false)
	audit.Next, audit.Ranges = 2, nil
	check("tail ACK with no backlog", false, true)
	m.arm(idle, audit, state.Next, len(audit.Ranges) == 0, messaging.ReplayWatch{})
	workers.Next, workers.Ranges = 1, nil
	state.History = state.History[1:]
	check("ACK with backlog", true, false)
	workers.Ranges = []*cluster.DeliveryRange{{End: 2}}
	m.arm(held, workers, 2, false, messaging.ReplayWatch{})
	state.History = nil
	check("timed or byte expiry of held range", true, false)
	state.History = []*cluster.TopicEvent{{Offset: 1}}
	state.NowMillis = workers.LeaseUntilMillis
	check("lease deadline", true, false)
	state.NowMillis = 2
	workers.Epoch++
	check("reassignment", true, false)
	state.Groups = state.Groups[1:]
	check("missing assignment", true, false)
}

func TestMessagingSignalsWakeReplayGapBehindProtectedPin(t *testing.T) {
	policy, err := messaging.Parse(`[{"keyspace":"shop","id":"orders","partitions":1,"publishers":["merchant"],"groups":{"billing":["bank"],"archive":["archive"]},"protected_groups":["archive"],"retention_bytes":16384,"retention_millis":1000}]`)
	if err != nil {
		t.Fatal(err)
	}
	topic := policy.Topic("shop", "orders")
	part := topic.Route([]byte("a"))
	s, err := topic.OpenPartition(part, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	publish := func(key string, ts uint64) {
		t.Helper()
		e := &cluster.TopicEvent{EventId: messaging.Digest([]byte(key)), TransactionId: messaging.Digest([]byte(key)),
			Publication: &kv.Publication{TopicId: "orders", Key: []byte(key), Payload: []byte("item")}, CommitTs: ts}
		if _, err := topic.Transfer(s, []*cluster.SourcePrefix{{Key: []byte(key), Generation: ts, Events: []*cluster.TopicEvent{e}}}, nil); err != nil {
			t.Fatal(err)
		}
	}
	publish("a", 42)
	sub := &cluster.SubscribeRequest{Topic: part, Target: &cluster.ShardTarget{ClusterIncarnation: []byte("inc")},
		Group: "billing", Consumer: "one", MaxEvents: 1, MaxBytes: 4096, MaxInFlight: 1}
	out, err := topic.Subscribe(s, sub, "bank", 0)
	if err != nil || len(out.Events) != 1 {
		t.Fatalf("subscribe: %v %v", out, err)
	}
	var m messageSignals
	m.init()
	w := &subscriptionWaiter{topic: part, group: sub.Group, wake: make(chan struct{}, 1)}
	if !m.register(w) {
		t.Fatal("subscription rejected")
	}
	g := messaging.FindGroup(s, sub.Group)
	issued, count, credit, err := messaging.DeliveryCredits(g, sub)
	if err != nil || count != 0 || credit != 0 {
		t.Fatalf("expected a full window, got %d events, %d bytes, %v", count, credit, err)
	}
	m.arm(w, g, issued, false, topic.WatchReplay(s, g))
	// MVCC notifications supply the retained length only. The unread event
	// stays pinned at offset zero, invisible to billing after its own TTL.
	notify := func() {
		m.applied(&cluster.TopicPartitionState{Topic: part, NowMillis: s.NowMillis, Next: s.Next,
			History: make([]*cluster.TopicEvent, len(s.History)), Groups: s.Groups})
	}
	s.NowMillis = 1000
	publish("b", 43)
	notify()
	if len(w.wake) != 0 {
		t.Fatal("rechecked a full, unexpired window")
	}
	s.NowMillis = 1001
	topic.Trim(s)
	publish("c", 44)
	notify()
	expired, err := topic.Subscribe(s, sub, "bank", issued)
	if err != nil || !expired.OffsetExpired || expired.OldestOffset != 1 || uint64(len(s.History)) != s.Next {
		t.Fatalf("expected a replay gap behind a physical pin: %v %v", expired, err)
	}
	if len(w.wake) != 1 {
		t.Fatal("missed the replay gap at the exact TTL")
	}
}

func TestMessagingSignalsKeepRacingPublicationLatched(t *testing.T) {
	var m messageSignals
	m.init()
	g := &cluster.GroupPosition{Group: "workers", Epoch: 1, LeaseUntilMillis: 100}
	state := &cluster.TopicPartitionState{
		Topic: &cluster.TopicPartition{Keyspace: "default", TopicId: "events"},
		Next:  1, History: []*cluster.TopicEvent{{}}, Groups: []*cluster.GroupPosition{g},
	}
	// Registration precedes the initial read. An append can race arming
	// the observed empty cut. Neither interleaving can lose the wake.
	for range 32 {
		w := &subscriptionWaiter{topic: state.Topic, group: g.Group, wake: make(chan struct{}, 1)}
		if !m.register(w) {
			t.Fatal("subscription rejected")
		}
		done := make(chan struct{})
		go func() {
			m.applied(state)
			close(done)
		}()
		m.arm(w, g, 0, true, messaging.ReplayWatch{})
		<-done
		if len(w.wake) != 1 {
			t.Fatal("lost a concurrent append while arming")
		}
		m.remove(w)
	}
}

// Run against the same disposable mTLS fixtures used for topology qualification.
func TestMessagingSourceAndPartitionAcrossShards(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationClusterWithStores(t, "off", true, "default:80", 3)
	policy, err := messaging.Parse(`[
		{"keyspace":"default","id":"billing","partitions":1,"publishers":["test-coordinator"],"groups":{"workers":["test-coordinator"],"audit":["test-coordinator"]},"retention_bytes":262144,"retention_millis":360000,"cdc":{"start":"kA=="}},
		{"keyspace":"default","id":"protected","partitions":1,"publishers":["test-coordinator"],"groups":{"workers":["test-coordinator"],"audit":["test-coordinator"]},"retention_bytes":256,"retain_until_ack":true}
	]`)
	if err != nil {
		t.Fatal(err)
	}
	for id := uint64(1); id <= 3; id++ {
		f.stores[id].cfg.Messaging = policy
		f.start(id)
	}
	// A voter with a valid Store identity and the wrong policy must be
	// denied before it can enter Raft or submit a handoff.
	for _, src := range f.stores[1:] {
		dst := f.stores[src.ID%3+1]
		req, err := http.NewRequestWithContext(f.ctx, http.MethodPost, dst.origin+clusterv1connect.RaftTransportServiceSendMessagesProcedure, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set(policyHeader, "wrong-policy")
		resp, err := f.client(dst, src.credentials).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("voter %d accepted a different messaging policy", dst.ID)
		}
	}
	catalog := f.leader(catalogGroupID)
	src, dst := catalog.node.catalog.Route(3), catalog.node.catalog.Route(2)
	// Two obligations on a key below the billing CDC range. Only one
	// fits the protected partition, so the second must stay at the source.
	blocked := []byte{0x81}
	publish := f.onePhase(src.Target, blocked, []byte("protected"))
	for _, label := range []byte{'a', 'b'} {
		publish.Request.Publications = append(publish.Request.Publications, &kv.Publication{
			TopicId: "protected", Key: blocked, Payload: bytes.Repeat([]byte{label}, 96),
		})
	}
	f.apply(3, publish)
	var pending []byte
	f.wait("protected Relay backpressure", func() bool {
		n := f.leader(3).node
		q, _, err := n.localReplica(3).shardState.QueueSnapshot(f.ctx, src.Target, "default", blocked)
		if err != nil || len(q.Events) != 1 || n.relayFailures.Load() == 0 {
			return false
		}
		pending = bytes.Clone(q.Events[0].EventId)
		return true
	})
	// A saturated destination must not prevent progress on the next key.
	key := []byte{0x90}
	r := f.onePhase(src.Target, key, []byte("value"))
	r.Request.Publications = []*kv.Publication{{TopicId: "billing", Key: key, Payload: []byte("created")}}
	f.apply(3, r)
	f.apply(3, r)
	topic := &cluster.TopicPartition{Keyspace: "default", TopicId: "billing"}
	client := func() clusterv1connect.MessagingServiceClient {
		leader := f.leader(2)
		return clusterv1connect.NewMessagingServiceClient(f.client(leader, f.writer), leader.origin)
	}
	sub := &cluster.SubscribeRequest{Target: dst.Target, Topic: topic, Group: "workers", Consumer: "worker", MaxEvents: 1, MaxBytes: 4096}
	read := func(nonempty bool) (*cluster.SubscribeResponse, error) {
		ctx, cancel := context.WithTimeout(f.ctx, 4*time.Second)
		defer cancel()
		stream, err := client().Subscribe(ctx, connect.NewRequest(sub))
		if err != nil {
			return nil, err
		}
		defer stream.Close()
		for stream.Receive() {
			if !nonempty || len(stream.Msg().Events) != 0 {
				return stream.Msg(), nil
			}
		}
		return nil, stream.Err()
	}
	sub.Group = "unauthorized"
	if _, err := read(false); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("Group ACL: %v", err)
	}
	sub.Group = "workers"
	if _, err := client().VerifySource(f.ctx, connect.NewRequest(&cluster.VerifySourceRequest{Target: src.Target, Keyspace: "default", Prefixes: []*cluster.PrefixRequest{{Key: key}}})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("source accepts non-Store: %v", err)
	}
	pull := func() *cluster.SubscribeResponse {
		t.Helper()
		var got *cluster.SubscribeResponse
		f.wait("Topic delivery", func() bool {
			d, err := read(true)
			if err != nil || len(d.GetEvents()) == 0 {
				return false
			}
			got = d
			return true
		})
		return got
	}
	first := pull()
	if first.Events[0].Offset != 0 || string(first.Events[0].Publication.Payload) != "created" {
		t.Fatal("wrong publication")
	}
	retry := pull()
	if !bytes.Equal(retry.AckToken, first.AckToken) || !bytes.Equal(retry.Events[0].EventId, first.Events[0].EventId) {
		t.Fatal("unacknowledged delivery changed")
	}
	ack := func(d *cluster.SubscribeResponse, expected uint64) {
		t.Helper()
		f.wait("Topic ACK", func() bool {
			answer, err := client().Ack(f.ctx, connect.NewRequest(&cluster.AckRequest{Target: sub.Target, Topic: sub.Topic, Group: sub.Group, Consumer: sub.Consumer, AckToken: d.AckToken}))
			return err == nil && answer.Msg.NextOffset == expected
		})
	}
	ack(first, 1)
	ack(first, 1)
	second := pull()
	if second.Events[0].Offset != 1 || string(second.Events[0].Change.GetPutValue()) != "value" {
		t.Fatal("expected CDC after explicit event")
	}
	ack(second, 2)
	sub.Group = "audit"
	audit := pull()
	if !bytes.Equal(audit.Events[0].EventId, first.Events[0].EventId) {
		t.Fatal("independent Group skipped publication")
	}
	protected := &cluster.TopicPartition{Keyspace: "default", TopicId: "protected"}
	sub.Topic, sub.Group = protected, "workers"
	held := pull()
	if held.Events[0].Offset != 0 || held.EndOffset != 1 {
		t.Fatalf("saturated partition advanced: %v", held)
	}
	ack(held, 1)
	sub.Topic, sub.Group = topic, "audit"
	// Capture a second Group with an independent grant, a held event
	// and an audited position. Neither lease identities nor old operator
	// commands may survive the incarnation change.
	operator := func() clusterv1connect.MessagingServiceClient {
		l := f.leader(2)
		return clusterv1connect.NewMessagingServiceClient(f.client(l, f.operator), l.origin)
	}
	create := &cluster.ControlRequest{Target: sub.Target, Topic: topic, Group: "recovery", ExpectedIncarnation: sub.Target.ClusterIncarnation,
		Action: cluster.ControlAction_CONTROL_ACTION_CREATE, Reason: "inspect failed jobs",
		Policy: &cluster.SubscriptionPolicy{Protected: true, MaxNacks: 1, Principals: []string{"test-coordinator"}},
		Start:  &cluster.ControlRequest_Earliest{Earliest: true}}
	if _, err := client().Control(f.ctx, connect.NewRequest(create)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("coordinator changed grant: %v", err)
	}
	result, err := operator().Control(f.ctx, connect.NewRequest(create))
	if err != nil {
		t.Fatal(err)
	}
	sub.Group, sub.Generation = "recovery", result.Msg.Generation
	poison := pull()
	negative := &cluster.NackRequest{Target: sub.Target, Topic: topic, Group: sub.Group, Consumer: sub.Consumer, AckToken: poison.AckToken, Reason: "bad encoding"}
	for range 2 {
		response, err := client().Nack(f.ctx, connect.NewRequest(negative))
		if err != nil || !response.Msg.Quarantined || response.Msg.NextOffset != 1 || response.Msg.Attempts != 1 {
			t.Fatalf("terminal NACK: %v %v", response, err)
		}
	}
	sub.Group, sub.Generation = "audit", 0
	// The audit delivery has been dispatched but has not been acknowledged.
	destination := filepath.Join(t.TempDir(), "complete")
	cut, err := backup.CaptureOnline(f.ctx, backup.OnlineConfig{
		Seeds: catalog.cfg.SeedStores, Incarnation: src.Target.ClusterIncarnation,
		Credentials: f.operator, Destination: destination, CutID: "messaging-cut",
	})
	if err != nil {
		t.Fatal(err)
	}
	restored := newQualificationClusterWithStores(t, "off", true, "", 3)
	for _, p := range restored.stores[1:] {
		p.cfg.Messaging = policy
		p.cfg.RestoreBackupDir = destination
		restored.start(p.ID)
	}
	newCatalog := restored.leader(catalogGroupID)
	live, err := backup.VerifyLive(restored.ctx, *cut, newCatalog.cfg.Incarnation, newCatalog.cfg.SeedStores,
		func(context.Context) (backup.LiveLayout, error) {
			var out backup.LiveLayout
			restored.call(newCatalog, restored.operator, "GET", backup.InspectionLayoutPath, nil, &out, 200)
			return out, nil
		},
		func(_ context.Context, route *cluster.ShardRoute) (mvcc.LogicalDigest, error) {
			var out mvcc.LogicalDigest
			restored.call(restored.leader(route.Target.ShardId), restored.operator, "POST", backup.InspectionDigestPath,
				backup.DigestRequest{Target: route.Target, Range: route.Range}, &out, 200)
			return out, nil
		})
	if err != nil || bytes.Equal(live.Incarnation, src.Target.ClusterIncarnation) {
		t.Fatalf("live inspection of restored messaging state: %v", err)
	}
	f = restored
	sub.Target = f.leader(2).node.localReplica(2).shardState.Target()
	if _, err := read(false); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("consumer accepted on isolated restore: %v", err)
	}
	for _, p := range f.stores[1:] {
		f.stop(p)
		p.cfg.RestoreBackupDir = ""
	}
	for _, p := range f.stores[1:] {
		f.start(p.ID)
	}
	create.Target = sub.Target
	if _, err := operator().Control(f.ctx, connect.NewRequest(create)); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("accepted previous incarnation: %v", err)
	}
	restoredGroup, err := operator().Inspect(f.ctx, connect.NewRequest(&cluster.InspectRequest{Target: sub.Target, Topic: topic, Group: create.Group}))
	if err != nil || restoredGroup.Msg.Revision != 1 || restoredGroup.Msg.NextOffset != 1 || restoredGroup.Msg.Audit.GetReason() != create.Reason ||
		!bytes.Equal(restoredGroup.Msg.DeadLetter.GetEventId(), poison.Events[0].EventId) || restoredGroup.Msg.DeadLetterInfo.GetReason() != negative.Reason {
		t.Fatalf("lost restored quarantine: %v %v", restoredGroup, err)
	}
	recovered := pull()
	if bytes.Equal(recovered.AckToken, audit.AckToken) || !bytes.Equal(recovered.Events[0].EventId, audit.Events[0].EventId) {
		t.Fatal("restore lost Event ID or preserved a stale assignment")
	}
	_, err = client().Ack(f.ctx, connect.NewRequest(&cluster.AckRequest{Target: sub.Target, Topic: topic, Group: sub.Group, Consumer: sub.Consumer, AckToken: audit.AckToken}))
	if connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("pre-restore ACK accepted: %v", err)
	}
	sub.Group = "workers"
	d, err := read(false)
	if err != nil || d.GetNextOffset() != 2 || len(d.Events) != 0 {
		t.Fatalf("ACK prefix after restore: %v %v", d, err)
	}

	// The never-polled protected Group pins offset zero across the cut.
	// Its ACK must release space for the exact recovered source obligation.
	sub.Topic, sub.Group = protected, "audit"
	unread := pull()
	if unread.OldestOffset != 0 || unread.EndOffset != 1 || !bytes.Equal(unread.Events[0].EventId, held.Events[0].EventId) {
		t.Fatalf("unread position changed during restore: %v", unread)
	}
	ack(unread, 1)
	for _, group := range []string{"audit", "workers"} {
		sub.Group = group
		next := pull()
		if next.OldestOffset != 1 || next.NextOffset != 1 || next.EndOffset != 2 || !bytes.Equal(next.Events[0].EventId, pending) {
			t.Fatalf("unexpected protected delivery to %s: %v", group, next)
		}
		ack(next, 2)
	}
	empty, err := read(false)
	if err != nil || empty.GetOldestOffset() != 2 || empty.EndOffset != 2 || len(empty.Events) != 0 {
		t.Fatalf("protected prefix not reclaimed: %v %v", empty, err)
	}
}

func TestMessagingStreamDisconnectAndLeaderTransfer(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationClusterWithStores(t, "off", true, "default:80", 3)
	policy, err := messaging.Parse(`[{"keyspace":"default","id":"events","partitions":1,"publishers":["test-coordinator"],"groups":{"workers":["test-coordinator"]},"retention_bytes":8192,"retain_until_ack":true}]`)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range f.stores[1:] {
		p.cfg.Messaging = policy
		f.start(p.ID)
	}
	catalog := f.leader(catalogGroupID)
	src, dst := catalog.node.catalog.Route(3), catalog.node.catalog.Route(2)
	topic := &cluster.TopicPartition{Keyspace: "default", TopicId: "events"}
	sub := &cluster.SubscribeRequest{Target: dst.Target, Topic: topic, Group: "workers", Consumer: "worker", MaxEvents: 1, MaxBytes: 4096}
	leader := f.leader(2)
	client := func() clusterv1connect.MessagingServiceClient {
		return clusterv1connect.NewMessagingServiceClient(f.client(leader, f.writer), leader.origin)
	}
	ctx, cancel := context.WithTimeout(f.ctx, 20*time.Second)
	defer cancel()
	open := func() *connect.ServerStreamForClient[cluster.SubscribeResponse] {
		t.Helper()
		stream, err := client().Subscribe(ctx, connect.NewRequest(sub))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = stream.Close() })
		return stream
	}
	receive := func(stream *connect.ServerStreamForClient[cluster.SubscribeResponse]) *cluster.SubscribeResponse {
		t.Helper()
		if !stream.Receive() {
			t.Fatalf("subscription terminated: %v", stream.Err())
		}
		return stream.Msg()
	}
	ack := func(d *cluster.SubscribeResponse) {
		t.Helper()
		r, err := client().Ack(ctx, connect.NewRequest(&cluster.AckRequest{Target: dst.Target,
			Topic: topic, Group: sub.Group, Consumer: sub.Consumer, AckToken: d.AckToken}))
		if err != nil || r.Msg.NextOffset != d.NextOffset+1 {
			t.Fatalf("ACK failed: %v %v", r, err)
		}
	}
	stream := open()
	if ready := receive(stream); len(ready.Events) != 0 || len(ready.AckToken) != 0 || ready.EndOffset != 0 {
		t.Fatalf("expected empty readiness frame: %v", ready)
	}
	key := []byte{0x90}
	r := f.onePhase(src.Target, key, []byte("value"))
	for _, item := range []string{"first", "second"} {
		r.Request.Publications = append(r.Request.Publications, &kv.Publication{TopicId: topic.TopicId, Key: key, Payload: []byte(item)})
	}
	f.apply(3, r)
	first := receive(stream)
	if len(first.Events) != 1 || first.NextOffset != 0 || string(first.Events[0].Publication.Payload) != "first" {
		t.Fatalf("unexpected first delivery: %v", first)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	f.wait("disconnected stream released", func() bool { return leader.node.messages.active() == 0 })
	stream = open()
	replay := receive(stream)
	if len(replay.Events) != 1 || !bytes.Equal(replay.AckToken, first.AckToken) || !bytes.Equal(replay.Events[0].EventId, first.Events[0].EventId) {
		t.Fatal("disconnect changed the unacknowledged range")
	}
	// Move the destination with an unacknowledged delivery. A newer append
	// must not duplicate that range on the old stream before fencing it.
	next := leader.ID%3 + 1
	if err := leader.node.localReplica(2).raft.TransferLeader(ctx, next); err != nil {
		t.Fatal(err)
	}
	if stream.Receive() || connect.CodeOf(stream.Err()) != connect.CodeUnavailable {
		t.Fatalf("old leader did not fence its stream: %v %v", stream.Msg(), stream.Err())
	}
	f.wait("Topic ownership transfer", func() bool {
		return leader.node.messages.active() == 0 && f.stores[next].node.localReplica(2).raft.IsLeader()
	})
	leader = f.stores[next]
	stream = open()
	replay = receive(stream)
	if len(replay.Events) != 1 || !bytes.Equal(replay.AckToken, first.AckToken) || !bytes.Equal(replay.Events[0].EventId, first.Events[0].EventId) {
		t.Fatal("leader transfer lost the unacknowledged range")
	}
	ack(first)
	second := receive(stream)
	if len(second.Events) != 1 || second.NextOffset != 1 || string(second.Events[0].Publication.Payload) != "second" {
		t.Fatalf("unexpected delivery after ACK: %v", second)
	}
	ack(second)
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	// Repeat a durable ACK after reconnect, as after a lost unary response.
	stream = open()
	if ready := receive(stream); ready.NextOffset != 2 || len(ready.Events) != 0 {
		t.Fatalf("reconnect lost ACK position: %v", ready)
	}
	ack(second)
	cancel()
	f.wait("canceled stream released", func() bool { return leader.node.messages.active() == 0 })
}

func TestMessagingManagedFailoverAndProjection(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationClusterWithStores(t, "off", true, "default:80", 3)
	policy, err := messaging.Parse(`[{"keyspace":"default","id":"events","partitions":1,"publishers":["test-coordinator"],"groups":{"audit":["test-coordinator"]},"retention_bytes":262144,"retention_millis":60000}]`)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range f.stores[1:] {
		p.cfg.Messaging = policy
		f.start(p.ID)
	}
	catalog := f.leader(catalogGroupID)
	source, target := catalog.node.catalog.Route(3).Target, catalog.node.catalog.Route(2).Target
	topic := &cluster.TopicPartition{Keyspace: "default", TopicId: "events"}
	leader := f.leader(2)
	op := func() clusterv1connect.MessagingServiceClient {
		return clusterv1connect.NewMessagingServiceClient(f.client(leader, f.operator), leader.origin)
	}
	worker := func() clusterv1connect.MessagingServiceClient {
		return clusterv1connect.NewMessagingServiceClient(f.client(leader, f.writer), leader.origin)
	}
	const group = "project"
	create := &cluster.ControlRequest{Target: target, Topic: topic, Group: group, Action: cluster.ControlAction_CONTROL_ACTION_CREATE,
		Policy: &cluster.SubscriptionPolicy{Principals: []string{"test-coordinator"}, Protected: true},
		Start:  &cluster.ControlRequest_Latest{Latest: true}, ExpectedIncarnation: target.ClusterIncarnation, Reason: "provision projection"}
	for range 2 {
		result, err := op().Control(f.ctx, connect.NewRequest(create))
		if err != nil || result.Msg.Revision != 1 {
			t.Fatalf("provision: %v %v", result, err)
		}
	}
	assign := func(revision uint64, name string) uint64 {
		t.Helper()
		res, err := op().Control(f.ctx, connect.NewRequest(&cluster.ControlRequest{Target: target, Topic: topic, Group: group, Action: cluster.ControlAction_CONTROL_ACTION_ASSIGN,
			ExpectedRevision: revision, ExpectedIncarnation: target.ClusterIncarnation, Assignment: &cluster.Assignment{Principal: "test-coordinator", Consumer: name, Revision: revision}, Reason: "worker discovery"}))
		if err != nil {
			t.Fatal(err)
		}
		return res.Msg.Generation
	}
	sub := &cluster.SubscribeRequest{Target: target, Topic: topic, Group: group, Consumer: "old", Generation: assign(1, "old"), MaxEvents: 1, MaxBytes: 4096}
	key := []byte{0x90}
	put := f.onePhase(source, key, []byte("source"))
	put.Request.Publications = []*kv.Publication{{TopicId: topic.TopicId, Key: key, Payload: []byte("projection")}}
	f.apply(3, put)
	receive := func() []byte {
		t.Helper()
		ctx, cancel := context.WithTimeout(f.ctx, 8*time.Second)
		defer cancel()
		stream, err := worker().Subscribe(ctx, connect.NewRequest(sub))
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		for stream.Receive() {
			if len(stream.Msg().Events) == 1 {
				return stream.Msg().AckToken
			}
		}
		t.Fatalf("delivery: %v", stream.Err())
		return nil
	}
	ack := &cluster.AckRequest{Target: target, Topic: topic, Group: group, Consumer: sub.Consumer, AckToken: receive()}
	next := leader.ID%3 + 1
	if err := leader.node.localReplica(2).raft.TransferLeader(f.ctx, next); err != nil {
		t.Fatal(err)
	}
	f.wait("managed leadership transfer", func() bool { return f.stores[next].node.localReplica(2).raft.IsLeader() })
	leader = f.stores[next]
	if token := receive(); !bytes.Equal(token, ack.AckToken) {
		t.Fatal("leadership changed the issued range")
	}
	sub.Consumer, sub.Generation = "new", assign(2, "new")
	if _, err := worker().Ack(f.ctx, connect.NewRequest(ack)); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("delayed ACK: %v", err)
	}
	ack.Consumer, ack.AckToken = sub.Consumer, receive()
	ack.Effects = f.onePhase(source, key, []byte("remote")).Request
	if _, err := worker().Ack(f.ctx, connect.NewRequest(ack)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("remote effect: %v", err)
	}
	local := []byte("local")
	ack.Effects = f.onePhase(target, local, []byte("projected")).Request
	guard := &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_PRESENT}
	ack.Effects.Checks = []*kv.Check{{Key: local, Condition: guard}}
	if _, err := worker().Ack(f.ctx, connect.NewRequest(ack)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("failed guard: %v", err)
	}
	guard.Existence = kv.Existence_EXISTENCE_ABSENT
	for range 2 {
		res, err := worker().Ack(f.ctx, connect.NewRequest(ack))
		if err != nil || res.Msg.NextOffset != 1 {
			t.Fatalf("effect retry: %v %v", res, err)
		}
	}
	api := clusterv1connect.NewStoreKVServiceClient(f.client(leader, f.writer), leader.origin)
	got, err := api.Get(f.ctx, connect.NewRequest(&cluster.GetRequest{Target: target, Request: &kv.GetRequest{Keyspace: "default", Key: local}}))
	if err != nil || string(got.Msg.GetResponse().GetRecord().GetValue()) != "projected" {
		t.Fatalf("projection: %v %v", got, err)
	}
	status, err := worker().Inspect(f.ctx, connect.NewRequest(&cluster.InspectRequest{Target: target, Topic: topic, Group: group}))
	if err != nil || status.Msg.NextOffset != 1 || status.Msg.Assignment.GetConsumer() != "new" || status.Msg.PendingBytes != 0 {
		t.Fatalf("projection status: %v %v", status, err)
	}
}
