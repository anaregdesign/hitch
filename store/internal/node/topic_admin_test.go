package node

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
)

// Commit the remote prefix, suppress its successful response and transfer
// leadership before allowing the original source to retire the receipt.
func TestOnlineTopicCutoverLostRelay(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationClusterWithStores(t, "off", true, "default:80", 3)
	ctx, cancel := context.WithTimeout(f.ctx, 45*time.Second)
	defer cancel()
	ids := []string{"test-coordinator"}
	definition := func(space, id string) messaging.Topic {
		return messaging.Topic{Keyspace: space, ID: id, Partitions: 256, Publishers: ids, Groups: map[string][]string{"group": ids}, RetentionBytes: 4 << 20, RetainUntilAck: true}
	}
	var bootstrap []messaging.Topic
	for i := range 63 {
		bootstrap = append(bootstrap, definition("default", fmt.Sprintf("base%d", i)))
	}
	bootstrap = append(bootstrap, definition("accounts", "other"))
	encode := func(v any) []byte {
		b, e := json.Marshal(v)
		if e != nil {
			t.Fatal(e)
		}
		return b
	}
	policy, err := messaging.Parse(string(encode(bootstrap)))
	if err != nil {
		t.Fatal(err)
	}
	var drop, committed atomic.Bool
	for _, p := range f.stores[1:] {
		p.cfg.Messaging = policy
		f.startWith(p.ID, nil, func(inner http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if drop.Load() && r.URL.Path == clusterv1connect.MessagingServiceRelayProcedure {
					rec := httptest.NewRecorder()
					inner.ServeHTTP(rec, r)
					if rec.Code == http.StatusOK {
						committed.Store(true)
					}
					http.Error(w, "reply lost", http.StatusServiceUnavailable)
					return
				}
				inner.ServeHTTP(w, r)
			})
		})
	}
	_ = f.leader(1)
	_ = f.leader(2)
	_ = f.leader(3)
	f.balanceLeaders()
	cat := f.leader(catalogGroupID)
	src, dst := cat.node.catalog.Route(3).Target, cat.node.catalog.Route(2).Target
	d := definition("default", "orders")
	change := func(id string, rev uint64, del bool) (*cluster.ChangeTopicResponse, error) {
		t.Helper()
		leader := f.leader(1)
		a := clusterv1connect.NewTopicAdminServiceClient(f.client(leader, f.operator), leader.origin)
		in := &cluster.ChangeTopicRequest{Keyspace: d.Keyspace, TopicId: d.ID, OperationId: id, ExpectedRevision: rev, Incarnation: dst.ClusterIncarnation, Delete: del}
		if !del {
			in.Definition = encode(d)
		}
		res, e := a.ChangeTopic(ctx, connect.NewRequest(in))
		if e != nil {
			return nil, e
		}
		return res.Msg, nil
	}
	require := func(id string, rev uint64, del bool) {
		t.Helper()
		result, e := change(id, rev, del)
		if e != nil || !result.GetComplete() || result.Revision != rev+1 {
			t.Fatalf("%s: %v %v", id, result, e)
		}
	}
	d.Publishers = []string{"ungranted"}
	if _, e := change("denied", 0, false); connect.CodeOf(e) != connect.CodePermissionDenied {
		t.Fatalf("ungranted publisher: %v", e)
	}
	d.Publishers = ids
	require("create", 0, false)
	require("create", 0, false)
	if _, e := change("stale", 0, false); connect.CodeOf(e) != connect.CodeAborted {
		t.Fatalf("stale create: %v", e)
	}
	metadata := func(rev uint64, deleted bool) {
		t.Helper()
		leader := f.leader(1)
		client := clusterv1connect.NewTopicMetadataServiceClient(f.client(leader, f.operator), leader.origin)
		out, e := client.GetTopic(ctx, connect.NewRequest(&cluster.GetTopicRequest{Keyspace: d.Keyspace, TopicId: d.ID}))
		if e != nil || out.Msg.Revision != rev || out.Msg.Deleted != deleted {
			t.Fatalf("metadata %d: %v %v", rev, out, e)
		}
	}
	metadata(1, false)
	var key []byte
	expanded := d
	expanded.Partitions++
	for i := 0; ; i++ {
		key = []byte(fmt.Sprintf("\x90%d", i))
		if expanded.Route(key).Partition == 256 {
			break
		}
	}
	old := d.Route(key)
	publish := func(topic string, rev uint64, key []byte, values ...string) *cluster.ApplyRequest {
		req := f.onePhase(src, key, key)
		for _, v := range values {
			req.Request.Publications = append(req.Request.Publications, &kv.Publication{TopicId: topic, RoutingRevision: rev, Key: key, Payload: []byte(v)})
		}
		return req
	}
	drop.Store(true)
	f.apply(3, publish(d.ID, 1, key, "first", "second"))
	f.wait("committed Relay with missing reply", committed.Load)
	d = expanded
	start := time.Now()
	if r, e := change("grow", 1, false); e != nil || r.Complete {
		t.Fatalf("accepted mixed routes: %v %v", r, e)
	}
	metadata(1, false)
	source := f.leader(3)
	apply := clusterv1connect.NewStoreKVServiceClient(f.client(source, f.writer), source.origin)
	if _, e := apply.Apply(ctx, connect.NewRequest(publish(d.ID, 1, key, "third"))); connect.CodeOf(e) != connect.CodeAborted {
		t.Fatalf("write during fence: %v", e)
	}
	f.apply(3, publish("base0", 1, []byte{0x91}, "independent"))
	leader := f.leader(2)
	next := uint64(6) - leader.ID - source.ID
	if next < 1 || next > 3 || leader.ID == source.ID {
		t.Fatal("expected distinct source and destination leaders")
	}
	if err := leader.node.localReplica(2).raft.TransferLeader(ctx, next); err != nil {
		t.Fatal(err)
	}
	f.wait("transferred destination", func() bool { return f.stores[next].node.localReplica(2).raft.IsLeader() })
	drop.Store(false)
	inspect := func(topic *cluster.TopicPartition, rev uint64) *cluster.InspectResponse {
		t.Helper()
		owner := f.leader(2)
		client := clusterv1connect.NewMessagingServiceClient(f.client(owner, f.writer), owner.origin)
		r, e := client.Inspect(ctx, connect.NewRequest(&cluster.InspectRequest{Target: dst, Topic: topic, Group: "group", RoutingRevision: rev}))
		if e != nil {
			t.Fatal(e)
		}
		return r.Msg
	}
	readAck := func(topic *cluster.TopicPartition, rev uint64, values ...string) []byte {
		t.Helper()
		owner := f.leader(2)
		client := clusterv1connect.NewMessagingServiceClient(f.client(owner, f.writer), owner.origin)
		in := &cluster.SubscribeRequest{Target: dst, Topic: topic, RoutingRevision: rev, Group: "group", Consumer: "reader", MaxEvents: 4, MaxBytes: 4096}
		s, e := client.Subscribe(ctx, connect.NewRequest(in))
		if e != nil {
			t.Fatal(e)
		}
		defer s.Close()
		if !s.Receive() {
			t.Fatal(s.Err())
		}
		r := s.Msg()
		if len(r.Events) != len(values) || r.EndOffset != uint64(len(values)) {
			t.Fatalf("wrong range: %v", r)
		}
		for i, v := range values {
			if string(r.Events[i].Publication.Payload) != v || r.Events[i].Offset != uint64(i) {
				t.Fatalf("wrong order: %v", r)
			}
		}
		if _, e = client.Ack(ctx, connect.NewRequest(&cluster.AckRequest{Target: dst, Topic: topic, Group: "group", Consumer: "reader", AckToken: r.AckToken})); e != nil {
			t.Fatal(e)
		}
		return r.AckToken
	}
	if r := inspect(old, 1); r.EndOffset != 2 || r.RetainedBytes == 0 || r.CapacityBytes != 4<<20 {
		t.Fatalf("history: %v", r)
	}
	readAck(old, 1, "first", "second")
	f.wait("resume identical operation", func() bool { r, e := change("grow", 1, false); return e == nil && r.Complete })
	t.Logf("H-CAT-02 blocked orders for %v including forced leader transfer and protected ACK", time.Since(start))
	metadata(2, false)
	operator := f.leader(2)
	admin := clusterv1connect.NewMessagingServiceClient(f.client(operator, f.operator), operator.origin)
	discovered, e := admin.Inspect(ctx, connect.NewRequest(&cluster.InspectRequest{Target: dst, Topic: old, Group: "group"}))
	if e != nil || discovered.Msg.RoutingRevision != 2 {
		t.Fatalf("operator cannot discover revision: %v %v", discovered, e)
	}
	if r := inspect(old, 2); r.EndOffset != 2 || r.NextOffset != 2 {
		t.Fatalf("duplicated old delivery: %v", r)
	}
	topic := d.Route(key)
	f.apply(3, publish(d.ID, 2, key, "third"))
	f.wait("partition 256 appended", func() bool { return inspect(topic, 2).EndOffset == 1 })
	for _, operation := range []string{"reduce", "delete-protected"} {
		if operation == "reduce" {
			d.RetentionBytes = 1
		}
		if _, e := change(operation, 2, operation != "reduce"); connect.CodeOf(e) != connect.CodeFailedPrecondition {
			t.Fatalf("%s: %v", operation, e)
		}
		metadata(2, false)
		d.RetentionBytes = 4 << 20
	}
	token := readAck(topic, 2, "third")
	require("delete", 2, true)
	metadata(3, true)
	require("reuse", 3, false)
	metadata(4, false)
	if r := inspect(topic, 4); r.EndOffset != 0 || r.NextOffset != 0 || r.Epoch != 0 {
		t.Fatalf("revived retired history: %v", r)
	}
	owner := f.leader(2)
	client := clusterv1connect.NewMessagingServiceClient(f.client(owner, f.writer), owner.origin)
	if _, err = client.Ack(ctx, connect.NewRequest(&cluster.AckRequest{Target: dst, Topic: topic, Group: "group", Consumer: "reader", AckToken: token})); err == nil {
		t.Fatal("revived old ACK")
	}
	if _, e := apply.Apply(ctx, connect.NewRequest(publish(d.ID, 2, key, "stale"))); connect.CodeOf(e) != connect.CodeAborted {
		t.Fatalf("stale routing: %v", e)
	}
	f.stop(owner)
	f.start(owner.ID)
	f.wait("installed revision survives restart", func() bool {
		return owner.node.localReplica(2).shardState.Messaging().Topic(d.Keyspace, d.ID).Revision() == 4
	})
}
