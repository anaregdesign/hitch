package node

import (
	"bytes"
	"context"
	"net/http"
	"path/filepath"
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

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
	sub.Group = "unauthorized"
	if _, err := client().Subscribe(f.ctx, connect.NewRequest(sub)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("Group ACL: %v", err)
	}
	sub.Group = "workers"
	if _, err := client().VerifySource(f.ctx, connect.NewRequest(&cluster.VerifySourceRequest{Target: src.Target, Keyspace: "default", Key: key})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("source accepts non-Store: %v", err)
	}
	pull := func() *cluster.SubscribeResponse {
		t.Helper()
		var got *cluster.SubscribeResponse
		f.wait("Topic delivery", func() bool {
			d, err := client().Subscribe(f.ctx, connect.NewRequest(sub))
			if err != nil || len(d.Msg.Events) == 0 {
				return false
			}
			got = d.Msg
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
	if _, err := client().Subscribe(f.ctx, connect.NewRequest(sub)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("consumer accepted on isolated restore: %v", err)
	}
	for _, p := range f.stores[1:] {
		f.stop(p)
		p.cfg.RestoreBackupDir = ""
	}
	for _, p := range f.stores[1:] {
		f.start(p.ID)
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
	d, err := client().Subscribe(f.ctx, connect.NewRequest(sub))
	if err != nil || d.Msg.NextOffset != 2 || len(d.Msg.Events) != 0 {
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
	empty, err := client().Subscribe(f.ctx, connect.NewRequest(sub))
	if err != nil || empty.Msg.OldestOffset != 2 || empty.Msg.EndOffset != 2 || len(empty.Msg.Events) != 0 {
		t.Fatalf("protected prefix not reclaimed: %v %v", empty, err)
	}
}
