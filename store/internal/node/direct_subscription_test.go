package node

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/messaging"
)

// Exercise the published coordinator and operator SDK as distinct clients.
// Rebalance both partitions and replay the same CAS plan with a live range.
func TestDirectManagedSubscription(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationClusterWithStores(t, "off", true, "default:80", 3)
	policy, err := messaging.Parse(`[{"keyspace":"default","id":"orders","partitions":2,"publishers":["test-coordinator"],"groups":{"archive":["test-coordinator"]},"retention_bytes":262144,"retention_millis":60000}]`)
	if err != nil {
		t.Fatal(err)
	}
	var cfg sdk.DirectConfig
	for _, p := range f.stores[1:] {
		p.cfg.Messaging = policy
		f.start(p.ID)
		cfg.SeedStores = append(cfg.SeedStores, sdk.SeedStore{StoreID: p.ID, Origin: p.origin})
	}
	f.leader(1)
	f.leader(2)
	f.leader(3)
	ctx, cancel := context.WithTimeout(f.ctx, 25*time.Second)
	defer cancel()
	tls := f.operator.ClientTLS(identity.Store(1))
	cfg.Credentials = sdk.Credentials{Certificate: tls.Certificates[0], RootCAs: tls.RootCAs}
	admin, err := sdk.NewDirectMessagingAdmin(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	tls = f.writer.ClientTLS(identity.Store(1))
	cfg.Credentials = sdk.Credentials{Certificate: tls.Certificates[0], RootCAs: tls.RootCAs}
	client, err := sdk.NewDirectClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	space, err := client.Keyspace("default")
	if err != nil {
		t.Fatal(err)
	}
	const principal = "test-coordinator"
	plan := sdk.RebalancePlan{Keyspace: "default", TopicID: "orders", Group: "projection", Reason: "initial roster", Revision: 1,
		Workers: []sdk.Worker{{Principal: principal, Consumer: "first"}, {Principal: principal, Consumer: "second"}}}
	for i := range uint32(2) {
		topic := &cluster.TopicPartition{Keyspace: plan.Keyspace, TopicId: plan.TopicID, Partition: i}
		state, err := admin.Inspect(ctx, topic, plan.Group)
		if err != nil || state.Exists || state.Partitions != 2 {
			t.Fatalf("initial inspection: %v %v", state, err)
		}
		plan.ClusterIncarnation = state.Incarnation
		reply, err := admin.Control(ctx, &sdk.ClusterControlRequest{Topic: topic, Group: plan.Group, ExpectedIncarnation: state.Incarnation, ExpectedRevision: state.Revision,
			Action: cluster.ControlAction_CONTROL_ACTION_CREATE, Reason: "start projection", Start: &sdk.ClusterControlRequest_Earliest{Earliest: true},
			Policy: &cluster.SubscriptionPolicy{Principals: []string{principal}, Protected: true, MaxNacks: 2, KeyPrefix: []byte{0x90}}})
		if err != nil {
			t.Fatal(err)
		}
		plan.ExpectedRevisions = append(plan.ExpectedRevisions, reply.Revision)
	}
	balance := func() {
		t.Helper()
		r, err := admin.Rebalance(ctx, plan)
		if err != nil || len(r) != 2 || r[0].Revision != 2 || r[1].Revision != 2 {
			t.Fatalf("roster: %v %v", r, err)
		}
	}
	balance()
	key := []byte{0x90, 0x21}
	topic := policy.Topic(plan.Keyspace, plan.TopicID).Route(key)
	sub := sdk.Subscription{TopicID: plan.TopicID, Partition: topic.Partition, Group: plan.Group}
	state, err := space.Inspect(ctx, sub)
	if err != nil || state.Assignment.GetConsumer() == "" {
		t.Fatalf("assignment: %v %v", state, err)
	}
	sub.Consumer, sub.ClusterIncarnation, sub.Generation = state.Assignment.Consumer, state.Incarnation, state.Generation
	publication := &kv.Publication{TopicId: plan.TopicID, Key: key, Payload: []byte("payload")}
	prepared, err := space.PreparePublish(ctx, publication)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := space.Publish(ctx, prepared.OperationId, publication); err != nil {
		t.Fatal(err)
	}
	receive := func() *sdk.Delivery {
		t.Helper()
		stream, err := space.Subscribe(ctx, sub, nil, 4, 4096)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		for {
			d, err := stream.Receive()
			if err != nil {
				t.Fatal(err)
			}
			if len(d.Events) > 0 {
				return d
			}
		}
	}
	first := receive()
	balance()
	n, err := space.Nack(ctx, sub, first.AckToken, "retry after transient projection failure")
	if err != nil || n.Quarantined || n.NextOffset != 0 || n.Attempts != 1 {
		t.Fatalf("nack: %v %v", n, err)
	}
	retry := receive()
	if len(retry.Events) != 1 || !bytes.Equal(first.Events[0].EventId, retry.Events[0].EventId) || bytes.Equal(first.AckToken, retry.AckToken) {
		t.Fatal("reissued wrong event or reused token")
	}
	anchor := contract.TopicAnchor(topic)
	effects := &kv.ApplyRequest{Checks: []*kv.Check{sdk.CheckAbsent(anchor)}, Mutations: []*kv.Mutation{sdk.PutMutation(anchor, retry.Events[0].Publication.Payload)}}
	for range 2 {
		next, err := space.AckWithEffects(ctx, sub, retry.AckToken, effects)
		if err != nil || next != 1 {
			t.Fatalf("ack effects: %d %v", next, err)
		}
	}
	got, err := space.Get(ctx, &kv.GetRequest{Key: anchor})
	if err != nil || !bytes.Equal(got.GetRecord().GetValue(), publication.Payload) {
		t.Fatalf("projection: %v %v", got, err)
	}
}
