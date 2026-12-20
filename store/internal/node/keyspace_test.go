package node

import (
	"context"
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/identity"
)

func testGrants(ids ...string) config.KeyspaceGrants {
	grants := make(config.KeyspaceGrants)
	for _, id := range ids {
		grants[identity.Identity{Role: identity.CoordinatorRole, ID: id}] = map[string]bool{"default": true}
	}
	return grants
}

func TestUnauthorizedKeyspaceRejectedBeforeRouting(t *testing.T) {
	n := &Node{cfg: config.Config{KeyspaceGrants: testGrants("worker")}}
	caller := identity.Identity{Role: identity.CoordinatorRole, ID: "worker"}
	ctx := context.WithValue(t.Context(), callerIdentityKey{}, caller)
	check := func(op string, err error) {
		t.Helper()
		if connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Errorf("%s returned %v", op, err)
		}
	}
	const name = "private"
	txn := &cluster.TxnRef{Keyspace: name, CoordinatorId: caller.ID}
	topic := &cluster.TopicPartition{Keyspace: name}
	lease := &cluster.SnapshotLease{Keyspace: name}
	_, err := n.Get(ctx, connect.NewRequest(&cluster.GetRequest{Request: &kv.GetRequest{Keyspace: name}}))
	check("Get", err)
	_, err = n.BatchGet(ctx, connect.NewRequest(&cluster.BatchGetRequest{Request: &kv.BatchGetRequest{Keyspace: name}}))
	check("BatchGet", err)
	_, err = n.Scan(ctx, connect.NewRequest(&cluster.ScanRequest{Keyspace: name}))
	check("Scan", err)
	_, err = n.Apply(ctx, connect.NewRequest(&cluster.ApplyRequest{Transaction: txn}))
	check("Apply", err)
	_, err = n.Prewrite(ctx, connect.NewRequest(&cluster.PrewriteRequest{Transaction: txn}))
	check("Prewrite", err)
	_, err = n.FinishPrimary(ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{Transaction: txn}))
	check("FinishPrimary", err)
	_, err = n.GetPrimaryStatus(ctx, connect.NewRequest(&cluster.GetPrimaryStatusRequest{Transaction: txn}))
	check("GetPrimaryStatus", err)
	_, err = n.ResolveLocks(ctx, connect.NewRequest(&cluster.ResolveLocksRequest{Entries: []*cluster.ResolveLocksEntry{{Transaction: txn}}}))
	check("ResolveLocks", err)
	_, err = n.OpenSnapshot(ctx, connect.NewRequest(&cluster.OpenSnapshotRequest{Keyspace: name}))
	check("OpenSnapshot", err)
	_, err = n.CloseSnapshot(ctx, connect.NewRequest(&cluster.CloseSnapshotRequest{Lease: lease}))
	check("CloseSnapshot", err)
	_, err = n.ReadSnapshot(ctx, connect.NewRequest(&cluster.ReadSnapshotRequest{Lease: lease}))
	check("ReadSnapshot", err)
	check("Subscribe", n.Subscribe(ctx, connect.NewRequest(&cluster.SubscribeRequest{Topic: topic}), nil))
	_, err = n.Ack(ctx, connect.NewRequest(&cluster.AckRequest{Topic: topic}))
	check("Ack", err)
	_, err = n.Nack(ctx, connect.NewRequest(&cluster.NackRequest{Topic: topic}))
	check("Nack", err)
	_, err = n.Inspect(ctx, connect.NewRequest(&cluster.InspectRequest{Topic: topic}))
	check("Inspect", err)
	operator := context.WithValue(ctx, callerIdentityKey{}, identity.Identity{Role: identity.OperatorRole, ID: "worker"})
	_, err = n.Control(operator, connect.NewRequest(&cluster.ControlRequest{Topic: &cluster.TopicPartition{Keyspace: "default"}}))
	check("Control", err)
}
