package node

import (
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

func TestMoveLearnerMissedAddAssignment(t *testing.T) {
	ensureTestPKI(t)
	f := openQualificationCluster(t, "off", false, "default:6d")
	route := f.leader(catalogGroupID).node.catalog.Route(2)
	incarnation := route.Target.ClusterIncarnation
	// The existing voters can commit the learner addition and publish it in
	// Catalog while the destination misses every ADD_LEARNER assignment.
	f.pauseTopologyFor.Store(4)
	f.start(4)
	f.topology(&cluster.SubmitTopologyChangeRequest{
		Id: qualificationChangeID(incarnation, 1),
		Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{RegisterStore: &cluster.StoreEndpoint{
			StoreId: 4, Origin: f.stores[4].origin,
		}},
	})
	move := &cluster.SubmitTopologyChangeRequest{
		Id: qualificationChangeID(incarnation, 2),
		Change: &cluster.SubmitTopologyChangeRequest_MoveReplica{MoveReplica: &cluster.MoveReplica{
			Target: route.Target, SourceReplicaId: route.Replicas[0].ReplicaId, DestinationStoreId: 4,
		}},
	}
	if _, err := f.admin(f.leader(catalogGroupID), f.operator).SubmitTopologyChange(f.ctx, connect.NewRequest(move)); err != nil {
		t.Fatal(err)
	}
	var step *cluster.TopologyStep
	f.wait("Catalog published the learner", func() bool {
		var err error
		step, err = f.leader(catalogGroupID).node.catalog.Assigned(4)
		return err == nil && step.GetId().GetKind() == cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_PROMOTE_LEARNER
	})
	destination := f.stores[4].node
	if destination.localReplica(2) != nil {
		t.Fatal("destination bootstrapped before receiving an assignment")
	}
	mismatched := proto.CloneOf(step)
	mismatched.GetReplacement().Incoming.ReplicaId++
	if report := destination.executeTopology(f.ctx, mismatched); report != nil || destination.localReplica(2) != nil {
		t.Fatal("bootstrapped a learner whose ID did not match the published route")
	}
	if report := destination.executeTopology(f.ctx, step); report != nil {
		t.Fatalf("new learner reported completion: %v", report)
	}
	local := destination.localReplica(2)
	if local == nil || local.replicaID != step.GetReplacement().GetIncoming().GetReplicaId() {
		t.Fatal("first assignment at promotion did not bootstrap the designated learner")
	}
	f.pauseTopologyFor.Store(0)
	f.topology(move)
	updated := f.leader(catalogGroupID).node.catalog.Route(2)
	assigned := findReplicaAssignment(updated, 4)
	if assigned == nil || assigned.Learner || assigned.ReplicaId != local.replicaID ||
		findReplicaAssignment(updated, route.Replicas[0].Store.StoreId) != nil {
		t.Fatalf("unexpected replacement: %v", updated)
	}
	f.wait("incoming voter applied the final membership", func() bool {
		return proto.Equal(local.shardState.Target(), updated.Target)
	})

	// A delayed ADD_LEARNER must not demote the promoted voter. Raft's
	// ConfChangeAddLearnerNode can demote an existing voter.
	add := proto.CloneOf(step)
	add.Id.Kind = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ADD_LEARNER
	add.Source = route
	leader := f.leader(2).node
	report := leader.executeTopology(f.ctx, add)
	state, err := leader.localReplica(2).raft.Status(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := state.Config.Voters.IDs()[local.replicaID]; !ok {
		t.Fatal("stale ADD_LEARNER demoted the incoming voter")
	}
	if report != nil {
		t.Fatal("reported completion of a stale ADD_LEARNER")
	}

	// A delayed promotion assignment must not reopen a retired ID.
	if err := destination.RetireReplica(2, local.replicaID); err != nil {
		t.Fatal(err)
	}
	if report := destination.executeTopology(f.ctx, step); report != nil || destination.localReplica(2) != nil {
		t.Fatal("stale promotion reopened a retired learner")
	}
}
