package node

import (
	"context"
	"slices"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func (n *Node) moveReplica(ctx context.Context, step *cluster.TopologyStep, local *shard) bool {
	move := step.GetReplacement()
	if move.GetIncoming().GetStore() == nil {
		return false
	}
	groupID := step.Source.Target.ShardId
	incoming := move.Incoming.ReplicaId
	stage := step.Id.Kind
	planned := proto.CloneOf(step.Source)
	if stage == cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ADD_LEARNER {
		learner := proto.CloneOf(move.Incoming)
		learner.Learner = true
		planned.Replicas = append(planned.Replicas, learner)
		if err := n.UpdatePeers(planned); err != nil {
			return false
		}
		if local == nil && learner.Store.StoreId == n.cfg.StoreID {
			_, err := n.OpenDataReplica(planned, nil, true)
			if err != nil {
				return false
			}
			local = n.Group(groupID)
		}
	}
	if local == nil || !local.group.IsLeader() {
		return false
	}
	state, err := local.group.Status(ctx)
	if err != nil {
		return false
	}
	membership := state.Config
	voters := membership.Voters.IDs()
	if stage == cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_TRANSFER_LEADERSHIP {
		if incoming != local.replicaID {
			if _, ok := voters[incoming]; ok {
				_ = local.group.TransferLeader(ctx, incoming)
			}
			return false
		}
		_, err := local.group.Propose(ctx, nil)
		return err == nil
	}
	switch stage {
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ADD_LEARNER:
		if _, ok := membership.Learners[incoming]; !ok {
			if !proposeMembership(ctx, local, incoming, raftpb.ConfChangeAddLearnerNode) {
				return false
			}
		}
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_PROMOTE_LEARNER:
		if _, ok := voters[incoming]; !ok {
			added := &cluster.TopologyStepId{Change: step.Id.Change, Kind: cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ADD_LEARNER}
			required, err := local.data.StepIndex(added)
			progress, ok := state.Progress[incoming]
			if err != nil || required == 0 || !ok || progress.Match < required {
				return false
			}
			if !proposeMembership(ctx, local, incoming, raftpb.ConfChangeAddNode) {
				return false
			}
		}
		for _, replica := range planned.Replicas {
			if replica.ReplicaId == incoming {
				replica.Learner = false
			}
		}
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_REMOVE_VOTER:
		if incoming != local.replicaID {
			_ = local.group.TransferLeader(ctx, incoming)
			return false
		}
		if _, ok := voters[move.OutgoingReplicaId]; ok {
			if _, err := local.group.Propose(ctx, nil); err != nil {
				return false
			}
			if !proposeMembership(ctx, local, move.OutgoingReplicaId, raftpb.ConfChangeRemoveNode) {
				return false
			}
		}
		planned.Replicas = slices.DeleteFunc(planned.Replicas, func(replica *cluster.ShardReplica) bool {
			return replica.ReplicaId == move.OutgoingReplicaId
		})
	default:
		return false
	}
	planned.Target.MembershipVersion++
	command, err := mvcc.SetTargetCommand(step.Source.Target, planned.Target, step.Id)
	if err != nil || !proposeTopology(ctx, local, command) {
		return false
	}
	if stage == cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ADD_LEARNER && local.group.ForceSnapshot(ctx) != nil {
		return false
	}
	return n.ObserveRoute(planned) == nil
}

func proposeMembership(ctx context.Context, local *shard, replica uint64, change raftpb.ConfChangeType) bool {
	return local.group.Change(ctx, &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{Type: change.Enum(), NodeId: proto.Uint64(replica)}},
	}) == nil
}
