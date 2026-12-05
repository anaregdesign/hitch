package node

import (
	"context"
	"slices"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func (n *Node) moveReplica(ctx context.Context, step *cluster.TopologyStep, local *raftReplica) bool {
	move := step.GetReplacement()
	if move.GetIncoming().GetStore() == nil {
		return false
	}
	shardID := step.Source.Target.ShardId
	incomingReplicaID := move.Incoming.ReplicaId
	stage := step.Id.Kind
	planned := proto.CloneOf(step.Source)
	if stage == cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ADD_LEARNER {
		learner := proto.CloneOf(move.Incoming)
		learner.Learner = true
		planned.Replicas = append(planned.Replicas, learner)
		if err := n.updateRoutePeers(planned); err != nil {
			return false
		}
		if local == nil && learner.Store.StoreId == n.cfg.StoreID {
			_, err := n.assignShardReplica(planned, nil, true)
			if err != nil {
				return false
			}
			local = n.localReplica(shardID)
		}
	}
	if local == nil || !local.raft.IsLeader() {
		return false
	}
	state, err := local.raft.Status(ctx)
	if err != nil {
		return false
	}
	membership := state.Config
	voters := membership.Voters.IDs()
	if stage == cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_TRANSFER_LEADERSHIP {
		if incomingReplicaID != local.replicaID {
			if _, ok := voters[incomingReplicaID]; ok {
				_ = local.raft.TransferLeader(ctx, incomingReplicaID)
			}
			return false
		}
		_, err := local.raft.Propose(ctx, nil)
		return err == nil
	}
	switch stage {
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ADD_LEARNER:
		if _, ok := membership.Learners[incomingReplicaID]; !ok {
			if !proposeMembership(ctx, local, incomingReplicaID, raftpb.ConfChangeAddLearnerNode) {
				return false
			}
		}
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_PROMOTE_LEARNER:
		if _, ok := voters[incomingReplicaID]; !ok {
			added := &cluster.TopologyStepId{Change: step.Id.Change, Kind: cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ADD_LEARNER}
			required, err := local.shardState.StepIndex(added)
			progress, ok := state.Progress[incomingReplicaID]
			if err != nil || required == 0 || !ok || progress.Match < required {
				return false
			}
			if !proposeMembership(ctx, local, incomingReplicaID, raftpb.ConfChangeAddNode) {
				return false
			}
		}
		for _, replica := range planned.Replicas {
			if replica.ReplicaId == incomingReplicaID {
				replica.Learner = false
			}
		}
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_REMOVE_VOTER:
		if incomingReplicaID != local.replicaID {
			_ = local.raft.TransferLeader(ctx, incomingReplicaID)
			return false
		}
		if _, ok := voters[move.OutgoingReplicaId]; ok {
			if _, err := local.raft.Propose(ctx, nil); err != nil {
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
	index, err := local.shardState.StepIndex(step.Id)
	if err != nil {
		return false
	}
	if index == 0 {
		command, err := mvcc.SetTargetCommand(step.Source.Target, planned.Target, step.Id)
		if err != nil || !proposeTopology(ctx, local, command) {
			return false
		}
	}
	if stage == cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ADD_LEARNER {
		index, err = local.shardState.StepIndex(step.Id)
		if err != nil || local.raft.EnsureCheckpoint(ctx, index) != nil {
			return false
		}
	}
	return n.ObserveRoute(planned) == nil
}

func proposeMembership(ctx context.Context, local *raftReplica, replica uint64, change raftpb.ConfChangeType) bool {
	return local.raft.Change(ctx, &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{Type: change.Enum(), NodeId: proto.Uint64(replica)}},
	}) == nil
}
