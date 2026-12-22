package node

import (
	"context"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/messaging"
)

func (n *Node) messageTopic(target *cluster.ShardTarget, topic *cluster.TopicPartition) (*messaging.Topic, error) {
	p := n.cfg.Messaging
	if r := n.localReplica(target.GetShardId()); r != nil && r.shardState != nil {
		p = r.shardState.Messaging()
	}
	t := p.Topic(topic.GetKeyspace(), topic.GetTopicId())
	if t == nil || topic.GetPartition() >= t.Partitions {
		return nil, messaging.ErrDenied
	}
	return t, nil
}

// Inspect uses a read barrier without taking the write gate or persisting
// a retention trim. The same snapshot supplies both grants and counters.
func (n *Node) Inspect(ctx context.Context, req *connect.Request[cluster.InspectRequest]) (*connect.Response[cluster.InspectResponse], error) {
	id, err := n.permitSpace(ctx, req.Msg.GetTopic().GetKeyspace(), identity.OperatorRole, identity.CoordinatorRole)
	if err != nil {
		return nil, err
	}
	in := req.Msg
	t, err := n.messageTopic(in.Target, in.Topic)
	// An operator needs one read to discover the current revision before
	// supplying the precondition for Control or Rebalance. No writes use
	// this exception. A consumer must pin any post-bootstrap definition.
	discovery := id.Role == identity.OperatorRole && in.RoutingRevision == 0
	if err == nil && !discovery && !t.MatchesRevision(in.RoutingRevision) {
		err = messaging.ErrFenced
	}
	if err != nil {
		return nil, messageFailure(err)
	}
	if n.cfg.RestoreBackupDir != "" {
		return nil, rpcError(connect.CodeFailedPrecondition, "messaging paused during isolated restore")
	}
	r, err := n.routeTarget(in.Target)
	if err != nil {
		return nil, err
	}
	term, err := r.raft.QuorumLeaderTerm(ctx)
	if err != nil {
		return nil, proposalError(err)
	}
	release, err := reserveHistory(ctx, t)
	if err != nil {
		return nil, err
	}
	defer release()
	raw, _, err := r.shardState.MessageSnapshot(ctx, in.Target, in.Topic.Keyspace, contract.TopicAnchor(in.Topic), true)
	if err != nil {
		return nil, stateError(err, r)
	}
	if !r.raft.StillLeader(term) || !r.shardState.Messaging().Current(t) {
		return nil, rpcError(connect.CodeUnavailable, "messaging authority changed")
	}
	s, err := t.OpenPartition(in.Topic, raw, time.Now().UnixMilli())
	if err != nil {
		return nil, messageFailure(err)
	}
	out, err := t.Inspect(s, in, id.ID, id.Role == identity.OperatorRole)
	if err != nil {
		return nil, messageFailure(err)
	}
	return connect.NewResponse(out), nil
}

func (n *Node) Control(ctx context.Context, req *connect.Request[cluster.ControlRequest]) (*connect.Response[cluster.ControlResponse], error) {
	id, err := n.permitSpace(ctx, req.Msg.GetTopic().GetKeyspace(), identity.OperatorRole)
	if err != nil {
		return nil, err
	}
	in := req.Msg
	t, err := n.messageTopic(in.Target, in.Topic)
	if err == nil && !t.MatchesRevision(in.RoutingRevision) {
		err = messaging.ErrFenced
	}
	if err != nil {
		return nil, messageFailure(err)
	}
	var out *cluster.ControlResponse
	err = n.partition(ctx, in.Target, in.Topic, t, func(s *cluster.TopicPartitionState) error {
		var e error
		out, e = t.Control(s, in, id.ID)
		return e
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(out), nil
}

func (n *Node) Nack(ctx context.Context, req *connect.Request[cluster.NackRequest]) (*connect.Response[cluster.NackResponse], error) {
	id, err := n.permitSpace(ctx, req.Msg.GetTopic().GetKeyspace(), identity.CoordinatorRole)
	if err != nil {
		return nil, err
	}
	in := req.Msg
	t, err := n.messageTopic(in.Target, in.Topic)
	if err != nil {
		return nil, messageFailure(err)
	}
	var out *cluster.NackResponse
	err = n.partition(ctx, in.Target, in.Topic, t, func(s *cluster.TopicPartitionState) error {
		var e error
		out, e = t.Nack(s, in, id.ID)
		return e
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(out), nil
}

func (n *Node) ReleaseAssignment(ctx context.Context, req *connect.Request[cluster.ReleaseAssignmentRequest]) (*connect.Response[cluster.ReleaseAssignmentResponse], error) {
	id, err := n.permitSpace(ctx, req.Msg.GetTopic().GetKeyspace(), identity.CoordinatorRole)
	if err != nil {
		return nil, err
	}
	in := req.Msg
	t, err := n.messageTopic(in.Target, in.Topic)
	if err == nil && !t.MatchesRevision(in.RoutingRevision) {
		err = messaging.ErrFenced
	}
	if err != nil {
		return nil, messageFailure(err)
	}
	err = n.partition(ctx, in.Target, in.Topic, t, func(s *cluster.TopicPartitionState) error {
		return t.ReleaseAssignment(s, in, id.ID)
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.ReleaseAssignmentResponse{}), nil
}
