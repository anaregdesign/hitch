package node

import (
	"bytes"
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func messageFailure(err error) error {
	switch {
	case errors.Is(err, messaging.ErrExpired):
		return rpcError(connect.CodeOutOfRange, "requested message history expired")
	case errors.Is(err, messaging.ErrDenied):
		return rpcError(connect.CodePermissionDenied, "messaging permission denied")
	case errors.Is(err, messaging.ErrInvalid):
		return rpcError(connect.CodeInvalidArgument, "invalid messaging request")
	case errors.Is(err, messaging.ErrFenced):
		return rpcError(connect.CodeAborted, "stale messaging owner or position")
	case errors.Is(err, messaging.ErrFull):
		return rpcError(connect.CodeResourceExhausted, "message or credit limit")
	default:
		return err
	}
}

func (n *Node) storeMessage(ctx context.Context, r *raftReplica, term uint64, c *cluster.MessageCommand) error {
	if c.EffectAck != nil {
		finish, err := n.admitWrite(r.shardState, proto.Size(c))
		if err != nil {
			return err
		}
		defer finish()
	}
	allocate := n.allocateRange
	if n.cfg.ClockUncertaintyMicros != 0 {
		allocate = n.localTimeRange
	}
	ts, err := allocate(ctx, 1, r.shardState.FenceFloor())
	if err != nil {
		return err
	}
	c.CommitTs = ts
	cmd, err := mvcc.MessageCommand(c)
	if err != nil {
		return stateError(err, r)
	}
	outcome, err := r.raft.ProposeIfTerm(ctx, term, cmd)
	if err != nil {
		return proposalError(err)
	}
	err = mvcc.CheckOutcome(outcome)
	if errors.Is(err, mvcc.ErrAckCondition) || errors.Is(err, mvcc.ErrAckPlacement) {
		return rpcError(connect.CodeFailedPrecondition, err.Error())
	}
	if errors.Is(err, mvcc.ErrStaleMessageTimestamp) {
		// Definitive rejection of this timestamp only. The source can
		// submit the same conditional retirement with a new timestamp.
		return err
	}
	if errors.Is(err, mvcc.ErrTxnConflict) {
		// Only the snapshot changed. This is not a stale consumer assignment.
		return rpcError(connect.CodeUnavailable, "messaging revision changed")
	}
	return stateError(err, r)
}

func (n *Node) partition(ctx context.Context, target *cluster.ShardTarget, topic *cluster.TopicPartition, t *messaging.Topic,
	update func(*cluster.TopicPartitionState) error) error {
	return n.partitionCommand(ctx, target, topic, t, nil, func(s *cluster.TopicPartitionState, _ *cluster.MessageCommand) error { return update(s) })
}

func (n *Node) partitionCommand(ctx context.Context, target *cluster.ShardTarget, topic *cluster.TopicPartition, t *messaging.Topic,
	verify func(*cluster.TopicPartitionState) error, update func(*cluster.TopicPartitionState, *cluster.MessageCommand) error) error {
	// Preserve the exact cut throughout isolated restore and inspection.
	if n.cfg.RestoreBackupDir != "" {
		return rpcError(connect.CodeFailedPrecondition, "messaging paused during isolated restore")
	}
	r, err := n.routeTarget(target)
	if err != nil {
		return err
	}
	if topic.Partition >= t.Partitions {
		return messageFailure(messaging.ErrInvalid)
	}
	gate := n.messages.gate(t, topic.Partition)
	// A read barrier is independent of writer admission. The local
	// snapshot below must include at least this confirmed prefix.
	term, err := r.raft.QuorumLeaderTerm(ctx)
	if err != nil {
		return proposalError(err)
	}
	anchor := contract.TopicAnchor(topic)
	read := func() (*cluster.TopicPartitionState, bool, []byte, error) {
		raw, digest, err := r.shardState.MessageSnapshot(ctx, target, topic.Keyspace, anchor, true)
		if err != nil {
			return nil, false, nil, stateError(err, r)
		}
		s, expired, err := t.OpenForUpdate(topic, raw, time.Now().UnixMilli())
		return s, expired, digest, messageFailure(err)
	}
	var fence uint64
	if verify != nil {
		// Sample the GC fence before verifying source authority. Never hold
		// a snapshot handle or the writer gate while waiting on a peer.
		s, err := r.shardState.MessageReceipt(ctx, target, topic.Keyspace, anchor)
		if err != nil {
			return stateError(err, r)
		}
		fence = s.ReclaimedAt
		if err := verify(s); err != nil {
			return messageFailure(err)
		}
	}

	select {
	case gate <- struct{}{}:
		defer func() { <-gate }()
	case <-ctx.Done():
		return proposalError(ctx.Err())
	}
	if err := ctx.Err(); err != nil {
		return proposalError(err)
	}
	current, err := n.routeTarget(target)
	if err != nil {
		return err
	}
	if current != r || !r.raft.StillLeader(term) {
		return rpcError(connect.CodeUnavailable, "messaging authority changed")
	}
	// Always start the proposal at the latest applied state. ACKs and
	// lease changes can commit during verification. Reusing the earlier
	// state would lose them. The final CAS covers the entire fresh record.
	state, expired, digest, err := read()
	if err != nil {
		return err
	}
	if verify != nil && state.ReclaimedAt != fence {
		return rpcError(connect.CodeUnavailable, "producer progress reclaimed during verification")
	}
	// Idle checks, duplicate receipts and repeated ACKs can linearize at
	// the quorum read. An append advances Next. Other transitions only
	// modify Group positions or trim expired history.
	before := proto.CloneOf(&cluster.TopicPartitionState{Next: state.Next, Groups: state.Groups})
	cmd := &cluster.MessageCommand{Target: target, Keyspace: topic.Keyspace, Key: anchor, ExpectedDigest: digest}
	if err := update(state, cmd); err != nil {
		return messageFailure(err)
	}
	if !expired && proto.Equal(before, &cluster.TopicPartitionState{Next: state.Next, Groups: state.Groups}) {
		return nil
	}
	oldest, delta := partitionDelta(before, state)
	cmd.Oldest, cmd.Operation = oldest, &cluster.MessageCommand_Topic{Topic: delta}
	return n.storeMessage(ctx, r, term, cmd)
}

// Positions have stable insertion slots. The revision CAS binds the
// surviving prefix and every unchanged Group to the leader's preimage.
func partitionDelta(before, state *cluster.TopicPartitionState) (uint64, *cluster.TopicPartitionState) {
	oldest := state.Next - uint64(len(state.History))
	delta := &cluster.TopicPartitionState{
		Topic: state.Topic, Next: state.Next, NowMillis: state.NowMillis,
		PolicyDigest: state.PolicyDigest, ReclaimedAt: state.ReclaimedAt,
		History: state.History[max(oldest, before.Next)-oldest:],
	}
	if state.Next > before.Next {
		delta.Producers = state.Producers[len(state.Producers)-1:]
	}
	for i, g := range state.Groups {
		if i >= len(before.Groups) || !proto.Equal(g, before.Groups[i]) {
			delta.Groups = append(delta.Groups, g)
		}
	}
	return oldest, delta
}

func (n *Node) Ack(ctx context.Context, req *connect.Request[cluster.AckRequest]) (*connect.Response[cluster.AckResponse], error) {
	id, err := permit(ctx, identity.CoordinatorRole)
	if err != nil {
		return nil, err
	}
	in := req.Msg
	t, err := n.messageTopic(in.Topic)
	if err != nil {
		return nil, messageFailure(err)
	}
	var out *cluster.AckResponse
	err = n.partitionCommand(ctx, in.Target, in.Topic, t, nil, func(s *cluster.TopicPartitionState, cmd *cluster.MessageCommand) error {
		if _, e := t.Access(s, in.Group, id.ID, in.Consumer); e != nil {
			return e
		}
		before := messaging.FindGroup(s, in.Group).GetNext()
		var e error
		out, e = t.Ack(s, in, id.ID)
		if e == nil && in.Effects != nil && out.NextOffset > before {
			cmd.EffectAck, cmd.EffectPrincipal = in, id.ID
		}
		return e
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(out), nil
}

func (n *Node) source(ctx context.Context, target *cluster.ShardTarget, ks string, key []byte, count uint32) (*cluster.MessageQueue, []byte, uint64, error) {
	r, err := n.routeTarget(target)
	if err != nil {
		return nil, nil, 0, err
	}
	term, err := r.raft.QuorumLeaderTerm(ctx)
	if err != nil {
		return nil, nil, 0, proposalError(err)
	}
	q, digest, err := r.shardState.QueuePrefix(ctx, target, ks, key, count)
	if err != nil {
		return nil, nil, 0, stateError(err, r)
	}
	return q, digest, term, nil
}

func (n *Node) VerifySource(ctx context.Context, req *connect.Request[cluster.VerifySourceRequest]) (*connect.Response[cluster.VerifySourceResponse], error) {
	if _, err := permit(ctx, identity.StoreRole); err != nil {
		return nil, err
	}
	in := req.Msg
	if in.Count > messaging.MaxTransferEvents {
		return nil, messageFailure(messaging.ErrInvalid)
	}
	q, digest, term, err := n.source(ctx, in.Target, in.Keyspace, in.Key, in.Count)
	if err != nil {
		return nil, err
	}
	out := &cluster.VerifySourceResponse{Term: term, Generation: q.Generation, First: q.First}
	if in.Count != 0 && in.Count <= uint32(len(q.Events)) {
		if in.Count > 1 {
			digest, err = messaging.PrefixDigest(q.Events[:in.Count])
			if err != nil {
				return nil, messageFailure(err)
			}
		}
		out.HeadDigest = digest
	}
	return connect.NewResponse(out), nil
}

// Relay verifies the current source head without holding the partition
// writer gate. A different producer needs no knowledge of this handoff.
func (n *Node) Relay(ctx context.Context, req *connect.Request[cluster.RelayRequest]) (*connect.Response[cluster.RelayResponse], error) {
	caller, err := permit(ctx, identity.StoreRole)
	if err != nil {
		return nil, err
	}
	sender, ok := caller.StoreID()
	if !ok {
		return nil, messageFailure(messaging.ErrDenied)
	}
	in := req.Msg
	topic := in.Topic
	t := n.cfg.Messaging.Topic(topic.GetKeyspace(), topic.GetTopicId())
	if t == nil || len(in.Events) == 0 || len(in.Events) > messaging.MaxTransferEvents || len(in.Events[0].GetPublication().GetKey()) == 0 || in.SourceTerm == 0 || in.Generation == 0 {
		return nil, messageFailure(messaging.ErrInvalid)
	}
	key := in.Events[0].Publication.Key
	verify := func(ctx context.Context, remote *storePeer, target *cluster.ShardTarget, key []byte, count uint32) (*connect.Response[cluster.VerifySourceResponse], error) {
		request := connect.NewRequest(&cluster.VerifySourceRequest{Target: target, Keyspace: topic.Keyspace, Key: key, Count: count})
		if remote == nil {
			return n.VerifySource(n.storeCaller(ctx), request)
		}
		return remote.messaging.VerifySource(ctx, request)
	}
	out := new(cluster.RelayResponse)
	var victims []*cluster.ProducerProgress
	checkSource := func(prior *cluster.TopicPartitionState) error {
		var remote *storePeer
		if sender != n.cfg.StoreID {
			remote = n.storePeer(sender)
			if remote == nil {
				return messaging.ErrDenied
			}
		}
		proof, err := verify(ctx, remote, in.Source, key, uint32(len(in.Events)))
		if err != nil {
			return err
		}
		hash, err := messaging.PrefixDigest(in.Events)
		if err != nil {
			return err
		}
		if proof.Msg.Term != in.SourceTerm || proof.Msg.Generation != in.Generation ||
			proof.Msg.First != in.First || !bytes.Equal(proof.Msg.HeadDigest, hash) {
			return messaging.ErrFenced
		}
		victims, err = messaging.PlanReclaim(prior, key, func(p *cluster.ProducerProgress) bool {
			// A lookup failure proves nothing. Only the current queue owner
			// can prove a record no longer protects a pending prefix.
			old, err := callTxnOwner(ctx, n, txnMessaging, topic.Keyspace, p.Key, txnOwnerRoute{}, func(ctx context.Context, route *cluster.ShardRoute, remote *storePeer) (*connect.Response[cluster.VerifySourceResponse], error) {
				return verify(ctx, remote, route.Target, p.Key, 0)
			})
			return err == nil && (old.Msg.Generation == 0 && old.Msg.First == 0 ||
				messaging.Past(p, old.Msg.Generation, old.Msg.First))
		})
		return err
	}
	err = n.partitionCommand(ctx, in.Target, topic, t, checkSource, func(s *cluster.TopicPartitionState, cmd *cluster.MessageCommand) error {
		forget, err := messaging.Reclaim(s, key, victims)
		if err != nil {
			return err
		}
		out.Offset, out.Count, err = t.AppendBatch(s, in.Events, in.Generation, in.First)
		if err == nil && len(forget) != 0 {
			s.ReclaimedAt, cmd.ForgetProducers = s.Next, forget
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(out), nil
}

func (n *Node) relayHead(ctx context.Context, r *raftReplica, target *cluster.ShardTarget, address []byte, topic *cluster.TopicPartition) error {
	ks, key, ok := mvcc.SplitPhysicalPosition(address)
	if !ok {
		return messaging.ErrInvalid
	}
	q, digest, term, err := n.source(ctx, target, ks, key, messaging.MaxTransferEvents)
	if err != nil || len(q.Events) == 0 {
		return err
	}
	events := q.Events
	for i, event := range events {
		if event.Publication.TopicId != topic.TopicId {
			events = events[:i]
			break
		}
	}
	if len(events) == 0 {
		// The scheduling hint raced a retirement. Rescan the current owner.
		return messaging.ErrFenced
	}
	resp, err := callTxnOwner(ctx, n, txnMessaging, ks, contract.TopicAnchor(topic), txnOwnerRoute{}, func(ctx context.Context, route *cluster.ShardRoute, remote *storePeer) (*connect.Response[cluster.RelayResponse], error) {
		in := connect.NewRequest(&cluster.RelayRequest{Target: route.Target, Source: target, SourceTerm: term, Topic: topic, Events: events, Generation: q.Generation, First: q.First})
		if remote == nil {
			return n.Relay(n.storeCaller(ctx), in)
		}
		return remote.messaging.Relay(ctx, in)
	})
	if err != nil {
		return err
	}
	count := resp.Msg.Count
	if count == 0 || count > uint32(len(events)) {
		return messaging.ErrInvalid
	}
	if count > 1 {
		digest, err = messaging.PrefixDigest(events[:count])
		if err != nil {
			return err
		}
	}
	retire := &cluster.MessageCommand{
		Generation: q.Generation, First: q.First,
		Target: target, Keyspace: ks, Key: key, ExpectedDigest: digest, RetireCount: count,
		Operation: &cluster.MessageCommand_RetireEventId{RetireEventId: events[0].EventId},
	}
	err = n.storeMessage(ctx, r, term, retire)
	if errors.Is(err, mvcc.ErrStaleMessageTimestamp) {
		err = n.storeMessage(ctx, r, term, retire)
	}
	if err == nil {
		n.relayHandoffs.Add(uint64(count))
	}
	return err
}
