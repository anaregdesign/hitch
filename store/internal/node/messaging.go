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
	if errors.Is(err, mvcc.ErrTxnConflict) {
		// Only the snapshot changed. This is not a stale consumer assignment.
		return rpcError(connect.CodeUnavailable, "messaging revision changed")
	}
	return stateError(err, r)
}

// Only a Relay needs the first gate. VerifySource reads the source
// queue without taking either gate, including on a loopback call.
type partitionGates struct {
	relay, write chan struct{}
}

// ACKs, assignments and retention trims cannot change the last receipt.
// Every new append advances the non-wrapping tail, even after reclamation.
type relayReceipt struct {
	tail            uint64
	count           uint32
	id, digest, key []byte
}

func receiptOf(s *cluster.TopicPartitionState) relayReceipt {
	return relayReceipt{s.Next, s.PendingCount, s.PendingEventId, s.PendingDigest, s.PendingKey}
}

func (r relayReceipt) matches(s *cluster.TopicPartitionState) bool {
	return r.tail == s.Next && r.count == s.PendingCount && bytes.Equal(r.id, s.PendingEventId) &&
		bytes.Equal(r.digest, s.PendingDigest) && bytes.Equal(r.key, s.PendingKey)
}

func (n *Node) partition(ctx context.Context, target *cluster.ShardTarget, topic *cluster.TopicPartition, t *messaging.Topic,
	verify func(relayReceipt) error, update func(*cluster.TopicPartitionState) error) error {
	return n.partitionCommand(ctx, target, topic, t, verify, func(s *cluster.TopicPartitionState, _ *cluster.MessageCommand) error { return update(s) })
}

func (n *Node) partitionCommand(ctx context.Context, target *cluster.ShardTarget, topic *cluster.TopicPartition, t *messaging.Topic,
	verify func(relayReceipt) error, update func(*cluster.TopicPartitionState, *cluster.MessageCommand) error) error {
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
	gates := n.messages.gate(t, topic.Partition)
	if verify != nil {
		select {
		case gates.relay <- struct{}{}:
			defer func() { <-gates.relay }()
		case <-ctx.Done():
			return proposalError(ctx.Err())
		}
	}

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
	var prior relayReceipt
	if verify != nil {
		// Read the receipt BEFORE verifying source authority. Never hold
		// a snapshot handle or the writer gate while waiting on a peer.
		s, err := r.shardState.MessageReceipt(ctx, target, topic.Keyspace, anchor)
		if err != nil {
			return stateError(err, r)
		}
		prior = receiptOf(s)
		if err := verify(prior); err != nil {
			return messageFailure(err)
		}
	}

	select {
	case gates.write <- struct{}{}:
		defer func() { <-gates.write }()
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
	if verify != nil && !prior.matches(state) {
		return rpcError(connect.CodeUnavailable, "messaging receipt changed")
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
		PolicyDigest: state.PolicyDigest, PendingCount: state.PendingCount,
		PendingEventId: state.PendingEventId, PendingKey: state.PendingKey, PendingDigest: state.PendingDigest,
		History: state.History[max(oldest, before.Next)-oldest:],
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

func (n *Node) source(ctx context.Context, target *cluster.ShardTarget, ks string, key []byte) (*cluster.MessageQueue, []byte, uint64, error) {
	r, err := n.routeTarget(target)
	if err != nil {
		return nil, nil, 0, err
	}
	term, err := r.raft.QuorumLeaderTerm(ctx)
	if err != nil {
		return nil, nil, 0, proposalError(err)
	}
	q, digest, err := r.shardState.QueueSnapshot(ctx, target, ks, key)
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
	if len(in.EventId) != 32 || in.Count == 0 || in.Count > messaging.MaxTransferEvents {
		return nil, messageFailure(messaging.ErrInvalid)
	}
	q, digest, term, err := n.source(ctx, in.Target, in.Keyspace, in.Key)
	if err != nil {
		return nil, err
	}
	out := &cluster.VerifySourceResponse{Term: term}
	for i, event := range q.Events {
		if bytes.Equal(in.EventId, event.EventId) {
			out.Pending = true
			if i == 0 && in.Count <= uint32(len(q.Events)) {
				if in.Count > 1 {
					digest, err = messaging.PrefixDigest(q.Events[:in.Count])
					if err != nil {
						return nil, messageFailure(err)
					}
				}
				out.HeadDigest = digest
			}
			break
		}
	}
	return connect.NewResponse(out), nil
}

// Relay verifies both the previous handoff and the new owner's authority
// through quorum-confirmed reads. New key owners inherit every pending row.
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
	if t == nil || len(in.Events) == 0 || len(in.Events) > messaging.MaxTransferEvents || in.Events[0].GetPublication() == nil || in.SourceTerm == 0 {
		return nil, messageFailure(messaging.ErrInvalid)
	}
	head := in.Events[0]
	verify := func(ctx context.Context, remote *storePeer, target *cluster.ShardTarget, key, id []byte, count uint32) (*connect.Response[cluster.VerifySourceResponse], error) {
		request := connect.NewRequest(&cluster.VerifySourceRequest{Target: target, Keyspace: topic.Keyspace, Key: key, EventId: id, Count: count})
		if remote == nil {
			return n.VerifySource(n.storeCaller(ctx), request)
		}
		return remote.messaging.VerifySource(ctx, request)
	}
	out := new(cluster.RelayResponse)
	checkSource := func(prior relayReceipt) error {
		if len(prior.id) > 0 && !bytes.Equal(prior.id, head.EventId) {
			old, err := callTxnOwner(ctx, n, txnMessaging, topic.Keyspace, prior.key, txnOwnerRoute{}, func(ctx context.Context, route *cluster.ShardRoute, remote *storePeer) (*connect.Response[cluster.VerifySourceResponse], error) {
				return verify(ctx, remote, route.Target, prior.key, prior.id, 1)
			})
			if err != nil {
				return err
			}
			if old.Msg.Pending {
				return messaging.ErrFenced
			}
		}
		var remote *storePeer
		if sender != n.cfg.StoreID {
			remote = n.storePeer(sender)
			if remote == nil {
				return messaging.ErrDenied
			}
		}
		proof, err := verify(ctx, remote, in.Source, head.Publication.Key, head.EventId, uint32(len(in.Events)))
		if err != nil {
			return err
		}
		hash, err := messaging.PrefixDigest(in.Events)
		if err != nil {
			return err
		}
		if proof.Msg.Term != in.SourceTerm || !bytes.Equal(proof.Msg.HeadDigest, hash) {
			return messaging.ErrFenced
		}
		return nil
	}
	err = n.partition(ctx, in.Target, topic, t, checkSource, func(s *cluster.TopicPartitionState) error {
		out.Offset, out.Count, err = t.AppendBatch(s, in.Events, true)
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
	q, digest, term, err := n.source(ctx, target, ks, key)
	if err != nil || len(q.Events) == 0 {
		return err
	}
	events := q.Events[:min(len(q.Events), messaging.MaxTransferEvents)]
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
		in := connect.NewRequest(&cluster.RelayRequest{Target: route.Target, Source: target, SourceTerm: term, Topic: topic, Events: events})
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
	err = n.storeMessage(ctx, r, term, &cluster.MessageCommand{
		Target: target, Keyspace: ks, Key: key, ExpectedDigest: digest, RetireCount: count,
		Operation: &cluster.MessageCommand_RetireEventId{RetireEventId: events[0].EventId},
	})
	if err == nil {
		n.relayHandoffs.Add(uint64(count))
	}
	return err
}
