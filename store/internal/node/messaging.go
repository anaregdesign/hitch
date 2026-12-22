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
		if !r.shardState.Messaging().Current(t) {
			return nil, false, nil, messageFailure(messaging.ErrFenced)
		}
		s, expired, err := t.OpenForUpdate(topic, raw, time.Now().UnixMilli())
		return s, expired, digest, messageFailure(err)
	}

	if verify != nil {
		// Sample receipts and tail before the source check. Never hold
		// a snapshot handle or the writer gate during a peer call.
		s, err := r.shardState.MessageReceipt(ctx, target, topic.Keyspace, anchor)
		if err != nil {
			return stateError(err, r)
		}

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
	if current != r || !r.raft.StillLeader(term) || !r.shardState.Messaging().Current(t) {
		return rpcError(connect.CodeUnavailable, "messaging authority changed")
	}
	// Always start the proposal at the latest applied state. ACKs and
	// lease changes can commit during verification. Reusing the earlier
	// state would lose them. The final CAS covers the entire fresh record.
	release, err := reserveHistory(ctx, t)
	if err != nil {
		return err
	}
	defer release()
	state, expired, digest, err := read()
	if err != nil {
		return err
	}
	// Idle checks, duplicate receipts and repeated ACKs can linearize at
	// the quorum read. An append advances Next. Other transitions only
	// modify Group positions or trim expired history.
	before := proto.CloneOf(&cluster.TopicPartitionState{Next: state.Next, Groups: state.Groups})
	cmd := &cluster.MessageCommand{Target: target, Keyspace: topic.Keyspace, Key: anchor, ExpectedDigest: mvcc.RevisionDigest(digest, t.Revision())}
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
		delta.Lanes = state.Lanes[len(state.Lanes)-1:]
	}
	for i, g := range state.Groups {
		if i >= len(before.Groups) || !proto.Equal(g, before.Groups[i]) {
			delta.Groups = append(delta.Groups, g)
		}
	}
	return oldest, delta
}

func (n *Node) Ack(ctx context.Context, req *connect.Request[cluster.AckRequest]) (*connect.Response[cluster.AckResponse], error) {
	id, err := n.permitSpace(ctx, req.Msg.GetTopic().GetKeyspace(), identity.CoordinatorRole)
	if err != nil {
		return nil, err
	}
	in := req.Msg
	t, err := n.messageTopic(in.Target, in.Topic)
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

func (n *Node) source(ctx context.Context, target *cluster.ShardTarget, ks string, prefixes []*cluster.PrefixRequest) ([]*cluster.MessageQueue, uint64, error) {
	r, err := n.routeTarget(target)
	if err != nil {
		return nil, 0, err
	}
	term, err := r.raft.QuorumLeaderTerm(ctx)
	if err != nil {
		return nil, 0, proposalError(err)
	}
	qs, err := r.shardState.QueuePrefixes(ctx, target, ks, prefixes)
	if err != nil {
		return nil, 0, stateError(err, r)
	}
	return qs, term, nil
}

func (n *Node) VerifySource(ctx context.Context, req *connect.Request[cluster.VerifySourceRequest]) (*connect.Response[cluster.VerifySourceResponse], error) {
	if _, err := permit(ctx, identity.StoreRole); err != nil {
		return nil, err
	}
	in := req.Msg
	var events uint64
	if len(in.Prefixes) == 0 || len(in.Prefixes) > messaging.MaxTransferKeys+messaging.MaxReceipts {
		return nil, messageFailure(messaging.ErrInvalid)
	}
	for _, p := range in.Prefixes {
		events += uint64(p.GetCount())
		if len(p.GetKey()) == 0 || len(p.Key) > 16384 || events > messaging.MaxTransferEvents {
			return nil, messageFailure(messaging.ErrInvalid)
		}
	}
	qs, term, err := n.source(ctx, in.Target, in.Keyspace, in.Prefixes)
	if err != nil {
		return nil, err
	}
	if len(qs) != len(in.Prefixes) {
		return nil, messageFailure(messaging.ErrFenced)
	}
	out := &cluster.VerifySourceResponse{Term: term}
	for i, q := range qs {
		p := &cluster.SourceProof{Owned: q != nil, Generation: q.GetGeneration(), First: q.GetFirst()}
		if count := in.Prefixes[i].Count; count != 0 {
			if q == nil || len(q.Events) != int(count) {
				return nil, messageFailure(messaging.ErrFenced)
			}
			p.HeadDigest, err = messaging.PrefixDigest(q.Events)
			if err != nil {
				return nil, messageFailure(err)
			}
		}
		out.Proofs = append(out.Proofs, p)
	}
	return connect.NewResponse(out), nil
}

func (n *Node) verifyPrefixes(ctx context.Context, remote *storePeer, target *cluster.ShardTarget, ks string, heads []*cluster.PrefixRequest) (*cluster.VerifySourceResponse, error) {
	req := connect.NewRequest(&cluster.VerifySourceRequest{Target: target, Keyspace: ks, Prefixes: heads})
	var res *connect.Response[cluster.VerifySourceResponse]
	var err error
	if remote == nil {
		res, err = n.VerifySource(n.storeCaller(ctx), req)
	} else {
		res, err = remote.messaging.VerifySource(ctx, req)
	}
	if err != nil {
		return nil, err
	}
	if len(res.Msg.Proofs) != len(heads) {
		return nil, messaging.ErrFenced
	}
	return res.Msg, nil
}

// Verify all payloads and gather retirement evidence at the same cut.
// Most collections need no cross-owner lookup. After a split, query a
// foreign owner only when we cannot make progress without its receipts.
func (n *Node) verifyOffer(ctx context.Context, remote *storePeer, in *cluster.RelayRequest, s *cluster.TopicPartitionState) ([]*cluster.LaneRef, error) {
	ks := in.Topic.Keyspace
	var heads []*cluster.PrefixRequest
	proofs := make(map[string]*cluster.SourceProof)
	for _, b := range in.Batches {
		heads = append(heads, &cluster.PrefixRequest{Key: b.Key, Count: uint32(len(b.Events))})
		proofs[string(b.Key)] = nil
	}
	for _, l := range s.Lanes {
		for _, p := range l.Prefixes {
			if _, seen := proofs[string(p.Key)]; !seen {
				heads = append(heads, &cluster.PrefixRequest{Key: p.Key})
				proofs[string(p.Key)] = nil
			}
		}
	}
	result, err := n.verifyPrefixes(ctx, remote, in.Source, ks, heads)
	if err != nil {
		return nil, err
	}
	if result.Term != in.SourceTerm {
		return nil, messaging.ErrFenced
	}
	var unknown []*cluster.PrefixRequest
	for i, h := range heads {
		p := result.Proofs[i]
		proofs[string(h.Key)] = p
		if h.Count == 0 {
			if !p.GetOwned() {
				unknown = append(unknown, h)
			}
			continue
		}
		b := in.Batches[i]
		digest, err := messaging.PrefixDigest(b.Events)
		if err != nil || !p.GetOwned() || p.Generation != b.Generation || p.First != b.First || !bytes.Equal(digest, p.HeadDigest) {
			return nil, messaging.ErrFenced
		}
	}
	refs := messaging.Collectible(s, proofs)
	for len(unknown) > 0 && messaging.NeedsSpace(s, in.Batches, refs) {
		// Query all remaining keys at this owner together. Ownership, even of
		// the route key, can change between the hint and the quorum read.
		group, err := callTxnOwner(ctx, n, txnMessaging, ks, unknown[0].Key, txnOwnerRoute{}, func(ctx context.Context, route *cluster.ShardRoute, peer *storePeer) (*cluster.VerifySourceResponse, error) {
			group, err := n.verifyPrefixes(ctx, peer, route.Target, ks, unknown)
			if err == nil && !group.Proofs[0].GetOwned() {
				return nil, messaging.ErrFenced
			}
			return group, err
		})
		if err != nil {
			unknown = unknown[1:]
			continue
		}
		rest := unknown[:0]
		for i, h := range unknown {
			if p := group.Proofs[i]; p.GetOwned() {
				proofs[string(h.Key)] = p
			} else {
				rest = append(rest, h)
			}
		}
		unknown = rest
		refs = messaging.Collectible(s, proofs)
	}
	return refs, nil
}

// Relay verifies source authority outside writer admission. The
// destination CAS then publishes exactly one ordered interval, even for
// a mixed offer containing previously accepted keys.
func (n *Node) Relay(ctx context.Context, req *connect.Request[cluster.RelayRequest]) (*connect.Response[cluster.RelayResponse], error) {
	caller, err := permit(ctx, identity.StoreRole)
	if err != nil {
		return nil, err
	}
	sender, ok := caller.StoreID()
	if !ok {
		return nil, messageFailure(messaging.ErrDenied)
	}
	var remote *storePeer
	if sender != n.cfg.StoreID {
		remote = n.storePeer(sender)
		// After a move, non-seed Stores need not have shared a replica.
		// Resolve only authenticated Catalog endpoints. VerifySource still
		// checks the actual prefix under the claimed term before any write.
		if remote == nil && len(req.Msg.Batches) > 0 {
			ks, key := req.Msg.GetTopic().GetKeyspace(), req.Msg.Batches[0].GetKey()
			pos := mvcc.PhysicalPosition(ks, key)
			if !mvcc.ValidPhysicalPosition(pos) {
				return nil, messageFailure(messaging.ErrInvalid)
			}
			route, err := n.lookupTxnRoute(ctx, pos)
			if err != nil {
				return nil, err
			}
			if !proto.Equal(route.Target, req.Msg.Source) {
				return nil, messageFailure(messaging.ErrFenced)
			}
			for _, replica := range route.Replicas {
				if !replica.Learner && replica.Store.StoreId == sender {
					remote = n.storePeer(sender)
					break
				}
			}
		}
		if remote == nil {
			return nil, messageFailure(messaging.ErrDenied)
		}
	}
	in := req.Msg
	topic := in.Topic
	t, err := n.messageTopic(in.Target, topic)
	if err != nil {
		return nil, messageFailure(err)
	}
	if t == nil || in.SourceTerm == 0 || in.Source == nil || t.ValidateOffer(topic, in.Batches) != nil {
		return nil, messageFailure(messaging.ErrInvalid)
	}
	var sample *cluster.TopicPartitionState
	var refs []*cluster.LaneRef
	verify := func(prior *cluster.TopicPartitionState) error {
		sample = prior
		var err error
		refs, err = n.verifyOffer(ctx, remote, in, prior)
		return err
	}
	out := new(cluster.RelayResponse)
	err = n.partitionCommand(ctx, in.Target, topic, t, verify, func(s *cluster.TopicPartitionState, cmd *cluster.MessageCommand) error {
		if !messaging.Recheck(sample, s, in.Batches) {
			return rpcError(connect.CodeUnavailable, "producer progress reclaimed during verification")
		}
		// Skip obsolete collection plans. Never apply old evidence to a
		// replacement that happens to occupy the same slot.
		var forget []*cluster.LaneRef
		for _, l := range s.Lanes {
			for _, ref := range refs {
				if l.Slot == ref.Slot && l.Sequence == ref.Sequence {
					forget = append(forget, ref)
					break
				}
			}
		}
		before := s.Next
		receipts, err := t.Transfer(s, in.Batches, forget)
		if err != nil {
			return err
		}
		if s.Next != before {
			cmd.ForgetLanes = forget
		}
		out.Receipts = receipts
		return nil
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(out), nil
}
func (n *Node) relayHead(ctx context.Context, r *raftReplica, target *cluster.ShardTarget, keys [][]byte, topic *cluster.TopicPartition) error {
	ks := topic.Keyspace
	heads := make([]*cluster.PrefixRequest, len(keys))
	for i, key := range keys {
		heads[i] = &cluster.PrefixRequest{Key: key, Count: messaging.MaxTransferEvents}
	}
	queues, term, err := n.source(ctx, target, ks, heads)
	if err != nil {
		return err
	}
	var batches []*cluster.SourcePrefix
	for i, q := range queues {
		events := q.Events
		for j, e := range events {
			if e.Publication.TopicId != topic.TopicId {
				events = events[:j]
				break
			}
		}
		if len(events) > 0 {
			batches = append(batches, &cluster.SourcePrefix{Key: keys[i], Generation: q.Generation, First: q.First, Events: events})
		}
	}
	if len(batches) == 0 {
		return messaging.ErrFenced
	}
	resp, err := callTxnOwner(ctx, n, txnMessaging, ks, contract.TopicAnchor(topic), txnOwnerRoute{}, func(ctx context.Context, route *cluster.ShardRoute, remote *storePeer) (*connect.Response[cluster.RelayResponse], error) {
		in := connect.NewRequest(&cluster.RelayRequest{Target: route.Target, Source: target, SourceTerm: term, Topic: topic, Batches: batches})
		if remote == nil {
			return n.Relay(n.storeCaller(ctx), in)
		}
		return remote.messaging.Relay(ctx, in)
	})
	if err != nil {
		return err
	}
	count, err := messaging.CheckReceipts(batches, resp.Msg.Receipts)
	if err != nil {
		return err
	}
	retire := &cluster.MessageCommand{Target: target, Keyspace: ks, Operation: &cluster.MessageCommand_Retire{
		Retire: &cluster.RetireBatch{Prefixes: resp.Msg.Receipts},
	}}
	err = n.storeMessage(ctx, r, term, retire)
	if errors.Is(err, mvcc.ErrStaleMessageTimestamp) {
		err = n.storeMessage(ctx, r, term, retire)
	}
	if err == nil {
		n.relayHandoffs.Add(count)
	}
	return err
}
