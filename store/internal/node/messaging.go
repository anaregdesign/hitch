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
	ts, err := n.allocateRange(ctx, 1, r.shardState.FenceFloor())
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
	id, digest, key []byte
}

func receiptOf(s *cluster.TopicPartitionState) relayReceipt {
	return relayReceipt{s.Next, s.PendingEventId, s.PendingDigest, s.PendingKey}
}

func (r relayReceipt) matches(s *cluster.TopicPartitionState) bool {
	return r.tail == s.Next && bytes.Equal(r.id, s.PendingEventId) &&
		bytes.Equal(r.digest, s.PendingDigest) && bytes.Equal(r.key, s.PendingKey)
}

func (n *Node) partition(ctx context.Context, target *cluster.ShardTarget, topic *cluster.TopicPartition, t *messaging.Topic,
	verify func(relayReceipt) error, update func(*cluster.TopicPartitionState) error) error {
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
		s, _, _, err := read()
		if err != nil {
			return err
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
	if err := update(state); err != nil {
		return messageFailure(err)
	}
	if !expired && proto.Equal(before, &cluster.TopicPartitionState{Next: state.Next, Groups: state.Groups}) {
		return nil
	}
	return n.storeMessage(ctx, r, term, &cluster.MessageCommand{Target: target, Keyspace: topic.Keyspace, Key: anchor, ExpectedDigest: digest, Operation: &cluster.MessageCommand_Topic{Topic: state}})
}

func (n *Node) Ack(ctx context.Context, req *connect.Request[cluster.AckRequest]) (*connect.Response[cluster.AckResponse], error) {
	id, err := permit(ctx, identity.CoordinatorRole)
	if err != nil {
		return nil, err
	}
	in := req.Msg
	t, err := n.cfg.Messaging.Authorize(in.Topic, in.Group, id.ID)
	if err != nil {
		return nil, messageFailure(err)
	}
	var out *cluster.AckResponse
	err = n.partition(ctx, in.Target, in.Topic, t, nil, func(s *cluster.TopicPartitionState) error {
		var e error
		out, e = t.Ack(s, in, id.ID)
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
	if len(in.EventId) != 32 {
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
			if i == 0 {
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
	if t == nil || in.Event.GetPublication() == nil || in.SourceTerm == 0 {
		return nil, messageFailure(messaging.ErrInvalid)
	}
	verify := func(ctx context.Context, remote *storePeer, target *cluster.ShardTarget, key, id []byte) (*connect.Response[cluster.VerifySourceResponse], error) {
		request := connect.NewRequest(&cluster.VerifySourceRequest{Target: target, Keyspace: topic.Keyspace, Key: key, EventId: id})
		if remote == nil {
			return n.VerifySource(n.storeCaller(ctx), request)
		}
		return remote.messaging.VerifySource(ctx, request)
	}
	out := new(cluster.RelayResponse)
	checkSource := func(prior relayReceipt) error {
		if len(prior.id) > 0 && !bytes.Equal(prior.id, in.Event.EventId) {
			old, err := callTxnOwner(ctx, n, txnMessaging, topic.Keyspace, prior.key, txnOwnerRoute{}, func(ctx context.Context, route *cluster.ShardRoute, remote *storePeer) (*connect.Response[cluster.VerifySourceResponse], error) {
				return verify(ctx, remote, route.Target, prior.key, prior.id)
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
		proof, err := verify(ctx, remote, in.Source, in.Event.Publication.Key, in.Event.EventId)
		if err != nil {
			return err
		}
		hash, err := messaging.Fingerprint(in.Event)
		if err != nil {
			return err
		}
		if proof.Msg.Term != in.SourceTerm || !bytes.Equal(proof.Msg.HeadDigest, hash) {
			return messaging.ErrFenced
		}
		return nil
	}
	err = n.partition(ctx, in.Target, topic, t, checkSource, func(s *cluster.TopicPartitionState) error {
		out.Offset, err = t.Append(s, in.Event, true)
		return err
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(out), nil
}

func (n *Node) relayHead(ctx context.Context, r *raftReplica, target *cluster.ShardTarget, address []byte, progress *relayProgress) error {
	ks, key, ok := mvcc.SplitPhysicalPosition(address)
	if !ok {
		return messaging.ErrInvalid
	}
	q, digest, term, err := n.source(ctx, target, ks, key)
	if err != nil || len(q.Events) == 0 {
		return err
	}
	event := q.Events[0]
	progress.oldest = earlierAdmission(progress.oldest, event.SourceUnixMillis)
	t := n.cfg.Messaging.Topic(ks, event.Publication.TopicId)
	if t == nil {
		return messaging.ErrDenied
	}
	topic := t.Route(key)
	_, err = callTxnOwner(ctx, n, txnMessaging, ks, contract.TopicAnchor(topic), txnOwnerRoute{}, func(ctx context.Context, route *cluster.ShardRoute, remote *storePeer) (*connect.Response[cluster.RelayResponse], error) {
		in := connect.NewRequest(&cluster.RelayRequest{Target: route.Target, Source: target, SourceTerm: term, Topic: topic, Event: event})
		if remote == nil {
			return n.Relay(n.storeCaller(ctx), in)
		}
		return remote.messaging.Relay(ctx, in)
	})
	if err != nil {
		return err
	}
	err = n.storeMessage(ctx, r, term, &cluster.MessageCommand{Target: target, Keyspace: ks, Key: key, ExpectedDigest: digest, Operation: &cluster.MessageCommand_RetireEventId{RetireEventId: event.EventId}})
	if err == nil {
		progress.advanced = true
		n.relayHandoffs.Add(1)
	}
	return err
}

type relayProgress struct {
	cursor           []byte
	advanced         bool
	oldest, previous uint64
}

func earlierAdmission(a, b uint64) uint64 {
	if a == 0 || b != 0 && b < a {
		return b
	}
	return a
}

func (n *Node) runRelay() {
	cursors := make(map[uint64]relayProgress)
	// Scan on startup. A one-slot latch armed before the scan retains a
	// concurrent change. Never clear it between a scan and the next wait.
	for n.ctx.Err() == nil {
		n.messages.scans.Add(1)
		draining, failed := false, false
		next := make(map[uint64]relayProgress)
		var oldest uint64
		for _, r := range n.localReplicas() {
			if r.shardState == nil || !r.raft.IsLeader() {
				continue
			}
			target := r.shardState.Target()
			progress := cursors[target.ShardId]
			progress.advanced = false
			keys, err := r.shardState.PendingKeys(n.ctx, target, progress.cursor)
			if err == nil && len(keys) == 0 {
				wrap := len(progress.cursor) != 0
				progress = relayProgress{previous: progress.oldest}
				if wrap {
					keys, err = r.shardState.PendingKeys(n.ctx, target, nil)
				}
			}
			if err != nil {
				n.relayFailures.Add(1)
				failed = true
				progress.cursor = nil
			}
			for _, key := range keys {
				if n.ctx.Err() != nil {
					return
				}
				ctx, cancel := context.WithTimeout(n.ctx, transactionRPCBudget)
				if err := n.relayHead(ctx, r, target, key, &progress); err != nil {
					n.relayFailures.Add(1)
					failed = true
				}
				cancel()
				progress.cursor = key
			}
			draining = draining || progress.advanced
			next[target.ShardId] = progress
			oldest = earlierAdmission(oldest, earlierAdmission(progress.previous, progress.oldest))
		}
		n.relayOldest.Store(oldest)
		cursors = next
		if draining {
			continue
		}
		// The destination may be on a different Store. Retry a failed
		// attempt or a full partition even without a local apply.
		delay := 5 * time.Second
		if failed {
			delay = 100 * time.Millisecond
		}
		timer := time.NewTimer(delay)
		select {
		case <-n.ctx.Done():
			timer.Stop()
			return
		case <-n.messages.relay:
			timer.Stop()
		case <-timer.C:
		}
	}
}
