package node

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"google.golang.org/protobuf/proto"
)

// A single producer may wake several independent Groups. The bounded
// registry owns only routing metadata and one latch per active stream.
// Never hold this mutex over a storage read, network write or wait.
type messageSignals struct {
	assignments   map[assignmentKey]map[*assignmentWaiter]struct{}
	budget        subscriptionBudget
	mu            sync.Mutex
	streams       map[*subscriptionWaiter]struct{}
	sets          int
	members       int
	byPartition   map[subscriptionPartition]map[*subscriptionWaiter]struct{}
	gates         map[subscriptionPartition]chan struct{}
	relay         chan struct{}
	scans, checks atomic.Uint64
}

type partitionKey struct {
	topic     *messaging.Topic
	partition uint32
}

// Keep the gate identity stable across definition revisions. Only validated
// partition numbers reach this map, so the policy bounds its size.
func (m *messageSignals) gate(t *messaging.Topic, partition uint32) chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := subscriptionPartition{t.Keyspace, t.ID, partition}
	if m.gates[k] == nil {
		m.gates[k] = make(chan struct{}, 1)
	}
	return m.gates[k]
}

type subscriptionWaiter struct {
	charge subscriptionUsage
	shard  uint64
	topic  *cluster.TopicPartition
	group  string
	wake   chan struct{}
	lost   context.CancelCauseFunc
	// Many members share a single channel. One slot per registered member
	// guarantees that publishing a new edge never blocks Raft application.
	notices  chan<- *subscriptionWaiter
	index    uint32
	signaled bool

	// Only hints for deciding when to recheck under quorum. Protected by
	// messageSignals.mu. Zero epoch means the first read is still pending.
	epoch, next, issued  uint64
	lease                int64
	watchAppend, standby bool
	replay               messaging.ReplayWatch
}

func (m *messageSignals) init() {
	m.budget.init(config.DefaultSubscriptionLimits())
	m.streams = make(map[*subscriptionWaiter]struct{})
	m.byPartition = make(map[subscriptionPartition]map[*subscriptionWaiter]struct{})
	m.gates = make(map[subscriptionPartition]chan struct{})
	m.relay = make(chan struct{}, 1)
}

func (m *messageSignals) active() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return uint64(len(m.streams) + m.sets)
}

func (m *messageSignals) register(w *subscriptionWaiter) bool {
	w.charge = subscriptionUsage{streams: 1, bytes: streamCharge + w.charge.bytes}
	if !m.budget.take(w.charge) {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.streams[w] = struct{}{}
	return true
}

func (m *messageSignals) remove(w *subscriptionWaiter) {
	m.mu.Lock()
	delete(m.streams, w)
	m.budget.release(w.charge)
	m.mu.Unlock()
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// Arm before proposing the assignment so that publishing it does not wake
// this stream. Failed proposals close the stream. Never clear an earlier
// signal: a publication may have raced the read or a previous Send.
func (m *messageSignals) arm(w *subscriptionWaiter, g *cluster.GroupPosition, issued uint64, watchAppend bool, replay messaging.ReplayWatch) {
	m.mu.Lock()
	w.standby = false
	w.epoch, w.next, w.lease = g.Epoch, g.Next, g.LeaseUntilMillis
	w.issued, w.watchAppend, w.replay = issued, watchAppend, replay
	m.mu.Unlock()
}

// A standby has no delivery credit or renewal rights. Ignore appends and
// ACKs that leave the observed lease intact. Preserve a concurrent wake.
func (m *messageSignals) armStandby(w *subscriptionWaiter, g *cluster.GroupPosition) {
	m.mu.Lock()
	w.standby, w.epoch, w.lease = true, g.Epoch, g.LeaseUntilMillis
	m.mu.Unlock()
}

func (w *subscriptionWaiter) needsCheck(s *cluster.TopicPartitionState, g *cluster.GroupPosition) bool {
	if w.epoch == 0 || g == nil || g.Epoch != w.epoch ||
		g.LeaseUntilMillis != w.lease || s.NowMillis >= w.lease {
		return true
	}
	if w.standby {
		return false
	}
	if g.Next != w.next {
		return true
	}
	// A second connection for the same assignment can issue another
	// range. Appends alone cannot unblock a full window or a byte gap.
	if n := len(g.Ranges); n > 0 && g.Ranges[n-1].End > w.issued {
		return true
	}
	oldest := s.Next - uint64(len(s.History))
	return oldest > w.next || w.replay.NeedsCheck(s.NowMillis, s.Next) || (w.watchAppend && s.Next > w.issued)
}

func (m *messageSignals) applied(s *cluster.TopicPartitionState) {
	if s == nil {
		signal(m.relay)
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.notifyAssignments(s)
	// Index the bounded Group list once, only for a matching subscription.
	var groups map[string]*cluster.GroupPosition
	topic := s.Topic
	matching := m.byPartition[partitionOf(topic)]
	if len(m.streams) == 0 && len(matching) == 0 {
		return
	}
	check := func(w *subscriptionWaiter) {
		if groups == nil {
			groups = make(map[string]*cluster.GroupPosition, len(s.Groups))
			for _, g := range s.Groups {
				groups[g.Group] = g
			}
		}
		if w.needsCheck(s, groups[w.group]) {
			if w.notices != nil {
				w.notice()
			} else {
				signal(w.wake)
			}
		}
	}
	for w := range m.streams {
		if partitionOf(w.topic) == partitionOf(topic) {
			check(w)
		}
	}
	for w := range matching {
		check(w)
	}
}

var errSubscriptionLeader = errors.New("subscription leader changed")

func (m *messageSignals) leadershipChanged(shard uint64) {
	signal(m.relay)
	m.mu.Lock()
	defer m.mu.Unlock()
	for w := range m.streams {
		if w.shard == shard {
			w.lost(errSubscriptionLeader)
		}
	}
	for _, positions := range m.assignments {
		for w := range positions {
			if w.shard == shard {
				w.notify()
			}
		}
	}
	for _, members := range m.byPartition {
		for w := range members {
			if w.shard == shard {
				w.notice()
			}
		}
	}
}

type subscriptionRead struct {
	delivery          *cluster.SubscribeResponse
	epoch, frameEnd   uint64
	lease, heldUntil  int64
	outstanding, more bool
}

// checkSubscription runs one serialized transition shared by Subscribe
// and SubscribeMany. It never sleeps on a lease or retains a snapshot.
func (n *Node) checkSubscription(ctx context.Context, w *subscriptionWaiter, in *cluster.SubscribeRequest, t *messaging.Topic, principal string, epoch, sent uint64) (subscriptionRead, error) {
	if !t.MatchesRevision(in.RoutingRevision) {
		return subscriptionRead{}, messageFailure(messaging.ErrFenced)
	}
	if err := n.messages.budget.enter(ctx); err != nil {
		return subscriptionRead{}, err
	}
	defer n.messages.budget.leave()
	check, done := context.WithTimeout(ctx, transactionRPCBudget)
	var out *cluster.SubscribeResponse
	var confirmedEpoch, frameEnd uint64
	var confirmedLease, heldUntil int64
	var outstanding, more bool
	err := n.partition(check, in.Target, in.Topic, t, func(s *cluster.TopicPartitionState) error {
		n.messages.checks.Add(1)
		if epoch != 0 {
			g := messaging.FindGroup(s, in.Group)
			if g == nil || g.Epoch != epoch || g.Owner != in.Consumer || g.Principal != principal ||
				!bytes.Equal(g.Incarnation, in.Target.ClusterIncarnation) || g.LeaseUntilMillis <= s.NowMillis {
				return messaging.ErrFenced
			}
		}
		var e error
		out, e = t.Subscribe(s, in, principal, sent)
		if e == messaging.ErrHeld && epoch == 0 {
			g := messaging.FindGroup(s, in.Group)
			heldUntil = g.LeaseUntilMillis
			n.messages.armStandby(w, g)
			// The opening pin has been checked. An admitted waiter can now
			// observe the release and any intervening competing acquisitions.
			in.ExpectedAssignmentEpoch = nil
			return nil
		}
		if e != nil || out.OffsetExpired {
			return e
		}
		g := messaging.FindGroup(s, in.Group)
		confirmedEpoch, confirmedLease = g.Epoch, g.LeaseUntilMillis
		outstanding = len(g.Ranges) > 0
		issued, count, credit, e := messaging.DeliveryCredits(g, in)
		if e != nil {
			return e
		}
		// Drain an existing window on reconnect. If the next event is
		// too large for the remaining credit, only an ACK can free it.
		room := count > 0 && credit > 0
		if n := len(out.Events); n > 0 {
			frameEnd = out.Events[n-1].Offset + 1
			more = frameEnd < issued
			if !more && room && issued < s.Next {
				next := s.History[issued-(s.Next-uint64(len(s.History)))]
				more = t.Matches(t.PolicyFor(g, g.Group), next) && proto.Size(next) <= int(credit)
			}
		}
		n.messages.arm(w, g, issued, room && issued == s.Next, t.WatchReplay(s, g))
		return nil
	})
	done()
	return subscriptionRead{out, confirmedEpoch, frameEnd, confirmedLease, heldUntil, outstanding, more}, err
}

type streamWriterKey struct{}

// A stream pins neither a snapshot nor a read barrier while waiting. Only
// the committed assignment identifies the outstanding ranges. Network
// progress never advances the ACK prefix or postpones its deadline.
func (n *Node) Subscribe(ctx context.Context, req *connect.Request[cluster.SubscribeRequest], stream *connect.ServerStream[cluster.SubscribeResponse]) (err error) {
	id, err := n.permitSpace(ctx, req.Msg.GetTopic().GetKeyspace(), identity.CoordinatorRole)
	if err != nil {
		return err
	}
	in := req.Msg
	t, err := n.messageTopic(in.Target, in.Topic)
	if err != nil {
		return messageFailure(err)
	}
	writer, ok := ctx.Value(streamWriterKey{}).(*http.ResponseController)
	if !ok {
		return rpcError(connect.CodeInternal, "missing subscription write deadline controller")
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	if !messaging.ValidSubscription(in) {
		return rpcError(connect.CodeInvalidArgument, "invalid subscription")
	}
	w := &subscriptionWaiter{charge: subscriptionUsage{bytes: uint64(in.MaxBytes)}, shard: in.Target.GetShardId(), topic: in.Topic, group: in.Group, wake: make(chan struct{}, 1), lost: cancel}
	if !n.messages.register(w) {
		return rpcError(connect.CodeResourceExhausted, "subscription stream limit")
	}
	defer func() {
		n.messages.remove(w)
		if errors.Is(context.Cause(ctx), errSubscriptionLeader) {
			err = connect.NewError(connect.CodeUnavailable, errSubscriptionLeader)
		}
	}()

	// Registration precedes the initial read. A wake during any later
	// read or Send stays latched until the next select.
	var epoch, sent uint64
	var lease int64
	for {
		check, e := n.checkSubscription(ctx, w, in, t, id.ID, epoch, sent)
		if e != nil {
			return e
		}
		out, confirmedEpoch, frameEnd := check.delivery, check.epoch, check.frameEnd
		confirmedLease, heldUntil := check.lease, check.heldUntil
		outstanding, more := check.outstanding, check.more

		if ctx.Err() != nil {
			return ctx.Err()
		}
		if heldUntil != 0 {
			// No gate or snapshot survives the check. A wake is only a hint.
			if err := w.waitUntil(ctx, heldUntil, false); err != nil {
				return err
			}
			continue
		}
		if !out.OffsetExpired && time.Now().UnixMilli() >= confirmedLease {
			return rpcError(connect.CodeDeadlineExceeded, "subscription lease expired")
		}
		if epoch == 0 || out.OffsetExpired || len(out.Events) > 0 || !outstanding && confirmedLease > lease {
			until := time.Now().Add(5 * time.Second)
			if !out.OffsetExpired && time.UnixMilli(confirmedLease).Before(until) {
				until = time.UnixMilli(confirmedLease)
			}
			if err := writer.SetWriteDeadline(until); err != nil {
				return err
			}
			if err := stream.Send(out); err != nil {
				return err
			}
			if err := writer.SetWriteDeadline(time.Time{}); err != nil {
				return err
			}
			if out.OffsetExpired {
				return nil
			}
			if len(out.Events) > 0 {
				sent = frameEnd
			}
		}
		in.StartOffset = nil
		in.ExpectedAssignmentEpoch = nil
		epoch, lease = confirmedEpoch, confirmedLease
		if more {
			continue
		}
		if err := w.wait(ctx, lease, outstanding); err != nil {
			return err
		}
	}
}

// Already committed work takes precedence over waiting for more arrivals.
// A quiet stream only needs a timer for renewal or ACK expiry.
func (w *subscriptionWaiter) wait(ctx context.Context, lease int64, outstanding bool) error {
	wakeAt := lease
	if !outstanding {
		wakeAt -= messaging.AssignmentMillis / 2
	}
	return w.waitUntil(ctx, wakeAt, outstanding)
}

func (w *subscriptionWaiter) waitUntil(ctx context.Context, wakeAt int64, outstanding bool) error {
	timer := time.NewTimer(time.Until(time.UnixMilli(wakeAt)))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-w.wake:
		return nil
	case <-timer.C:
		if outstanding {
			return rpcError(connect.CodeDeadlineExceeded, "subscription ACK overdue")
		}
		return nil
	}
}

// Wake only readers whose Topic was replaced or removed. As with ordinary
// Group updates, notices are hints and require a new authorized read.
func (m *messageSignals) changedTopic(q *cluster.ChangeTopicRequest) {
	m.mu.Lock()
	defer m.mu.Unlock()
	changed := func(p subscriptionPartition) bool { return p.keyspace == q.Keyspace && p.topic == q.TopicId }
	for w := range m.streams {
		if changed(partitionOf(w.topic)) {
			signal(w.wake)
		}
	}
	for k, positions := range m.assignments {
		if changed(k.partition) {
			for w := range positions {
				w.notify()
			}
		}
	}
	for k, members := range m.byPartition {
		if changed(k) {
			for w := range members {
				w.notice()
			}
		}
	}
}
