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
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/messaging"
)

const maxSubscriptionStreams = 256

// A single producer may wake several independent Groups. The bounded
// registry owns only routing metadata and one latch per active stream.
// Never hold this mutex over a storage read, network write or wait.
type messageSignals struct {
	mu            sync.Mutex
	streams       map[*subscriptionWaiter]struct{}
	gates         map[partitionKey]chan struct{}
	relay         chan struct{}
	scans, checks atomic.Uint64
}

type partitionKey struct {
	topic     *messaging.Topic
	partition uint32
}

// The immutable Store policy owns the Topic pointers. Only validated
// partition numbers reach this map, so the policy bounds its size.
func (m *messageSignals) gate(t *messaging.Topic, partition uint32) chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := partitionKey{t, partition}
	if m.gates[k] == nil {
		m.gates[k] = make(chan struct{}, 1)
	}
	return m.gates[k]
}

type subscriptionWaiter struct {
	shard uint64
	topic *cluster.TopicPartition
	wake  chan struct{}
	lost  context.CancelCauseFunc
}

func (m *messageSignals) init() {
	m.streams = make(map[*subscriptionWaiter]struct{})
	m.gates = make(map[partitionKey]chan struct{})
	m.relay = make(chan struct{}, 1)
}

func (m *messageSignals) active() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return uint64(len(m.streams))
}

func (m *messageSignals) register(w *subscriptionWaiter) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.streams) >= maxSubscriptionStreams {
		return false
	}
	m.streams[w] = struct{}{}
	return true
}

func (m *messageSignals) remove(w *subscriptionWaiter) {
	m.mu.Lock()
	delete(m.streams, w)
	m.mu.Unlock()
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (m *messageSignals) applied(topic *cluster.TopicPartition) {
	if topic == nil {
		signal(m.relay)
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for w := range m.streams {
		if w.topic.Keyspace == topic.Keyspace && w.topic.TopicId == topic.TopicId && w.topic.Partition == topic.Partition {
			signal(w.wake)
		}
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
}

type streamWriterKey struct{}

// A stream pins neither a snapshot nor a read barrier while waiting. Only
// the committed assignment identifies a batch. Network progress never
// authorizes a new range or postpones the persisted ACK deadline.
func (n *Node) Subscribe(ctx context.Context, req *connect.Request[cluster.SubscribeRequest], stream *connect.ServerStream[cluster.SubscribeResponse]) (err error) {
	id, err := permit(ctx, identity.CoordinatorRole)
	if err != nil {
		return err
	}
	in := req.Msg
	t, err := n.cfg.Messaging.Authorize(in.Topic, in.Group, id.ID)
	if err != nil {
		return messageFailure(err)
	}
	writer, ok := ctx.Value(streamWriterKey{}).(*http.ResponseController)
	if !ok {
		return rpcError(connect.CodeInternal, "missing subscription write deadline controller")
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	w := &subscriptionWaiter{shard: in.Target.GetShardId(), topic: in.Topic, wake: make(chan struct{}, 1), lost: cancel}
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
		check, done := context.WithTimeout(ctx, transactionRPCBudget)
		var out *cluster.SubscribeResponse
		var confirmedEpoch uint64
		var confirmedLease int64
		err = n.partition(check, in.Target, in.Topic, t, func(s *cluster.TopicPartitionState) error {
			n.messages.checks.Add(1)
			if epoch != 0 {
				g := messaging.FindGroup(s, in.Group)
				if g == nil || g.Epoch != epoch || g.Owner != in.Consumer || g.Principal != id.ID ||
					!bytes.Equal(g.Incarnation, in.Target.ClusterIncarnation) || g.LeaseUntilMillis <= s.NowMillis {
					return messaging.ErrFenced
				}
			}
			var e error
			out, e = t.Subscribe(s, in, id.ID)
			if e == nil && !out.OffsetExpired {
				g := messaging.FindGroup(s, in.Group)
				confirmedEpoch, confirmedLease = g.Epoch, g.LeaseUntilMillis
			}
			return e
		})
		done()
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !out.OffsetExpired && time.Now().UnixMilli() >= confirmedLease {
			return rpcError(connect.CodeDeadlineExceeded, "subscription lease expired")
		}
		hasEvents := len(out.Events) > 0
		end := out.NextOffset + uint64(len(out.Events))
		if epoch == 0 || out.OffsetExpired || hasEvents && end > sent || !hasEvents && confirmedLease > lease {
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
			sent = end
			// A partial range at the tail would otherwise turn a burst
			// into one replicated assignment and ACK per event per Group.
			// Leave the wake latched. Arrivals cannot restart this wait.
			if hasEvents && end == out.EndOffset && len(out.Events) < int(in.MaxEvents) {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(min(75*time.Millisecond, time.Until(time.UnixMilli(confirmedLease)))):
				}
			}
		}
		in.StartOffset = nil
		epoch, lease = confirmedEpoch, confirmedLease
		wakeAt := lease
		if !hasEvents {
			wakeAt -= messaging.AssignmentMillis / 2
		}
		timer := time.NewTimer(time.Until(time.UnixMilli(wakeAt)))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-w.wake:
			timer.Stop()
		case <-timer.C:
			if hasEvents {
				return rpcError(connect.CodeDeadlineExceeded, "subscription ACK overdue")
			}
		}
	}
}
