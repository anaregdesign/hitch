package node

import (
	"context"
	"math"
	"net/http"
	"slices"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"google.golang.org/protobuf/proto"
)

// Only Group control changes affect allocation. ACKs, idle lease renewals
// and appends do not wake unassigned replicas.
type assignmentKey struct {
	partition subscriptionPartition
	group     string
}
type assignmentWaiter struct {
	key     assignmentKey
	shard   uint64
	index   int
	wake    chan int
	pending bool
	audit   uint64
}

func (m *messageSignals) registerAssignments(items []*cluster.InspectRequest, wake chan int) []assignmentWaiter {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.assignments == nil {
		m.assignments = make(map[assignmentKey]map[*assignmentWaiter]struct{})
	}
	entries := make([]assignmentWaiter, len(items))
	for i, q := range items {
		key := assignmentKey{partitionOf(q.Topic), q.Group}
		entries[i] = assignmentWaiter{key: key, shard: q.Target.ShardId, index: i, wake: wake}
		if m.assignments[key] == nil {
			m.assignments[key] = make(map[*assignmentWaiter]struct{})
		}
		m.assignments[key][&entries[i]] = struct{}{}
	}
	return entries
}
func (m *messageSignals) unregisterAssignments(v []assignmentWaiter) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range v {
		k := v[i].key
		delete(m.assignments[k], &v[i])
		if len(m.assignments[k]) == 0 {
			delete(m.assignments, k)
		}
	}
}
func (w *assignmentWaiter) notify() {
	if !w.pending {
		w.pending = true
		w.wake <- w.index
	}
}
func (m *messageSignals) notifyAssignments(s *cluster.TopicPartitionState) {
	if len(m.assignments) == 0 {
		return
	}
	part := partitionOf(s.Topic)
	for _, g := range s.Groups {
		revision := g.GetControl().GetAudit().GetRevision()
		for w := range m.assignments[assignmentKey{part, g.Group}] {
			if w.audit != revision {
				w.notify()
			}
		}
	}
}

type assignmentView struct {
	n        *Node
	in       *cluster.WatchAssignmentsRequest
	caller   string
	entries  []assignmentWaiter
	eligible []bool
	terms    map[*raftReplica]uint64
}

// One quorum cut per distinct replica for the current dirty subset. The
// read of each position is independent. Register before the cut so a
// concurrent change queues another check instead of being forgotten.
func (v *assignmentView) refresh(ctx context.Context, dirty []int) error {
	checked := make(map[*raftReplica]bool)
	for _, i := range dirty {
		if err := ctx.Err(); err != nil {
			return err
		}
		q := v.in.Items[i]
		r, err := v.n.routeTarget(q.Target)
		if err != nil {
			return rpcError(connect.CodeUnavailable, "assignment route changed")
		}
		t, err := v.n.messageTopic(q.Target, q.Topic)
		if err != nil {
			return messageFailure(err)
		}
		if !t.MatchesRevision(q.RoutingRevision) {
			return messageFailure(messaging.ErrFenced)
		}
		if !checked[r] {
			term, e := r.raft.QuorumLeaderTerm(ctx)
			if e != nil {
				return proposalError(e)
			}
			if old, ok := v.terms[r]; ok && old != term {
				return rpcError(connect.CodeUnavailable, "assignment term changed")
			}
			v.terms[r] = term
			checked[r] = true
		}
		g, err := r.shardState.AssignmentPosition(ctx, q.Target, q.Topic.Keyspace, contract.TopicAnchor(q.Topic), q.Group)
		if err != nil {
			return stateError(err, r)
		}
		if !r.shardState.Messaging().Current(t) {
			return messageFailure(messaging.ErrFenced)
		}
		policy := t.PolicyFor(g, q.Group)
		if policy == nil || !slices.Contains(policy.Principals, v.caller) {
			return messageFailure(messaging.ErrDenied)
		}
		a := g.GetControl().GetAssignment()
		v.eligible[i] = a == nil || a.Principal == v.caller && a.Consumer == v.in.Consumers[i]
		v.n.messages.mu.Lock()
		v.entries[i].audit = g.GetControl().GetAudit().GetRevision()
		v.n.messages.mu.Unlock()
	}
	return v.authority()
}
func (v *assignmentView) authority() error {
	for r, term := range v.terms {
		if !r.raft.StillLeader(term) {
			return rpcError(connect.CodeUnavailable, "assignment leadership changed")
		}
	}
	return nil
}
func (n *Node) WatchAssignments(ctx context.Context, req *connect.Request[cluster.WatchAssignmentsRequest], stream *connect.ServerStream[cluster.WatchAssignmentsResponse]) error {
	in := req.Msg
	count := len(in.Items)
	if count == 0 || count > 16384 || len(in.Consumers) != count || proto.Size(in) > 4<<20 {
		return rpcError(connect.CodeInvalidArgument, "invalid watch size")
	}
	if n.cfg.RestoreBackupDir != "" {
		return rpcError(connect.CodeFailedPrecondition, "messaging paused during isolated restore")
	}
	writer, ok := ctx.Value(streamWriterKey{}).(*http.ResponseController)
	if !ok {
		return rpcError(connect.CodeInternal, "missing assignment writer")
	}
	if err := writer.SetReadDeadline(time.Time{}); err != nil {
		return err
	}
	cost := subscriptionUsage{streams: 1, members: uint64(count), bytes: uint64(count)*memberCharge + streamCharge + uint64(proto.Size(in))}
	if !n.messages.budget.take(cost) {
		return rpcError(connect.CodeResourceExhausted, "assignment metadata budget")
	}
	defer n.messages.budget.release(cost)
	seen := make(map[assignmentKey]bool, count)
	v := assignmentView{n: n, in: in, terms: make(map[*raftReplica]uint64), eligible: make([]bool, count)}
	dirty := make([]int, count)
	for i, q := range in.Items {
		k := assignmentKey{partitionOf(q.GetTopic()), q.GetGroup()}
		if seen[k] || !messaging.ValidPosition(q.GetTopic(), q.GetGroup()) || !messaging.ValidName(in.Consumers[i]) || q.GetTarget() == nil {
			return rpcError(connect.CodeInvalidArgument, "invalid assignment watch")
		}
		seen[k] = true
		id, err := n.permitSpace(ctx, q.Topic.Keyspace, identity.CoordinatorRole)
		if err != nil {
			return err
		}
		if string(q.Target.ClusterIncarnation) != string(n.cfg.Incarnation) {
			return messageFailure(messaging.ErrFenced)
		}
		v.caller = id.ID
		dirty[i] = i
	}
	wake := make(chan int, count)
	v.entries = n.messages.registerAssignments(in.Items, wake)
	defer n.messages.unregisterAssignments(v.entries)
	cursor := in.ResumeRevision
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		if len(dirty) > 0 {
			if err := n.messages.budget.enter(ctx); err != nil {
				return err
			}
			err := v.refresh(ctx, dirty)
			n.messages.budget.leave()
			if err != nil {
				return err
			}
			if cursor == math.MaxUint64 {
				return rpcError(connect.CodeResourceExhausted, "watch revision exhausted")
			}
			cursor++
			out := &cluster.WatchAssignmentsResponse{Revision: cursor}
			for i, value := range v.eligible {
				if value {
					out.Assigned = append(out.Assigned, uint32(i))
				}
			}
			if err := writer.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
				return err
			}
			if err := stream.Send(out); err != nil {
				return err
			}
			if err := writer.SetWriteDeadline(time.Time{}); err != nil {
				return err
			}
			dirty = dirty[:0]
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := v.authority(); err != nil {
				return err
			}
		case i := <-wake:
			n.messages.mu.Lock()
			dirty = append(dirty, i)
			for len(wake) > 0 {
				dirty = append(dirty, <-wake)
			}
			for _, j := range dirty {
				v.entries[j].pending = false
			}
			n.messages.mu.Unlock()
		}
	}
}
