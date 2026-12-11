package catalog

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"slices"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

// SplitInspectionRoute checks current placement and conflicting work without
// allocating IDs, persisting a preflight result, or admitting a split.
func (c *Machine) SplitInspectionRoute(ctx context.Context, target *cluster.ShardTarget) (*cluster.ShardRoute, error) {
	c.mu.Lock()
	topology := c.topology // The applied maps are immutable.
	c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if topology == nil {
		return nil, ErrNotFound
	}
	route, err := topology.checkedRoute(target)
	if err != nil {
		return nil, err
	}
	for _, replica := range route.Replicas {
		if replica.Learner {
			return nil, ErrBusy
		}
	}
	for _, op := range topology.operations {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if op.step == nil {
			continue
		}
		if merge := op.step.GetMerge(); merge != nil {
			if (op.status.State == inProgress || op.retireOutstanding()) &&
				(merge.GetLeftTarget().GetTarget().GetShardId() == target.ShardId ||
					merge.GetRightSource().GetTarget().GetShardId() == target.ShardId) {
				return nil, ErrBusy
			}
		} else if (op.status.State == inProgress && op.step.GetSource().GetTarget().GetShardId() == target.ShardId) ||
			(op.outstanding() && (op.step.GetSource().GetTarget().GetShardId() == target.ShardId ||
				op.step.GetChild().GetTarget().GetShardId() == target.ShardId)) {
			return nil, ErrBusy
		}
		for _, replica := range route.Replicas {
			if op.assigned(replica.GetStore().GetStoreId()) {
				return nil, ErrBusy
			}
		}
	}
	return proto.CloneOf(route), nil
}

// ActiveTransitionShards returns the set of shard IDs currently involved in an
// in-progress or still-installing topology transition.
func (c *Machine) ActiveTransitionShards() map[uint64]bool {
	c.mu.Lock()
	topology := c.topology
	c.mu.Unlock()
	if topology == nil {
		return nil
	}
	var busy map[uint64]bool
	for _, op := range topology.operations {
		if !op.topologyActive() {
			continue
		}
		if busy == nil {
			busy = make(map[uint64]bool)
		}
		if merge := op.step.GetMerge(); merge != nil {
			if left := merge.GetLeftTarget().GetTarget().GetShardId(); left != 0 {
				busy[left] = true
			}
			if right := merge.GetRightSource().GetTarget().GetShardId(); right != 0 {
				busy[right] = true
			}
			continue
		}
		if source := op.step.GetSource().GetTarget().GetShardId(); source != 0 {
			busy[source] = true
		}
		if child := op.step.GetChild().GetTarget().GetShardId(); child != 0 {
			busy[child] = true
		}
	}
	return busy
}

// SettledPlacementRevision returns a deterministic digest of the current voter
// placement across all shards once at least one SplitShard or MoveReplica has
// succeeded in this cluster incarnation and no topology transition (or pending
// automatic post-split voter relocation) remains active.
func (c *Machine) SettledPlacementRevision() ([32]byte, bool) {
	c.mu.Lock()
	topology := c.topology
	c.mu.Unlock()
	if topology == nil || len(topology.ordered) == 0 {
		return [32]byte{}, false
	}
	autoEnabled := topology.automatic != nil && topology.automatic.Enabled
	var hasSettledSplitOrMove bool
	for _, op := range topology.operations {
		if op == nil {
			continue
		}
		if op.topologyActive() {
			return [32]byte{}, false
		}
		if op.status.GetState() != succeeded {
			continue
		}
		if op.intent.GetSplitShard() != nil || op.intent.GetMoveReplica() != nil {
			hasSettledSplitOrMove = true
		}
		if autoEnabled && op.automatic != nil && op.automatic.Move != nil &&
			op.automatic.Note == PlacementPending && topology.operations[op.automatic.Move.ID] == nil {
			return [32]byte{}, false
		}
	}
	if !hasSettledSplitOrMove {
		return [32]byte{}, false
	}
	h := sha256.New()
	var buf [32]byte
	binary.BigEndian.PutUint64(buf[0:8], uint64(len(topology.incarnation)))
	binary.BigEndian.PutUint64(buf[8:16], uint64(len(topology.ordered)))
	_, _ = h.Write(buf[:16])
	_, _ = h.Write(topology.incarnation)
	for _, route := range topology.ordered {
		if route == nil {
			continue
		}
		var voters []uint64
		for _, rep := range route.GetReplicas() {
			if !rep.GetLearner() && rep.GetStore().GetStoreId() != 0 {
				voters = append(voters, rep.Store.StoreId)
			}
		}
		slices.Sort(voters)
		target := route.GetTarget()
		binary.BigEndian.PutUint64(buf[0:8], target.GetShardId())
		binary.BigEndian.PutUint64(buf[8:16], target.GetRangeEpoch())
		binary.BigEndian.PutUint64(buf[16:24], target.GetMembershipVersion())
		binary.BigEndian.PutUint64(buf[24:32], uint64(len(voters)))
		_, _ = h.Write(buf[:32])
		for _, st := range voters {
			binary.BigEndian.PutUint64(buf[0:8], st)
			_, _ = h.Write(buf[:8])
		}
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum, true
}


