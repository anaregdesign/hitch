package catalog

import (
	"context"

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
		if (op.status.State == inProgress && op.step.GetSource().GetTarget().GetShardId() == target.ShardId) ||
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
		if source := op.step.GetSource().GetTarget().GetShardId(); source != 0 {
			busy[source] = true
		}
		if child := op.step.GetChild().GetTarget().GetShardId(); child != 0 {
			busy[child] = true
		}
	}
	return busy
}

