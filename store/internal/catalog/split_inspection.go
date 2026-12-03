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
