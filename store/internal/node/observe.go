package node

import (
	"bytes"
	"context"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func (n *Node) refreshObservedRoutes(ctx context.Context) {
	for _, local := range n.localReplicas() {
		if local.shardState == nil {
			continue
		}
		current := local.Route()
		position := current.Range.Start
		if position == nil {
			position = bytes.Clone(mvcc.MinPhysicalPosition)
		}
		observed := n.catalogRoute(ctx, position)
		if observed == nil || observed.Target.ShardId != current.Target.ShardId {
			continue
		}
		_ = n.ObserveRoute(observed)
	}
}

func (n *Node) catalogRoute(ctx context.Context, position []byte) *cluster.ShardRoute {
	if local := n.localReplica(catalogGroupID); local != nil && local.raft.IsLeader() {
		return n.catalog.Lookup(position)
	}
	for _, peer := range n.catalogSeedStores() {
		hop, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		response, err := peer.placement.LookupShard(hop, connect.NewRequest(&cluster.LookupShardRequest{PhysicalKey: position}))
		cancel()
		if err == nil && bytes.Equal(response.Msg.GetRoute().GetTarget().GetClusterIncarnation(), n.cfg.Incarnation) {
			return response.Msg.Route
		}
	}
	return nil
}
