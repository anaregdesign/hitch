package node

import (
	"cmp"
	"context"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/identity"
)

const (
	defaultMinProtocolVersion uint32 = 1
	defaultMaxProtocolVersion uint32 = 2
	defaultBuildVersion              = "v0.6.0"
	storeLivenessWindow              = 5 * time.Second
)

func (n *Node) storeCapabilities() *cluster.StoreCapabilities {
	minProto := cmp.Or(n.cfg.MinProtocolVersion, defaultMinProtocolVersion)
	maxProto := cmp.Or(n.cfg.MaxProtocolVersion, defaultMaxProtocolVersion)
	minFmt := cmp.Or(n.cfg.MinStorageFormat, uint32(storeCompatibility))
	maxFmt := cmp.Or(n.cfg.MaxStorageFormat, uint32(storeCompatibility))
	buildVer := cmp.Or(n.cfg.BuildVersion, defaultBuildVersion)
	return &cluster.StoreCapabilities{
		MinProtocolVersion: minProto,
		MaxProtocolVersion: maxProto,
		MinStorageFormat:   minFmt,
		MaxStorageFormat:   maxFmt,
		BuildVersion:       buildVer,
	}
}

func (n *Node) observeActiveProtocol(version uint32) {
	if version < catalog.DefaultProtocolVersion {
		return
	}
	for {
		cur := n.observedProtocolVersion.Load()
		if version <= cur {
			return
		}
		if n.observedProtocolVersion.CompareAndSwap(cur, version) {
			return
		}
	}
}

// ActiveProtocolVersion returns the highest durable cluster protocol version
// observed by this Store via local Catalog state or ReconcileStore.
func (n *Node) ActiveProtocolVersion() uint32 {
	observed := max(catalog.DefaultProtocolVersion, n.observedProtocolVersion.Load())
	if n.catalog != nil {
		if catVer := n.catalog.ActiveProtocolVersion(); catVer > observed {
			n.observeActiveProtocol(catVer)
			return catVer
		}
	}
	return observed
}

func (n *Node) recordStoreContact(storeID uint64, at time.Time) {
	n.storeContactsMu.Lock()
	n.storeContacts[storeID] = at
	n.storeContactsMu.Unlock()
}

func (n *Node) storeContactStatus(storeID uint64, now time.Time) (reachable bool, ageMs uint64) {
	n.storeContactsMu.RLock()
	last, ok := n.storeContacts[storeID]
	n.storeContactsMu.RUnlock()
	if !ok {
		return false, 0
	}
	age := max(time.Duration(0), now.Sub(last))
	return age <= storeLivenessWindow, uint64(age.Milliseconds())
}

func (n *Node) GetClusterProtocol(ctx context.Context, req *connect.Request[cluster.GetClusterProtocolRequest]) (*connect.Response[cluster.GetClusterProtocolResponse], error) {
	if _, err := permit(ctx, identity.OperatorRole); err != nil {
		return nil, err
	}
	if err := n.catalogBarrier(ctx); err != nil {
		return nil, err
	}
	now := time.Now()
	status, err := n.catalog.ClusterProtocolStatus(req.Msg.GetClusterIncarnation(), func(storeID uint64) (bool, uint64) {
		return n.storeContactStatus(storeID, now)
	})
	if err != nil {
		return nil, topologyError(err)
	}
	n.observeActiveProtocol(status.ActiveProtocolVersion)
	return connect.NewResponse(status), nil
}

func (n *Node) UpgradeClusterProtocol(ctx context.Context, req *connect.Request[cluster.UpgradeClusterProtocolRequest]) (*connect.Response[cluster.UpgradeClusterProtocolResponse], error) {
	if _, err := permit(ctx, identity.OperatorRole); err != nil {
		return nil, err
	}
	local := n.localReplica(catalogGroupID)
	if n.isShuttingDown() || local == nil || !local.raft.IsLeader() {
		return nil, rpcError(connect.CodeUnavailable, "catalog leader required")
	}
	command, err := catalog.UpgradeProtocolCommand(req.Msg)
	if err != nil {
		return nil, topologyError(err)
	}
	applied, err := local.raft.Propose(ctx, command)
	if err != nil {
		return nil, proposalError(err)
	}
	output, err := catalog.DecodeUpgradeProtocol(applied)
	if err != nil {
		return nil, topologyError(err)
	}
	n.observeActiveProtocol(output.ActiveProtocolVersion)
	return connect.NewResponse(output), nil
}
