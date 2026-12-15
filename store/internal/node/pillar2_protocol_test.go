package node

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func TestReconcileRejectsIncompatibleStorageBeforeContact(t *testing.T) {
	n := new(Node)
	ctx := context.WithValue(t.Context(), callerIdentityKey{}, identity.Store(1))
	for _, caps := range []*cluster.StoreCapabilities{
		nil,
		{MinStorageFormat: 11, MaxStorageFormat: 11},
		{MinStorageFormat: 13, MaxStorageFormat: 13},
		{MinStorageFormat: 11, MaxStorageFormat: 12},
		{MinStorageFormat: 12, MaxStorageFormat: 13},
	} {
		for _, completed := range []*cluster.TopologyStepId{nil, {}} {
			_, err := n.ReconcileStore(ctx, connect.NewRequest(&cluster.ReconcileStoreRequest{
				StoreId: 1, Capabilities: caps, Completed: completed,
			}))
			if connect.CodeOf(err) != connect.CodeFailedPrecondition {
				t.Fatalf("capabilities %v, completed %v: got %v", caps, completed, err)
			}
		}
	}
}

func TestPillar2RollingProtocolActivationAndStorageEnvelope(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationCluster(t, "off", false, "default:6d")

	// Start all 3 seed Stores simulating protocol [1, 1] / the current storage format ("fixture-proto1").
	for id := uint64(1); id <= 3; id++ {
		f.stores[id].cfg.MinProtocolVersion = 1
		f.stores[id].cfg.MaxProtocolVersion = 1
		f.stores[id].cfg.BuildVersion = "fixture-proto1"
		f.start(id)
	}

	admin := func() (clusterv1connect.TopologyAdminServiceClient, []byte) {
		ldr := f.leader(catalogGroupID)
		return clusterv1connect.NewTopologyAdminServiceClient(f.client(ldr, f.operator), ldr.origin), ldr.node.cfg.Incarnation
	}

	waitForStoreMaxProto := func(storeID uint64, wantMax uint32) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			adm, inc := admin()
			res, err := adm.GetClusterProtocol(f.ctx, connect.NewRequest(&cluster.GetClusterProtocolRequest{
				ClusterIncarnation: inc,
			}))
			if err == nil {
				for _, st := range res.Msg.GetStores() {
					if st.GetStore().GetStoreId() == storeID &&
						st.GetCapabilities().GetMaxProtocolVersion() == wantMax &&
						st.GetCapabilities().GetMinStorageFormat() == storeCompatibility &&
						st.GetCapabilities().GetMaxStorageFormat() == storeCompatibility &&
						st.GetReachable() {
						return
					}
				}
			}
			time.Sleep(30 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for store %d to report max_protocol_version=%d", storeID, wantMax)
	}

	for id := uint64(1); id <= 3; id++ {
		waitForStoreMaxProto(id, 1)
	}
	f.balanceLeaders()

	// Attempting UpgradeClusterProtocol(2) before rolling restart must reject with FailedPrecondition.
	{
		adm, inc := admin()
		_, err := adm.UpgradeClusterProtocol(f.ctx, connect.NewRequest(&cluster.UpgradeClusterProtocolRequest{
			ClusterIncarnation:    inc,
			TargetProtocolVersion: 2,
		}))
		if connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("UpgradeClusterProtocol(2) on [1,1] cluster = %v, want CodeFailedPrecondition", err)
		}
	}

	// Write baseline KV state and roll-upgrade Stores 1 and 2 to protocol [1, 2].
	shard2Target := f.leader(2).node.localReplica(2).shardState.Target()
	f.apply(2, f.onePhase(shard2Target, []byte("alpha"), []byte("v1")))

	for _, id := range []uint64{1, 2} {
		f.stop(f.stores[id])
		f.stores[id].cfg.MinProtocolVersion = 1
		f.stores[id].cfg.MaxProtocolVersion = 2
		f.stores[id].cfg.BuildVersion = "fixture-proto2"
		f.start(id)
		waitForStoreMaxProto(id, 2)
	}

	// Lagging Store 3 is still [1, 1], so UpgradeClusterProtocol(2) must STILL reject!
	{
		adm, inc := admin()
		_, err := adm.UpgradeClusterProtocol(f.ctx, connect.NewRequest(&cluster.UpgradeClusterProtocolRequest{
			ClusterIncarnation:    inc,
			TargetProtocolVersion: 2,
		}))
		if connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("UpgradeClusterProtocol(2) with lagging Store 3 = %v, want CodeFailedPrecondition", err)
		}
	}

	// The protocol can advance within one storage format.
	f.stop(f.stores[3])
	f.stores[3].cfg.MinProtocolVersion = 1
	f.stores[3].cfg.MaxProtocolVersion = 2
	f.stores[3].cfg.BuildVersion = "fixture-proto2"
	f.start(3)
	waitForStoreMaxProto(3, 2)

	// Now all 3 voters support protocol 2: UpgradeClusterProtocol(2) activates monotonically!
	{
		adm, inc := admin()
		up, err := adm.UpgradeClusterProtocol(f.ctx, connect.NewRequest(&cluster.UpgradeClusterProtocolRequest{
			ClusterIncarnation:    inc,
			TargetProtocolVersion: 2,
		}))
		if err != nil {
			t.Fatalf("UpgradeClusterProtocol(2): %v", err)
		}
		if up.Msg.ActiveProtocolVersion != 2 {
			t.Fatalf("UpgradeClusterProtocol(2) = %+v, want active=2", up.Msg)
		}
		// Downgrade to 1 must fail with FailedPrecondition.
		_, err = adm.UpgradeClusterProtocol(f.ctx, connect.NewRequest(&cluster.UpgradeClusterProtocolRequest{
			ClusterIncarnation:    inc,
			TargetProtocolVersion: 1,
		}))
		if connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("downgrade UpgradeClusterProtocol(1) = %v, want CodeFailedPrecondition", err)
		}
	}

	// Every Store must observe ActiveProtocolVersion() == 2 via ReconcileStore polling.
	deadline := time.Now().Add(10 * time.Second)
	for id := uint64(1); id <= 3; id++ {
		for f.stores[id].node.ActiveProtocolVersion() != 2 {
			if time.Now().After(deadline) {
				t.Fatalf("store %d ActiveProtocolVersion = %d, want 2", id, f.stores[id].node.ActiveProtocolVersion())
			}
			time.Sleep(30 * time.Millisecond)
		}
	}

	// Verify LookupShard propagates ActiveProtocolVersion == 2 and baseline KV data remains readable.
	ldr := f.leader(catalogGroupID)
	placement := clusterv1connect.NewPlacementServiceClient(f.client(ldr, f.writer), ldr.origin)
	lookupRes, err := placement.LookupShard(f.ctx, connect.NewRequest(&cluster.LookupShardRequest{
		PhysicalKey: mvcc.PhysicalPosition("default", []byte("alpha")),
	}))
	if err != nil {
		t.Fatalf("LookupShard(alpha): %v", err)
	}
	if ver := lookupRes.Msg.GetActiveProtocolVersion(); ver != 2 {
		t.Fatalf("LookupShardResponse.ActiveProtocolVersion = %d, want 2", ver)
	}
	shardLeader := f.leader(lookupRes.Msg.GetRoute().GetTarget().GetShardId())
	shardKV := clusterv1connect.NewStoreKVServiceClient(f.client(shardLeader, f.writer), shardLeader.origin)
	got, err := shardKV.Get(f.ctx, connect.NewRequest(&cluster.GetRequest{
		Target:  lookupRes.Msg.GetRoute().GetTarget(),
		Request: &kv.GetRequest{Keyspace: "default", Key: []byte("alpha")},
	}))
	if err != nil || got.Msg.GetResponse().GetRecord() == nil || string(got.Msg.GetResponse().GetRecord().GetValue()) != "v1" {
		t.Fatalf("post-upgrade StoreKV.Get(alpha) = (%+v, %v), want v1", got, err)
	}
}
