package catalog

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
)

func testStoreCapabilities() *cluster.StoreCapabilities {
	return &cluster.StoreCapabilities{
		MinProtocolVersion: 1, MaxProtocolVersion: 2, MinStorageFormat: 10, MaxStorageFormat: 10, BuildVersion: "fixture-proto2",
	}
}

func TestReconcileRequiresCurrentCapabilities(t *testing.T) {
	f := openTestCatalog(t)
	if _, err := f.report(1, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := f.machine.ReconcileState(1, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("omitted capabilities at admission: %v", err)
	}
	request := &cluster.ReconcileStoreRequest{StoreId: 1, ClusterIncarnation: testIncarnation}
	if _, err := ReconcileCommand(request); !errors.Is(err, ErrInvalid) {
		t.Fatalf("encoded missing capabilities: %v", err)
	}
	raw, err := makeTopologyCommand(reconcileCommand, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeReconcile(f.apply(raw)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("reused cached capabilities on replay: %v", err)
	}
}

func TestCatalogProtocolQuorumGateMonotonicityAndPersistence(t *testing.T) {
	f := openTestCatalog(t)
	if got := f.machine.ActiveProtocolVersion(); got != DefaultProtocolVersion {
		t.Fatalf("initial ActiveProtocolVersion = %d, want %d", got, DefaultProtocolVersion)
	}

	reconcileCaps := func(storeID uint64, minProto, maxProto uint32, build string) (*cluster.ReconcileStoreResponse, error) {
		cmd, err := ReconcileCommand(&cluster.ReconcileStoreRequest{
			StoreId:            storeID,
			ClusterIncarnation: testIncarnation,
			Capabilities: &cluster.StoreCapabilities{
				MinProtocolVersion: minProto,
				MaxProtocolVersion: maxProto,
				MinStorageFormat:   10,
				MaxStorageFormat:   10,
				BuildVersion:       build,
			},
		})
		if err != nil {
			return nil, err
		}
		return DecodeReconcile(f.apply(cmd))
	}

	upgrade := func(target uint32) (*cluster.UpgradeClusterProtocolResponse, error) {
		cmd, err := UpgradeProtocolCommand(&cluster.UpgradeClusterProtocolRequest{
			ClusterIncarnation:    testIncarnation,
			TargetProtocolVersion: target,
		})
		if err != nil {
			return nil, err
		}
		return DecodeUpgradeProtocol(f.apply(cmd))
	}

	// Before every voter reports support for protocol 2, upgrade must reject.
	if _, err := reconcileCaps(1, 1, 2, "fixture-proto2"); err != nil {
		t.Fatalf("reconcile store 1: %v", err)
	}
	if _, err := reconcileCaps(2, 1, 2, "fixture-proto2"); err != nil {
		t.Fatalf("reconcile store 2: %v", err)
	}
	if _, err := reconcileCaps(3, 1, 1, "fixture-proto1"); err != nil {
		t.Fatalf("reconcile store 3: %v", err)
	}
	if _, err := upgrade(2); !errors.Is(err, ErrProtocolUnsupported) {
		t.Fatalf("upgrade with lagging voter 3 = %v, want ErrProtocolUnsupported", err)
	}

	// ReconcileState must avoid Raft log churn when capabilities have not changed.
	if _, active, needsPersist, err := f.machine.ReconcileState(1, testStoreCapabilities()); err != nil || needsPersist || active != 1 {
		t.Fatalf("steady-state ReconcileState = (active=%d, persist=%v, err=%v), want (1, false, nil)", active, needsPersist, err)
	}

	// Store 3 restarts with [1, 2]; quorum gate now admits protocol 2.
	if _, err := reconcileCaps(3, 1, 2, "fixture-proto2"); err != nil {
		t.Fatalf("reconcile upgraded store 3: %v", err)
	}
	up, err := upgrade(2)
	if err != nil {
		t.Fatalf("upgrade to 2: %v", err)
	}
	if !bytes.Equal(up.ClusterIncarnation, testIncarnation) || up.ActiveProtocolVersion != 2 {
		t.Fatalf("upgrade response = %+v, want active=2", up)
	}

	// Idempotent re-application of target 2 succeeds; downgrade to 1 rejects.
	idem, err := upgrade(2)
	if err != nil || idem.ActiveProtocolVersion != 2 {
		t.Fatalf("idempotent upgrade(2) = (%+v, %v), want active=2", idem, err)
	}
	if _, err := upgrade(1); !errors.Is(err, ErrProtocolDowngrade) {
		t.Fatalf("downgrade to 1 = %v, want ErrProtocolDowngrade", err)
	}

	// A downgraded binary reporting [1, 1] after protocol 2 activation is rejected on ReconcileStore.
	if _, err := reconcileCaps(3, 1, 1, "fixture-proto1"); !errors.Is(err, ErrProtocolUnsupported) {
		t.Fatalf("downgraded store reconcile = %v, want ErrProtocolUnsupported", err)
	}

	// Registering a fresh Store 4 succeeds before Store 4 reconciles, but MoveReplica to Store 4
	// is blocked until Store 4 reports support for active_protocol_version == 2.
	if _, err := f.submit(&cluster.SubmitTopologyChangeRequest{
		Id: topologyID(1),
		Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{
			RegisterStore: &cluster.StoreEndpoint{StoreId: 4, Origin: "https://store-4:2000"},
		},
	}); err != nil {
		t.Fatalf("RegisterStore(4) under active protocol 2: %v", err)
	}
	route := f.machine.Lookup([]byte("default\x00a"))
	if _, err := f.submit(&cluster.SubmitTopologyChangeRequest{
		Id: topologyID(2),
		Change: &cluster.SubmitTopologyChangeRequest_MoveReplica{
			MoveReplica: &cluster.MoveReplica{
				Target:             route.Target,
				SourceReplicaId:    3,
				DestinationStoreId: 4,
			},
		},
	}); !errors.Is(err, ErrProtocolUnsupported) {
		t.Fatalf("MoveReplica to unverified Store 4 = %v, want ErrProtocolUnsupported", err)
	}

	// Snapshot + Restore preserves active_protocol_version and rejects older protocol snapshots.
	payload, err := f.machine.Snapshot(f.index)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	older := openTestCatalog(t)
	for older.index <= f.index {
		cmd, cErr := ReconcileCommand(&cluster.ReconcileStoreRequest{
			StoreId:            1,
			ClusterIncarnation: testIncarnation,
			Capabilities:       testStoreCapabilities(),
		})
		if cErr != nil {
			t.Fatal(cErr)
		}
		older.apply(cmd)
	}
	olderSnap, err := older.machine.Snapshot(older.index)
	if err != nil {
		t.Fatalf("older Snapshot: %v", err)
	}

	restoredDir := filepath.Join(t.TempDir(), "restored")
	restored, err := Open(restoredDir, []byte("three provisioned seed Stores"), false, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatalf("Open restored: %v", err)
	}
	defer restored.Close()
	if err := restored.Restore(f.index, payload); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if got := restored.ActiveProtocolVersion(); got != 2 {
		t.Fatalf("restored ActiveProtocolVersion = %d, want 2", got)
	}
	if err := restored.Restore(older.index, olderSnap); !errors.Is(err, ErrProtocolDowngrade) {
		t.Fatalf("Restore older protocol snapshot = %v, want ErrProtocolDowngrade", err)
	}
	status, err := restored.ClusterProtocolStatus(testIncarnation, nil)
	if err != nil || len(status.Stores) != 4 {
		t.Fatalf("restored ClusterProtocolStatus = (%+v, %v)", status, err)
	}
}
