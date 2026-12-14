package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func TestAutomaticSplitControllerPublishesAndReplacesChildVoter(t *testing.T) {
	f := openQualificationCluster(t, "execute", false, "secondary:")
	catalogLeader := func() *qualificationStore { return f.leader(catalogGroupID) }
	originalOwner := catalogLeader().node.catalog.Route(2)
	incarnation := originalOwner.Target.ClusterIncarnation
	tickInput := automaticTickRequest{Incarnation: incarnation}
	operator, controller := f.operator, f.controller
	statuses := func() []catalog.AutomaticStatus {
		t.Helper()
		var out struct{ Operations []catalog.AutomaticStatus }
		f.call(catalogLeader(), operator, http.MethodGet, automaticStatusPath, nil, &out, http.StatusOK)
		return out.Operations
	}
	tick := func(want ...string) {
		t.Helper()
		var out automaticTickResult
		f.wait("controller reason "+fmt.Sprint(want), func() bool {
			f.call(catalogLeader(), controller, http.MethodPost, automaticTickPath, tickInput, &out, http.StatusOK)
			return slices.Contains(want, out.Reason)
		})
		t.Logf("controller reason: %s", out.Reason)
	}
	f.call(catalogLeader(), operator, http.MethodPost, automaticTickPath, tickInput, nil, http.StatusForbidden)
	f.call(catalogLeader(), controller, http.MethodGet, automaticPolicyPath, nil, nil, http.StatusForbidden)
	tick("off")

	f.start(4)
	registration := &cluster.SubmitTopologyChangeRequest{
		Id: &cluster.TopologyChangeId{ClusterIncarnation: incarnation, RequestId: bytes.Repeat([]byte{4}, 16)},
		Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{RegisterStore: &cluster.StoreEndpoint{
			StoreId: 4, Origin: f.stores[4].origin,
		}},
	}
	if _, err := f.admin(catalogLeader(), controller).SubmitTopologyChange(f.ctx, connect.NewRequest(registration)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("reconcile-only role can submit topology work: %v", err)
	}
	if _, err := f.admin(catalogLeader(), operator).SubmitTopologyChange(f.ctx, connect.NewRequest(registration)); err != nil {
		t.Fatal(err)
	}
	arbitraryMove := &cluster.SubmitTopologyChangeRequest{
		Id: &cluster.TopologyChangeId{ClusterIncarnation: incarnation, RequestId: bytes.Repeat([]byte{5}, 16)},
		Change: &cluster.SubmitTopologyChangeRequest_MoveReplica{MoveReplica: &cluster.MoveReplica{
			Target: originalOwner.Target, SourceReplicaId: originalOwner.Replicas[0].ReplicaId, DestinationStoreId: 4,
		}},
	}
	if _, err := f.admin(catalogLeader(), controller).SubmitTopologyChange(f.ctx, connect.NewRequest(arbitraryMove)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("reconcile-only role can submit an unrelated move: %v", err)
	}
	keys := [][]byte{[]byte("alpha"), []byte("zulu")}
	requests := make([]*cluster.ApplyRequest, len(keys))
	records := make([]*kv.Record, len(keys))
	for i, key := range keys {
		requests[i] = f.onePhase(originalOwner.Target, key, []byte(fmt.Sprintf("value-%d", i)))
		ack := f.apply(originalOwner.Target.ShardId, requests[i])
		records[i] = &kv.Record{Key: key, Value: requests[i].Request.Mutations[0].GetPutValue(), Revision: ack}
	}
	scan := &cluster.ScanRequest{Target: originalOwner.Target, Keyspace: "default", Limit: 1,
		PhysicalRange: &cluster.PhysicalKeyRange{Start: mvcc.PhysicalPosition("default", nil), End: mvcc.KeyspaceEnd("default")}}
	first := f.scan(scan)
	if !first.GetHasMore() || len(first.Records) != 1 || !proto.Equal(first.Records[0], records[0]) {
		t.Fatalf("first page before split: %v", first)
	}
	// Lose a Catalog leader without invalidating the serving shard's windows.
	if serving := f.leader(originalOwner.Target.ShardId); serving == catalogLeader() {
		next := serving.ID%3 + 1
		if err := serving.node.localReplica(catalogGroupID).raft.TransferLeader(f.ctx, next); err != nil {
			t.Fatal(err)
		}
		f.wait("independent Catalog leadership", func() bool {
			return f.stores[next].node.localReplica(catalogGroupID).raft.IsLeader()
		})
	}
	boundary := mvcc.PhysicalPosition("default", keys[1])

	policy := testSplitPolicy()
	limits := &catalog.AutomaticLimits{
		Operations: 8, OperationBytes: 2 << 20, Shards: 8, Active: 1, PerStore: 1, CooldownSecs: 60, FenceSecs: 75,
	}
	revision := uint64(0)
	configure := func(enabled bool, evidence []automaticEvidence) {
		t.Helper()
		var out catalog.AutomaticCommandResult
		input := automaticPolicyUpdate{Revision: revision, Enabled: &enabled}
		if enabled {
			input.Limits, input.Policy, input.Destinations, input.Evidence = limits, &policy, []uint64{4}, evidence
		}
		f.call(catalogLeader(), operator, http.MethodPost, automaticPolicyPath, input, &out, http.StatusOK)
		if out.Revision != revision+1 {
			t.Fatalf("policy CAS revision %d -> %d", revision, out.Revision)
		}
		revision = out.Revision
	}
	measure := func(at time.Time) []automaticEvidence {
		return []automaticEvidence{{Target: originalOwner.Target, Evidence: testSplitEvidence(at, originalOwner)}}
	}
	configure(true, measure(time.Now().Add(-time.Minute)))
	tick("missing_evidence")
	if got := statuses(); len(got) != 0 {
		t.Fatalf("stale evidence admitted work: %v", got)
	}
	configure(true, measure(time.Now()))
	f.installSplitWindows(originalOwner.Target, keys)
	staging := f.stores[3].node.snapSlots
	for range cap(staging) {
		staging <- struct{}{}
	}
	tick("maintenance")
	for range cap(staging) {
		<-staging
	}
	if got := statuses(); len(got) != 0 {
		t.Fatalf("assigned Store staging pressure admitted work: %v", got)
	}

	other := catalogLeader().node.catalog.Route(3)
	manual := &cluster.SubmitTopologyChangeRequest{
		Id: &cluster.TopologyChangeId{ClusterIncarnation: incarnation, RequestId: bytes.Repeat([]byte{6}, 16)},
		Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{
			Target: other.Target, PhysicalSplitKey: mvcc.PhysicalPosition("secondary", []byte("manual")),
		}},
	}
	blocker := f.stores[catalogLeader().ID%3+1].node
	blocker.inspection.Store(true)
	if _, err := f.admin(catalogLeader(), operator).SubmitTopologyChange(f.ctx, connect.NewRequest(manual)); err != nil {
		t.Fatal(err)
	}
	tick("topology_busy")
	if got := statuses(); len(got) != 0 {
		t.Fatalf("conflicting manual work admitted automation: %v", got)
	}
	blocker.inspection.Store(false)
	f.wait("manual sibling split drained", func() bool {
		_, err := catalogLeader().node.catalog.SplitInspectionRoute(f.ctx, originalOwner.Target)
		return err == nil
	})
	configure(true, measure(time.Now()))
	f.installSplitWindows(originalOwner.Target, keys)
	leader := catalogLeader()
	serving := f.leader(originalOwner.Target.ShardId)
	var delayed *qualificationStore
	for _, peer := range f.stores[1:4] {
		if peer != leader && peer != serving {
			delayed = peer
			break
		}
	}
	f.pauseTopologyFor.Store(delayed.ID)
	defer f.pauseTopologyFor.Store(0)
	leader.dropAdmissionReply.Store(true)
	var replyErr error
	f.wait("admission with a discarded HTTP response", func() bool {
		_, _, replyErr = f.exchange(leader, controller, http.MethodPost, automaticTickPath, tickInput)
		return replyErr != nil && !leader.dropAdmissionReply.Load()
	})
	id := catalog.AutomaticSplitID(originalOwner.Target, revision)
	splitID := &cluster.TopologyChangeId{ClusterIncarnation: incarnation, RequestId: id[:]}
	t.Logf("admission response discarded: split=%x transport=%v", id, replyErr)
	if got := statuses(); len(got) != 1 || !proto.Equal(got[0].Decision.Id, splitID) || got[0].Placement == nil || got[0].Placement.Destination != 4 {
		t.Fatalf("ambiguous response lost or changed the split plan: %+v", got)
	}
	f.wait("child quorum published before the last inherited voter bootstrapped", func() bool {
		var out automaticTickResult
		f.call(catalogLeader(), controller, http.MethodPost, automaticTickPath, tickInput, &out, http.StatusOK)
		got := statuses()
		if len(got) != 1 || got[0].MoveDecision != nil || !proto.Equal(got[0].Decision.Id, splitID) {
			t.Fatalf("placement started before all inherited voters finished bootstrapping: %+v", got)
		}
		return got[0].Decision.State == cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED &&
			got[0].PlacementState == "waiting_for_bootstrap"
	})
	t.Logf("published with inherited Store %d delayed; no relocation admitted", delayed.ID)
	configure(false, nil)
	f.pauseTopologyFor.Store(0)

	f.stop(leader)
	if next := catalogLeader(); next == leader {
		t.Fatal("the stopped Catalog leader did not lose leadership")
	}
	f.start(leader.ID)
	var disabled catalog.AutomaticStatus
	f.wait("disabled split completed with no newly admitted relocation", func() bool {
		var out automaticTickResult
		f.call(catalogLeader(), controller, http.MethodPost, automaticTickPath, tickInput, &out, http.StatusOK)
		got := statuses()
		if len(got) != 1 || got[0].MoveDecision != nil || !proto.Equal(got[0].Decision.Id, splitID) {
			t.Fatalf("disable/restart changed the journal or admitted a relocation: %+v", got)
		}
		disabled = got[0]
		return disabled.Decision.State == cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED &&
			disabled.PlacementNote == catalog.PlacementDisabled
	})
	parent := catalogLeader().node.catalog.Lookup(mvcc.PhysicalPosition("default", keys[0]))
	child := catalogLeader().node.catalog.Lookup(boundary)
	if parent.Target.ShardId != originalOwner.Target.ShardId || parent.Target.RangeEpoch <= originalOwner.Target.RangeEpoch ||
		child.Target.ShardId == parent.Target.ShardId || !bytes.Equal(parent.Range.End, boundary) ||
		!bytes.Equal(child.Range.Start, boundary) || !bytes.Equal(child.Range.End, originalOwner.Range.End) {
		t.Fatalf("split did not publish the exact adjacent ranges: parent=%v child=%v", parent, child)
	}
	configure(true, nil) // Resume only the recorded placement, not fresh split admission.
	destination := f.stores[4]
	for range cap(destination.node.snapSlots) {
		destination.node.snapSlots <- struct{}{}
	}
	f.wait("placement preflight sees destination staging pressure", func() bool {
		var out automaticTickResult
		f.call(catalogLeader(), controller, http.MethodPost, automaticTickPath, tickInput, &out, http.StatusOK)
		got := statuses()
		if len(got) != 1 || got[0].MoveDecision != nil || !proto.Equal(got[0].Decision, disabled.Decision) {
			t.Fatalf("resource pressure changed the published decision or admitted relocation: %v", got)
		}
		return got[0].PlacementNote == catalog.PlacementUnhealthy
	})
	for range cap(destination.node.snapSlots) {
		<-destination.node.snapSlots
	}
	destination.pauseRaft.Store(true)
	f.wait("bound placement is admitted but cannot catch up its learner", func() bool {
		var out automaticTickResult
		f.call(catalogLeader(), controller, http.MethodPost, automaticTickPath, tickInput, &out, http.StatusOK)
		got := statuses()
		if len(got) != 1 || !proto.Equal(got[0].Decision, disabled.Decision) || got[0].PlacementState == "moved" {
			t.Fatalf("unexpected movement while the learner is disconnected: %v", got)
		}
		return got[0].MoveDecision != nil
	})
	configure(false, nil)
	destination.pauseRaft.Store(false)
	var moved catalog.AutomaticStatus
	f.wait("the same split's bound relocation", func() bool {
		var out automaticTickResult
		f.call(catalogLeader(), controller, http.MethodPost, automaticTickPath, tickInput, &out, http.StatusOK)
		got := statuses()
		if len(got) != 1 || !proto.Equal(got[0].Decision, disabled.Decision) ||
			got[0].Placement == nil || *got[0].Placement != *disabled.Placement {
			t.Fatalf("retry changed the split decision or bound move: %+v", got)
		}
		moved = got[0]
		return moved.PlacementState == "moved"
	})
	if moved.MoveDecision == nil || !bytes.Equal(moved.MoveDecision.Id.RequestId, moved.Placement.ID[:]) {
		t.Fatalf("unexpected relocation decision: %+v", moved)
	}
	t.Logf("split=%x move=%x replaced Store %d with Store %d", id, moved.Placement.ID,
		moved.Placement.SourceStore, moved.Placement.Destination)
	finalParent := catalogLeader().node.catalog.Lookup(mvcc.PhysicalPosition("default", keys[0]))
	finalChild := catalogLeader().node.catalog.Lookup(boundary)
	if !proto.Equal(finalParent, parent) || finalChild.Target.RangeEpoch != child.Target.RangeEpoch ||
		finalChild.Target.MembershipVersion != child.Target.MembershipVersion+3 {
		t.Fatalf("relocation changed ownership or did not complete all membership steps: %v %v", finalParent, finalChild)
	}
	var newVoter uint64
	var voterIDs []uint64
	for _, voter := range finalChild.Replicas {
		if voter.Learner || voter.Store.StoreId == moved.Placement.SourceStore {
			t.Fatalf("learner or retired voter remains: %v", finalChild)
		}
		if voter.Store.StoreId == 4 {
			newVoter = voter.ReplicaId
		}
		voterIDs = append(voterIDs, voter.ReplicaId)
	}
	slices.Sort(voterIDs)
	if len(voterIDs) != 3 || newVoter == 0 {
		t.Fatalf("destination is not a Catalog voter: %v", finalChild)
	}
	childLeader := f.leader(finalChild.Target.ShardId)
	local := childLeader.node.localReplica(finalChild.Target.ShardId)
	raft, err := local.raft.Status(f.ctx)
	if err != nil || !slices.Equal(sortedIDs(raft.Progress), voterIDs) || raft.Progress[newVoter].IsLearner {
		t.Fatalf("Catalog voter set is not the applied Raft configuration: %v, %v", raft, err)
	}
	if childLeader.ID != 4 {
		if err := local.raft.TransferLeader(f.ctx, newVoter); err != nil {
			t.Fatal(err)
		}
	}
	f.wait("the new voter serves from its recovered state", func() bool {
		r := f.stores[4].node.localReplica(finalChild.Target.ShardId)
		return r != nil && r.raft.IsLeader() && proto.Equal(r.shardState.Target(), finalChild.Target)
	})
	for i, owner := range []*cluster.ShardRoute{finalParent, finalChild} {
		scan.Target = owner.Target
		scan.PhysicalAfterKey = mvcc.PhysicalPosition("default", keys[0])
		scan.PhysicalRange = &cluster.PhysicalKeyRange{
			Start: mvcc.PhysicalPosition("default", nil), End: mvcc.KeyspaceEnd("default"),
		}
		if i == 0 {
			scan.PhysicalRange.End = bytes.Clone(boundary)
		} else {
			scan.PhysicalRange.Start, scan.PhysicalAfterKey = bytes.Clone(boundary), nil
		}
		page := f.scan(scan)
		if page.GetHasMore() || i == 0 && len(page.Records) != 0 ||
			i == 1 && (len(page.Records) != 1 || !proto.Equal(page.Records[0], records[1])) {
			t.Fatalf("continuation across the published ranges: %v", page)
		}
		replay := proto.CloneOf(requests[i])
		replay.Target = owner.Target
		if got := f.apply(owner.Target.ShardId, replay); !bytes.Equal(got, records[i].Revision) {
			t.Fatalf("exact acknowledgement changed across split and move: %x != %x", got, records[i].Revision)
		}
	}
}

func TestAutomaticSplitWithoutEligibleDestination(t *testing.T) {
	f := openQualificationCluster(t, "execute", false, "secondary:")
	current := func() *qualificationStore { return f.leader(catalogGroupID) }
	original := current().node.catalog.Route(2)
	keys := [][]byte{[]byte("alpha"), []byte("zulu")}
	rcpts := make([]*cluster.ApplyRequest, len(keys))
	records := make([]*kv.Record, len(keys))
	for i, key := range keys {
		value := []byte(fmt.Sprintf("intact-%d", i))
		rcpts[i] = f.onePhase(original.Target, key, value)
		records[i] = &kv.Record{Key: key, Value: value, Revision: f.apply(2, rcpts[i])}
	}
	policy, enabled := testSplitPolicy(), true
	var configured catalog.AutomaticCommandResult
	f.call(current(), f.operator, http.MethodPost, automaticPolicyPath, automaticPolicyUpdate{
		Enabled: &enabled, Policy: &policy, Destinations: []uint64{1, 2, 3},
		Limits: &catalog.AutomaticLimits{
			Operations: 8, OperationBytes: 2 << 20, Shards: 8, Active: 1, PerStore: 1, CooldownSecs: 60, FenceSecs: 75,
		},
		Evidence: []automaticEvidence{{Target: original.Target, Evidence: testSplitEvidence(time.Now(), original)}},
	}, &configured, http.StatusOK)
	f.installSplitWindows(original.Target, keys)
	id := catalog.AutomaticSplitID(original.Target, configured.Revision)
	change := &cluster.TopologyChangeId{ClusterIncarnation: original.Target.ClusterIncarnation, RequestId: id[:]}
	f.wait("split-only terminal decision with no useful eligible destination", func() bool {
		var tick automaticTickResult
		f.call(current(), f.controller, http.MethodPost, automaticTickPath,
			automaticTickRequest{Incarnation: change.ClusterIncarnation}, &tick, http.StatusOK)
		var status struct{ Operations []catalog.AutomaticStatus }
		f.call(current(), f.operator, http.MethodGet, automaticStatusPath, nil, &status, http.StatusOK)
		if len(status.Operations) == 0 {
			return false
		}
		if len(status.Operations) != 1 || !proto.Equal(status.Operations[0].Decision.Id, change) ||
			status.Operations[0].Placement != nil || status.Operations[0].MoveDecision != nil {
			t.Fatalf("split planned an invalid or duplicate move to an existing voter: %+v", status)
		}
		return status.Operations[0].Decision.State == cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED
	})
	for i, key := range keys {
		owner := current().node.catalog.Lookup(mvcc.PhysicalPosition("default", key))
		var stores []uint64
		for _, voter := range owner.Replicas {
			if voter.Learner {
				t.Fatalf("split-only group has a learner: %v", owner)
			}
			stores = append(stores, voter.Store.StoreId)
		}
		slices.Sort(stores)
		if !slices.Equal(stores, []uint64{1, 2, 3}) ||
			!mvcc.Contains(owner.Range, mvcc.PhysicalPosition("default", key)) ||
			(i == 0) != (owner.Target.ShardId == original.Target.ShardId) {
			t.Fatalf("split-only voters or ownership changed unexpectedly: %v", owner)
		}
		rcpts[i].Target = owner.Target
		if got := f.apply(owner.Target.ShardId, rcpts[i]); !bytes.Equal(got, records[i].Revision) {
			t.Fatalf("split-only replay changed the acknowledged revision: %x", got)
		}
		bounds := &cluster.PhysicalKeyRange{Start: mvcc.PhysicalPosition("default", nil), End: mvcc.KeyspaceEnd("default")}
		if i == 0 {
			bounds.End = owner.Range.End
		} else {
			bounds.Start = owner.Range.Start
		}
		page := f.scan(&cluster.ScanRequest{Target: owner.Target, Keyspace: "default", Limit: 1, PhysicalRange: bounds})
		if len(page.Records) != 1 || !proto.Equal(page.Records[0], records[i]) || page.HasMore {
			t.Fatalf("split-only range did not return its exact page: %v", page)
		}
	}
	t.Logf("split=%x succeeded with exactly the inherited voters on both ranges and no move", id)
}

func TestAutomaticSplitExpiresWithoutFencing(t *testing.T) {
	f := openQualificationCluster(t, "execute", false, "secondary:")
	leader := f.leader(catalogGroupID)
	parent := leader.node.catalog.Route(2)
	boundary := mvcc.PhysicalPosition("default", []byte("m"))
	policy, enabled := testSplitPolicy(), true
	var configured catalog.AutomaticCommandResult
	f.call(leader, f.operator, http.MethodPost, automaticPolicyPath, automaticPolicyUpdate{
		Enabled: &enabled, Policy: &policy,
		Limits: &catalog.AutomaticLimits{
			Operations: 8, OperationBytes: 2 << 20, Shards: 8, Active: 1, PerStore: 1, CooldownSecs: 60, FenceSecs: 1,
		},
		Evidence: []automaticEvidence{{Target: parent.Target, Evidence: testSplitEvidence(time.Now(), parent)}},
	}, &configured, http.StatusOK)
	id := catalog.AutomaticSplitID(parent.Target, configured.Revision)
	change := &cluster.TopologyChangeId{ClusterIncarnation: parent.Target.ClusterIncarnation, RequestId: id[:]}
	// Start with an expired assignment without racing a live fence deadline.
	command, err := catalog.AutomaticCommand(catalog.AutomaticCommandInput{
		Action: catalog.AdmitAutomaticSplit, Now: time.Now().Unix() - 2,
		Revision: configured.Revision, ID: id, Target: parent.Target, Boundary: boundary,
	})
	if err != nil {
		t.Fatal(err)
	}
	applied, err := leader.node.localReplica(catalogGroupID).raft.Propose(f.ctx, command)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.DecodeAutomatic(applied); err != nil {
		t.Fatal(err)
	}
	f.wait("terminal automatic split expiry", func() bool {
		current := f.leader(catalogGroupID).node.catalog
		status, err := current.AutomaticStatus(change)
		if err != nil {
			t.Fatal(err)
		}
		switch status.Decision.GetState() {
		case cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_IN_PROGRESS:
			return false
		case cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_FAILED:
			if strings.Contains(status.Decision.GetDetail(), "expired without a durable fence") &&
				proto.Equal(current.Lookup(boundary), parent) {
				return true
			}
		}
		t.Fatalf("unexpected split result or ownership after expiry: %+v", status)
		return false
	})
	key, value := []byte("zulu"), []byte("still owned by parent")
	revision := f.apply(parent.Target.ShardId, f.onePhase(parent.Target, key, value))
	page := f.scan(&cluster.ScanRequest{
		Target: parent.Target, Keyspace: "default", Limit: 1,
		PhysicalRange: &cluster.PhysicalKeyRange{Start: boundary, End: mvcc.KeyspaceEnd("default")},
	})
	want := &kv.Record{Key: key, Value: value, Revision: revision}
	if page.HasMore || len(page.Records) != 1 || !proto.Equal(page.Records[0], want) {
		t.Fatalf("parent did not serve the exact acknowledged write after expiry: %v", page)
	}
}

type qualificationCluster struct {
	t                *testing.T
	ctx              context.Context
	stores           []*qualificationStore
	operator         *identity.Credentials
	controller       *identity.Credentials
	writer           *identity.Credentials
	pauseTopologyFor atomic.Uint64
}

type qualificationStore struct {
	ID                 uint64
	cfg                config.Config
	origin             string
	listener           net.Listener
	credentials        *identity.Credentials
	clientsMu          sync.Mutex
	clients            map[*identity.Credentials]*http.Client
	node               *Node
	http               *http.Server
	done               chan error
	dropAdmissionReply atomic.Bool
	pauseRaft          atomic.Bool
	pauseRaftMessages  atomic.Bool
}

func openQualificationCluster(t *testing.T, mode string, reclaim bool, split string) *qualificationCluster {
	t.Helper()
	f := newQualificationCluster(t, mode, reclaim, split)
	for id := uint64(1); id <= 3; id++ {
		f.start(id)
	}
	return f
}

func newQualificationCluster(t *testing.T, mode string, reclaim bool, split string) *qualificationCluster {
	t.Helper()
	return newQualificationClusterWithStores(t, mode, reclaim, split, 4)
}

func newQualificationClusterWithStores(t *testing.T, mode string, reclaim bool, split string, storeCount int) *qualificationCluster {
	t.Helper()
	f := newQualificationClusterFromDefaults(t, mode, split, storeCount)
	for _, peer := range f.stores[1:] {
		peer.cfg.ReclaimTransactions = reclaim
	}
	return f
}

// Leave all tuning parameters at their parsed defaults until a test explicitly
// changes them. This also applies to nodes opened for a restore.
func newQualificationClusterFromDefaults(t *testing.T, mode, split string, storeCount int) *qualificationCluster {
	t.Helper()
	if storeCount < 3 {
		t.Fatalf("storeCount must be >= 3, got %d", storeCount)
	}
	dir := os.Getenv("HITCH_NATIVE_PKI_DIR")
	if dir == "" {
		t.Skip("set HITCH_NATIVE_PKI_DIR to a disposable deploy/compose/pki.go fixture")
	}
	certs := func(folder string) identity.Files {
		return identity.Files{CAFile: filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, folder, "cert.pem"), KeyFile: filepath.Join(dir, folder, "key.pem")}
	}
	load := func(folder string, id identity.Identity) *identity.Credentials {
		t.Helper()
		credentials, err := identity.Load(certs(folder), id)
		if err != nil {
			t.Fatal(err)
		}
		return credentials
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)
	f := &qualificationCluster{t: t, ctx: ctx,
		stores:     make([]*qualificationStore, storeCount+1),
		operator:   load("operator", identity.Identity{Role: identity.OperatorRole, ID: "test-operator"}),
		controller: load("split-controller-1", identity.SplitController(1)),
		writer:     load("coordinator", identity.Identity{Role: identity.CoordinatorRole, ID: "test-coordinator"}),
	}
	seed := make(map[uint64]string)
	for id := uint64(1); id <= uint64(storeCount); id++ {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = listener.Close() })
		folder := fmt.Sprintf("store-%d", id)
		peer := &qualificationStore{ID: id, listener: listener, origin: "https://" + listener.Addr().String(),
			credentials: load(folder, identity.Store(id)), clients: make(map[*identity.Credentials]*http.Client)}
		if id <= 3 {
			seed[id] = peer.origin
		}
		f.stores[id] = peer
	}
	seeds := fmt.Sprintf("1=%s,2=%s,3=%s", seed[1], seed[2], seed[3])
	for _, peer := range f.stores[1:] {
		values := map[string]string{
			"HITCH_STORE_SEEDS": seeds, "HITCH_STORE_TRAFFIC_SPLIT_MODE": mode,
		}
		if split != "" {
			values["HITCH_STORE_SPLITS"] = split
		}
		peer.cfg = testBootstrapConfig(t, values)
		peer.cfg.StoreID, peer.cfg.ListenAddr = peer.ID, peer.listener.Addr().String()
		if peer.ID > 3 {
			peer.cfg.Bootstrap, peer.cfg.Incarnation, peer.cfg.InitialSplits = false, nil, nil
		}
		t.Cleanup(func() {
			if peer.node != nil {
				f.stop(peer)
			}
			peer.clientsMu.Lock()
			for _, client := range peer.clients {
				client.CloseIdleConnections()
			}
			peer.clientsMu.Unlock()
		})
	}
	return f
}

func (f *qualificationCluster) start(id uint64) {
	f.startWith(id, nil, nil)
}

func (f *qualificationCluster) startWith(id uint64, trial *appliedTrialConfig, wrap func(http.Handler) http.Handler) {
	f.t.Helper()
	p := f.stores[id]
	if p.listener == nil {
		var err error
		p.listener, err = net.Listen("tcp", p.cfg.ListenAddr)
		if err != nil {
			f.t.Fatal(err)
		}
	}
	var err error
	p.node, err = openNodeContext(f.ctx, p.cfg, p.credentials, trial)
	if err != nil {
		f.t.Fatal(err)
	}
	handler := p.node.Handler()
	if wrap != nil {
		handler = wrap(handler)
	}
	p.http = &http.Server{TLSConfig: p.credentials.ServerTLS(), ReadHeaderTimeout: time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if paused := f.pauseTopologyFor.Load(); paused != 0 && r.URL.Path == clusterv1connect.PlacementServiceReconcileStoreProcedure {
				caller, err := identity.Peer(r.TLS)
				if err == nil && caller == identity.Store(paused) {
					http.Error(w, "qualification fixture: topology polling temporarily delayed", http.StatusServiceUnavailable)
					return
				}
			}
			pause := p.pauseRaft.Load()
			if r.URL.Path == clusterv1connect.RaftTransportServiceSendMessagesProcedure &&
				(pause || p.pauseRaftMessages.Load()) ||
				r.URL.Path == clusterv1connect.RaftTransportServiceInstallSnapshotProcedure && pause {
				http.Error(w, "qualification fixture: destination peer temporarily unreachable", http.StatusServiceUnavailable)
				return
			}
			if r.URL.Path != automaticTickPath || !p.dropAdmissionReply.Load() {
				handler.ServeHTTP(w, r)
				return
			}
			recorded := httptest.NewRecorder()
			handler.ServeHTTP(recorded, r)
			var result automaticTickResult
			if recorded.Code == http.StatusOK && json.Unmarshal(recorded.Body.Bytes(), &result) == nil &&
				result.Reason == "admitted" && p.dropAdmissionReply.CompareAndSwap(true, false) {
				panic(http.ErrAbortHandler)
			}
			for key, values := range recorded.Header() {
				w.Header()[key] = values
			}
			w.WriteHeader(recorded.Code)
			_, _ = w.Write(recorded.Body.Bytes())
		}),
	}
	server, listener, done := p.http, p.listener, make(chan error, 1)
	p.done = done
	go func() { done <- server.ServeTLS(listener, "", "") }()
}

func (f *qualificationCluster) stop(p *qualificationStore) {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := p.http.Shutdown(ctx)
	if err != nil {
		err = errors.Join(err, p.http.Close())
	}
	if serveErr := <-p.done; !errors.Is(serveErr, http.ErrServerClosed) {
		err = errors.Join(err, serveErr)
	}
	if err := errors.Join(err, p.node.Close()); err != nil {
		f.t.Error(err)
	}
	p.node, p.listener = nil, nil
}

func (f *qualificationCluster) wait(description string, ready func() bool) {
	f.t.Helper()
	deadline := time.Now().Add(25 * time.Second)
	for f.ctx.Err() == nil && time.Now().Before(deadline) {
		if ready() {
			return
		}
		time.Sleep(60 * time.Millisecond)
	}
	f.t.Fatalf("timed out waiting for %s", description)
}

func (f *qualificationCluster) leader(group uint64) *qualificationStore {
	f.t.Helper()
	var leader *qualificationStore
	f.wait(fmt.Sprintf("Raft leader for group %d", group), func() bool {
		for _, peer := range f.stores[1:] {
			if peer.node != nil {
				if r := peer.node.localReplica(group); r != nil && r.raft.IsLeader() {
					leader = peer
					return true
				}
			}
		}
		return false
	})
	return leader
}

func (f *qualificationCluster) client(p *qualificationStore, credential *identity.Credentials) *http.Client {
	p.clientsMu.Lock()
	defer p.clientsMu.Unlock()
	if p.clients[credential] == nil {
		p.clients[credential] = &http.Client{Transport: credential.ClientTransport(identity.Store(p.ID)), Timeout: 11 * time.Second}
	}
	return p.clients[credential]
}

func (f *qualificationCluster) admin(p *qualificationStore, credential *identity.Credentials) clusterv1connect.TopologyAdminServiceClient {
	return clusterv1connect.NewTopologyAdminServiceClient(f.client(p, credential), p.origin)
}

func qualificationChangeID(incarnation []byte, id byte) *cluster.TopologyChangeId {
	return &cluster.TopologyChangeId{ClusterIncarnation: incarnation, RequestId: bytes.Repeat([]byte{id}, 16)}
}

func (f *qualificationCluster) balanceLeaders() {
	f.t.Helper()
	var report leaderBalanceReport
	f.wait("balanced cluster leadership", func() bool {
		code, raw, err := f.exchange(f.stores[1], f.operator, http.MethodPost, leaderBalancePath, leaderBalanceInput{TimeoutMs: 4000})
		if err != nil || code != http.StatusOK {
			return false
		}
		if err := json.Unmarshal(raw, &report); err != nil {
			f.t.Fatal(err)
		}
		return report.JointLeadersBalanced && report.DataShardsBalanced
	})
}

func (f *qualificationCluster) topology(request *cluster.SubmitTopologyChangeRequest) {
	f.t.Helper()
	submitDeadline := time.Now().Add(15 * time.Second)
	var submitErr error
	for f.ctx.Err() == nil && time.Now().Before(submitDeadline) {
		leader := f.leader(catalogGroupID)
		_, submitErr = f.admin(leader, f.operator).SubmitTopologyChange(f.ctx, connect.NewRequest(request))
		if submitErr == nil {
			break
		}
		if connect.CodeOf(submitErr) != connect.CodeUnavailable {
			f.t.Fatalf("submit topology operation: %v", submitErr)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if submitErr != nil {
		f.t.Fatalf("submit topology operation: %v", submitErr)
	}
	f.wait(fmt.Sprintf("topology operation %x", request.Id.RequestId), func() bool {
		leader := f.leader(catalogGroupID)
		operation, err := leader.node.catalog.Operation(request.Id)
		if err != nil {
			f.t.Fatal(err)
		}
		switch operation.State {
		case cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED:
			return len(leader.node.catalog.ActiveTransitionShards()) == 0
		case cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_IN_PROGRESS:
			return false
		default:
			f.t.Fatalf("topology operation did not succeed: %v", operation)
			return false
		}
	})
}

func (f *qualificationCluster) exchange(p *qualificationStore, credentials *identity.Credentials, method, path string, input any) (int, []byte, error) {
	raw, err := json.Marshal(input)
	if err != nil {
		return 0, nil, err
	}
	request, err := http.NewRequestWithContext(f.ctx, method, p.origin+path, bytes.NewReader(raw))
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	reply, err := f.client(p, credentials).Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer reply.Body.Close()
	raw, err = io.ReadAll(io.LimitReader(reply.Body, splitMaxBody+1))
	return reply.StatusCode, raw, err
}

func (f *qualificationCluster) call(p *qualificationStore, credentials *identity.Credentials, method, path string, input, output any, want int) {
	f.t.Helper()
	code, raw, err := f.exchange(p, credentials, method, path, input)
	if err != nil || code != want {
		f.t.Fatalf("Store %d %s %s: HTTP %d %s (%v); want %d", p.ID, method, path, code, raw, err, want)
	}
	if output != nil {
		if err := json.Unmarshal(raw, output); err != nil {
			f.t.Fatal(err)
		}
	}
}

var qualificationAttemptCounter atomic.Uint64

func (f *qualificationCluster) onePhase(target *cluster.ShardTarget, key, value []byte) *cluster.ApplyRequest {
	f.t.Helper()
	attempt := make([]byte, 16)
	binary.BigEndian.PutUint64(attempt[:8], uint64(time.Now().UnixNano()))
	binary.BigEndian.PutUint64(attempt[8:], qualificationAttemptCounter.Add(1))
	return &cluster.ApplyRequest{Target: target,
		Transaction: &cluster.TxnRef{Keyspace: "default", AttemptId: attempt, PrimaryKey: key,
			ClusterIncarnation: target.ClusterIncarnation, CoordinatorId: "test-coordinator"},
		Request: &kv.ApplyRequest{Keyspace: "default",
			Mutations: []*kv.Mutation{{Key: key, Operation: &kv.Mutation_PutValue{PutValue: value}}}},
	}
}

func (f *qualificationCluster) apply(group uint64, request *cluster.ApplyRequest) []byte {
	f.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	var lastErr error
	for f.ctx.Err() == nil && time.Now().Before(deadline) {
		leader := f.leader(group)
		client := clusterv1connect.NewStoreKVServiceClient(f.client(leader, f.writer), leader.origin)
		result, err := client.Apply(f.ctx, connect.NewRequest(request))
		if err == nil && result.Msg.GetResponse().GetApplied() != nil {
			return result.Msg.GetResponse().GetApplied().Revision
		}
		lastErr = err
		if connect.CodeOf(err) != connect.CodeUnavailable {
			f.t.Fatalf("Store apply: %v, %v", result, err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	f.t.Fatalf("Store apply timed out after leader retries: %v", lastErr)
	return nil
}

func (f *qualificationCluster) scan(request *cluster.ScanRequest) *cluster.ScanResponse {
	f.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	var lastErr error
	for f.ctx.Err() == nil && time.Now().Before(deadline) {
		leader := f.leader(request.Target.ShardId)
		client := clusterv1connect.NewStoreKVServiceClient(f.client(leader, f.writer), leader.origin)
		result, err := client.Scan(f.ctx, connect.NewRequest(request))
		if err == nil {
			return result.Msg
		}
		lastErr = err
		if connect.CodeOf(err) != connect.CodeUnavailable {
			f.t.Fatal(err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	f.t.Fatalf("Store scan timed out after leader retries: %v", lastErr)
	return nil
}

func (f *qualificationCluster) installSplitWindows(target *cluster.ShardTarget, keys [][]byte) {
	f.t.Helper()
	leader := f.leader(target.ShardId).node
	epoch, ok := localSplitEpoch(leader.localReplica(target.ShardId), target)
	if !ok {
		f.t.Fatal("no current serving term for the qualification samples")
	}
	// Backdate only the demand samples; the real Catalog and Store checks use
	// live time, health, capacity, and current Raft state.
	now := time.Now().Add(-splitHistoryWindows*splitWindowDuration - time.Second)
	sampler := newSplitSampler(func() time.Time { return now }, splitWindowDuration)
	recordTestSplitWork(sampler, &now, func(_, _ int) {
		for range 6 {
			for _, key := range keys {
				physical := mvcc.PhysicalPosition("default", key)
				sampler.record(target.ShardId, epoch, splitFirst, splitWorkItem{
					kind: splitGet, low: physical, high: physical, work: splitWork{Reads: 1, Bytes: 16},
				})
			}
		}
	}, splitHistoryWindows)
	current := leader.splitSampler
	current.mu.Lock()
	current.start, current.shards = sampler.start, sampler.shards
	current.mu.Unlock()
}
