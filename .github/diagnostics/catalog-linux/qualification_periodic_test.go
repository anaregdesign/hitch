package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

// Use the production clock, sampler, Store startup, and controller. The only
// manual topology operation is registration of the fourth, empty Store.
func TestQualificationPeriodicSplitMeasured(t *testing.T) {
	f := newQualificationCluster(t, "execute", false, "00000002,000000026d")
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	f.ctx = ctx
	var ledger diagReceiptLedger
	f.observeRequest = func(r *http.Request) { ledger.observe(t, r) }
	ctx = context.WithValue(ctx, periodicReceiptKey{}, &periodicReceipts{f, &ledger})
	pki := os.Getenv("HITCH_NATIVE_PKI_DIR")
	f.stores[1].cfg.SplitControllerTLS = identity.Files{
		CAFile: filepath.Join(pki, "ca.pem"), CertFile: filepath.Join(pki, "split-controller-1", "cert.pem"),
		KeyFile: filepath.Join(pki, "split-controller-1", "key.pem"),
	}
	incarnation := make([]byte, 16)
	rand.Read(incarnation)
	for id := uint64(1); id <= 3; id++ {
		f.stores[id].cfg.Incarnation = incarnation
		f.start(id)
	}
	authority := f.leader(catalogGroupID)
	routes := authority.node.catalog.Routes()
	if len(routes) != 3 {
		t.Fatalf("expected a target and two calibration shards, got %d ranges", len(routes))
	}
	orig := authority.node.catalog.Lookup(mvcc.PhysicalPosition(1, []byte("alpha")))
	cal := authority.node.catalog.Lookup(mvcc.PhysicalPosition(2, []byte("b")))
	other := authority.node.catalog.Lookup(mvcc.PhysicalPosition(2, []byte("z")))
	if orig == nil || cal == nil || other == nil || orig.Target.ShardId == cal.Target.ShardId ||
		cal.Target.ShardId == other.Target.ShardId || other.Target.ShardId == orig.Target.ShardId {
		t.Fatal("fixture did not separate the target from the two calibration key ranges")
	}
	catalogLeader := func() *qualificationStore { return f.leader(catalogGroupID) }
	f.start(4)
	f.topology(&cluster.SubmitTopologyChangeRequest{
		Id: qualificationChangeID(orig.Target.ClusterIncarnation, 4),
		Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{RegisterStore: &cluster.StoreEndpoint{
			StoreId: 4, Origin: f.stores[4].origin,
		}},
	})
	t.Cleanup(func() {
		if t.Failed() {
			periodicFailureState(f)
		}
	})
	serving := f.leader(orig.Target.ShardId)
	// Match leadership for the whole calibration; do not put Catalog
	// commits on the same leader that is being probed for extra data work.
	extra := periodicPlaceLeader(f, cal.Target.ShardId, serving.ID%3+1)
	catalogHost := periodicPlaceLeader(f, catalogGroupID, extra.ID%3+1)
	secondary := periodicPlaceLeader(f, other.Target.ShardId, serving.ID)
	if serving != f.leader(orig.Target.ShardId) {
		t.Fatal("target leadership changed during fixture setup")
	}
	t.Logf("initial target=%d leader=Store%d calibration=%d additional_leader=Store%d second_participant=%d leader=Store%d Catalog=Store%d",
		orig.Target.ShardId, serving.ID, cal.Target.ShardId, extra.ID, other.Target.ShardId, secondary.ID, catalogHost.ID)

	var eventsMu sync.Mutex
	var events []sdk.Event
	main, aux := periodicSDK(f, pki, func(event sdk.Event) {
		switch event.Kind {
		case sdk.EventCatalog, sdk.EventApply, sdk.EventPhase, sdk.EventStoreRPC:
			eventsMu.Lock()
			events = append(events, event)
			eventsMu.Unlock()
		}
	})
	left, right := []byte("alpha"), []byte("zulu")
	want := []*kv.Record{
		periodicPut(t, ctx, main, left, bytes.Repeat([]byte{0x12}, 1024)),
		periodicPut(t, ctx, main, right, bytes.Repeat([]byte{0x34}, 1024)),
	}
	readCal := periodicPut(t, ctx, aux, []byte("b"), bytes.Repeat([]byte{0x56}, 1024))
	warm := []byte("fixture control before wall-clock measurement")
	warmRevision := periodicApply(t, ctx, aux, periodicMutation([]byte("c-warm"), warm), periodicMutation([]byte("y-warm"), warm))
	for _, key := range [][]byte{[]byte("c-warm"), []byte("y-warm")} {
		periodicGet(t, ctx, aux, &kv.Record{Key: key, Value: warm, Revision: warmRevision})
	}
	page, err := main.Scan(ctx, &kv.ScanRequest{Limit: 1})
	if err != nil || len(page.GetRecords()) != 1 || !proto.Equal(page.Records[0], want[0]) || len(page.GetNextPageToken()) == 0 {
		t.Fatalf("initial SDK Scan did not return the acknowledged lower row and a cursor: %v", err)
	}
	boundary := mvcc.PhysicalPosition(1, right)

	type policyResponse struct {
		Incarnation []byte                   `json:"incarnation"`
		Policy      *catalog.AutomaticPolicy `json:"configuration"`
	}
	readPolicy := func() policyResponse {
		var out policyResponse
		f.call(catalogLeader(), f.operator, http.MethodGet, automaticPolicyPath, nil, &out, http.StatusOK)
		return out
	}
	statuses := func() []catalog.AutomaticStatus {
		var out struct{ Operations []catalog.AutomaticStatus }
		f.call(catalogLeader(), f.operator, http.MethodGet, automaticStatusPath, nil, &out, http.StatusOK)
		return out.Operations
	}
	checkUnchanged := func() {
		if len(statuses()) != 0 || !slices.EqualFunc(routes, catalogLeader().node.catalog.Routes(), func(a, b *cluster.ShardRoute) bool {
			return proto.Equal(a, b)
		}) {
			t.Fatal("automation changed the range map without operator opt-in")
		}
	}
	if out := readPolicy(); out.Policy != nil || !bytes.Equal(out.Incarnation, orig.Target.ClusterIncarnation) {
		t.Fatal("fixture was not initially off or was bound to the wrong incarnation")
	}
	f.wait("unconfigured periodic off tick", func() bool { return periodicReasonCount(f, "off") > 0 })
	checkUnchanged()

	const maxLag = 32
	before := periodicHeadroom(f, orig, maxLag)
	targetReplica := serving.node.localReplica(orig.Target.ShardId)
	calReplica := extra.node.localReplica(cal.Target.ShardId)
	catReplica := catalogHost.node.localReplica(catalogGroupID)
	catEpoch := catReplica.raft.OperationalState()
	targetEpoch, targetHere := localSplitEpoch(targetReplica, orig.Target)
	calEpoch, calHere := localSplitEpoch(calReplica, cal.Target)
	if !targetHere || !calHere {
		t.Fatal("target/calibration leadership changed before real sampling")
	}
	sampler := serving.node.splitSampler
	start := sampler.start.Add(time.Duration(sampler.windowNumber(time.Now())+1) * splitWindowDuration)
	end := start.Add(splitHistoryWindows * splitWindowDuration)
	t.Logf("real window start=%s cutoff=%s target_term_marker=%d calibration_term_marker=%d offer_target_and_aux_get_per_s=4 each extra_2pc_1pc_scan_per_s=0.1 each",
		start.UTC().Format(time.RFC3339Nano), end.UTC().Format(time.RFC3339Nano), targetEpoch.election, calEpoch.election)
	catProposalBefore := periodicCatalogProposals(catalogHost)
	eventsMu.Lock()
	events = nil
	eventsMu.Unlock()
	load := periodicLoad(t, ctx, main, aux, want, readCal, start, end, func(slot int, err error) {
		eventsMu.Lock()
		defer eventsMu.Unlock()
		t.Logf("failed_2pc slot=%d elapsed=%s unknown=%t error=%v", slot, time.Since(start), errors.Is(err, sdk.ErrUnknownCommit), err)
		for _, e := range events[max(0, len(events)-24):] {
			t.Logf("last_sdk_event kind=%s op=%s outcome=%s elapsed=%s", e.Kind, e.Operation, e.Outcome, e.Duration)
		}
	})
	eventsMu.Lock()
	measuredEvents := slices.Clone(events)
	eventsMu.Unlock()
	if now, leader := localSplitEpoch(targetReplica, orig.Target); !leader || now != targetEpoch {
		t.Fatal("target epoch/leadership changed during sampling")
	}
	if now, leader := localSplitEpoch(calReplica, cal.Target); !leader || now != calEpoch {
		t.Fatal("calibration epoch/leadership changed during sampling")
	}
	if now := catReplica.raft.OperationalState(); now.Leader != catReplica.replicaID || now.Elections != catEpoch.Elections {
		t.Fatal("Catalog leadership changed during sampling")
	}
	for i, phase := range periodicCatalogProposals(catalogHost) {
		before := catProposalBefore[i]
		t.Logf("Catalog Store%d phase=%s proposals=%d elapsed_seconds_sum=%.6f",
			catalogHost.ID, raftProposalPhases[i], phase.count-before.count, phase.seconds-before.seconds)
	}
	windows, cutoff := sampler.recent(orig.Target.ShardId, targetEpoch)
	if len(windows) != splitHistoryWindows || !cutoff.Equal(end) {
		t.Fatalf("missing wall-clock samples: got %d windows through %s", len(windows), cutoff)
	}
	for i, w := range windows {
		t.Logf("target_window=%d first_retry_unknown=%v sampled=%d thirds=%+v first_work=%+v actual_2pc_acks=%d",
			i+1, w.attempts, len(w.items), w.spread, w.work[splitFirst], load.acks[i])
		if len(w.items) < minSplitSamples || w.attempts[splitRetry]+w.attempts[splitUnknown] != 0 ||
			w.kinds[splitGet] != w.attempts[splitFirst] {
			t.Fatal("window does not consist exclusively of sufficient SDK first-attempt Get work")
		}
	}
	twoPC := 0
	var alloc []time.Duration
	for _, event := range measuredEvents {
		if event.Kind == sdk.EventApply && event.Operation == "2pc" && event.Outcome == "ok" {
			twoPC++
		}
		if event.Kind == sdk.EventCatalog && event.Operation == "allocate_timestamp" && event.Outcome == "ok" {
			alloc = append(alloc, event.Duration)
		}
	}
	if twoPC != 9 || load.acks != [3]int{3, 3, 3} || len(alloc) < 2*twoPC {
		t.Fatalf("no exact attribution of spare Catalog work: 2PC SDK events=%d SDK ACKs=%v timestamp events=%d", twoPC, load.acks, len(alloc))
	}
	if sum := windows[0].attempts[splitFirst] + windows[1].attempts[splitFirst] + windows[2].attempts[splitFirst]; sum != uint64(len(load.gets)) {
		t.Fatalf("target work cannot be joined to SDK completions: first-attempts=%d SDK Get ACKs=%d", sum, len(load.gets))
	}
	if len(load.gets) < (4*90*95/100) || load.auxGets < (4*90*95/100) {
		t.Fatalf("drivers did not meet the 95%% offer gate: target=%d/360 and auxiliary=%d/360", len(load.gets), load.auxGets)
	}
	for _, record := range load.records {
		periodicGet(t, ctx, aux, record)
	}
	f.wait("calibration intents drain before offering policy", func() bool {
		for _, peer := range f.stores[1:4] {
			for _, route := range []*cluster.ShardRoute{cal, other} {
				if r := peer.node.localReplica(route.Target.ShardId); r == nil || r.shardState.AppliedIntents() != 0 {
					return false
				}
			}
		}
		return true
	})
	getP95, allocP95 := periodicP95(load.gets), periodicP95(alloc)
	if getP95 > 150*time.Millisecond || allocP95 > 150*time.Millisecond {
		t.Fatalf("local load not healthy: Get p95=%s AllocateTimestamp p95=%s max calibration burst=%s", getP95, allocP95, load.maxBurst)
	}
	t.Logf("calibration target_get_acks=%d/360 aux_get_acks=%d/360 get_p95=%s two_phase_events=%d timestamp_calls=%d timestamp_p95=%s max_burst=%s checked_2pc_records=%d remaining_intents=0",
		len(load.gets), load.auxGets, getP95, twoPC, len(alloc), allocP95, load.maxBurst, len(load.records))
	room := periodicLeaderRoom(t, extra.node.splitSampler, cal.Target.ShardId, calEpoch, start, end)
	stores := periodicHeadroom(f, orig, maxLag)
	for i := range stores {
		if !*before[i].SharedHeadroom || !*stores[i].SharedHeadroom {
			t.Fatal("live pressure probe did not establish assigned voter headroom")
		}
		if stores[i].StoreID == extra.ID {
			stores[i].LeaderRoom = room
		}
	}
	spare := float64(min(load.acks[0], load.acks[1], load.acks[2])) / splitWindowDuration.Seconds()
	evidence := splitEvidence{MeasuredAt: time.Now().UTC(), CatalogSpare: &spare, Stores: stores}
	policy := splitPolicy{
		ShardCeiling: room, Trigger: 0.8, Clear: 0.65, MinSideFraction: 0.35, MinReliefFraction: 0.35,
		MaxReplicaLag: maxLag, MaxSeedBytes: 1 << 20,
	}
	var rec splitAssessment
	f.call(serving, f.operator, http.MethodPost, splitRecommendationPath,
		splitAssessmentInput{Target: orig.Target, Policy: policy, Evidence: evidence}, &rec, http.StatusOK)
	if r := rec.Recommendation; rec.Reason != "recommended" || r == nil || !bytes.Equal(r.Boundary, boundary) ||
		r.PossibleChildLeaderStore != extra.ID || !r.SamplesThrough.Equal(end) || r.ChildSeedUpperBytes == 0 {
		t.Fatalf("operator recommendation cannot be joined to the real placement and sample: reason=%s recommendation=%+v", rec.Reason, rec.Recommendation)
	}
	t.Logf("recommended boundary=%x cutoff=%s child_seed_bound=%d required_per_store=%d preferred_leader=Store%d",
		boundary, rec.Recommendation.SamplesThrough.UTC().Format(time.RFC3339Nano), rec.Recommendation.ChildSeedUpperBytes,
		rec.Recommendation.RequiredBytesPerStore, rec.Recommendation.PossibleChildLeaderStore)

	update := automaticPolicyUpdate{Enabled: new(bool),
		Limits: &catalog.AutomaticLimits{Operations: 8, OperationBytes: 2 << 20, Shards: 8, Active: 1, PerStore: 1,
			CooldownSecs: 60, FenceSecs: 75},
		Policy: &policy, Evidence: []automaticEvidence{{Target: orig.Target, Evidence: evidence}}, Destinations: []uint64{4},
	}
	body, err := json.Marshal(update)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("measured policy input=%s", body)
	var result catalog.AutomaticCommandResult
	offBefore := periodicReasonCount(f, "off_or_maintenance")
	f.call(catalogLeader(), f.operator, http.MethodPost, automaticPolicyPath, update, &result, http.StatusOK)
	if result.Revision != 1 {
		t.Fatalf("disabled evidence CAS returned revision %d", result.Revision)
	}
	f.wait("two periodic ticks with valid evidence but disabled policy", func() bool {
		return periodicReasonCount(f, "off_or_maintenance") >= offBefore+2
	})
	checkUnchanged()
	*update.Enabled = true
	f.call(catalogLeader(), f.operator, http.MethodPost, automaticPolicyPath, update, nil, http.StatusConflict)
	if out := readPolicy(); out.Policy == nil || out.Policy.Enabled || out.Policy.Revision != 1 {
		t.Fatal("stale opt-in changed the disabled policy")
	}
	update.Revision = result.Revision
	f.call(catalogLeader(), f.operator, http.MethodPost, automaticPolicyPath, update, &result, http.StatusOK)
	if out := readPolicy(); result.Revision != 2 || out.Policy == nil || !out.Policy.Enabled || out.Policy.Revision != result.Revision {
		t.Fatal("operator opt-in did not apply at the expected revision")
	}
	optInAt := time.Now()
	t.Logf("default_off_ticks=%d disabled_ticks=%d stale_cas=409 enabled_revision=%d sample_age_at_opt_in=%s",
		periodicReasonCount(f, "off"), periodicReasonCount(f, "off_or_maintenance")-offBefore, result.Revision, optInAt.Sub(end))
	id := catalog.AutomaticSplitID(orig.Target, result.Revision)
	var moved catalog.AutomaticStatus
	f.wait("periodic controller's exact split and bound voter replacement", func() bool {
		got := statuses()
		if len(got) == 0 {
			return false
		}
		if len(got) != 1 || !bytes.Equal(got[0].Decision.GetId().GetRequestId(), id[:]) || !proto.Equal(got[0].Source, orig.Target) {
			t.Fatalf("unexpected automatic operations: %+v", got)
		}
		moved = got[0]
		if state := moved.Decision.GetState(); state != cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_IN_PROGRESS &&
			state != cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED {
			t.Fatalf("periodic split did not succeed: %+v", moved)
		}
		if moved.Placement == nil || moved.Placement.Destination != 4 {
			t.Fatalf("no safe split-bound placement to the registered spare: %+v", moved)
		}
		return moved.PlacementState == "moved"
	})
	if moved.Decision.GetState() != cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED ||
		moved.MoveDecision.GetState() != cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED ||
		!bytes.Equal(moved.MoveDecision.GetId().GetRequestId(), moved.Placement.ID[:]) ||
		periodicReasonCount(f, "admitted") != 1 || periodicReasonCount(f, "placement_admitted") != 1 {
		t.Fatalf("periodic admission or move command did not settle exactly once: %+v", moved)
	}
	t.Logf("automatic split=%x move=%x removed=Store%d destination=Store%d elapsed_since_opt_in=%s",
		id, moved.Placement.ID, moved.Placement.SourceStore, moved.Placement.Destination, time.Since(optInAt))
	periodicVerifyRoutes(f, orig, cal, other, boundary, moved)
	for _, record := range want {
		periodicGet(t, ctx, main, record)
	}
	next, err := main.Scan(ctx, &kv.ScanRequest{Limit: 1, PageToken: page.GetNextPageToken()})
	if err != nil || len(next.GetRecords()) != 1 || !proto.Equal(next.Records[0], want[1]) {
		t.Fatalf("original SDK Scan cursor did not return the upper ACK after relocation: %v", err)
	}
	t.Logf("same SDK Get/Scan witnesses: lower_revision=%x upper_revision=%x, original cursor resumed",
		want[0].Revision, want[1].Revision)
}

func periodicPlaceLeader(f *qualificationCluster, group, store uint64) *qualificationStore {
	f.t.Helper()
	leader := f.leader(group)
	if leader.ID != store {
		dest := f.stores[store].node.localReplica(group)
		if dest == nil {
			f.t.Fatalf("missing assigned voter on Store%d for group %d", store, group)
		}
		if err := leader.node.localReplica(group).raft.TransferLeader(f.ctx, dest.replicaID); err != nil {
			f.t.Fatal(err)
		}
		f.wait(fmt.Sprintf("group %d leadership on Store%d", group, store), dest.raft.IsLeader)
	}
	return f.stores[store]
}

func periodicCatalogProposals(p *qualificationStore) [len(raftProposalPhases)]durationMetric {
	m := &p.node.raftMetrics
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.phases[raftCatalog]
}

func periodicSDK(f *qualificationCluster, pki string, observe func(sdk.Event)) (*sdk.Keyspace, *sdk.Keyspace) {
	f.t.Helper()
	pem, err := os.ReadFile(filepath.Join(pki, "ca.pem"))
	if err != nil {
		f.t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		f.t.Fatal("could not load fixture CA")
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(pki, "coordinator", "cert.pem"), filepath.Join(pki, "coordinator", "key.pem"))
	if err != nil {
		f.t.Fatal(err)
	}
	var seeds []sdk.SeedStore
	for _, p := range f.stores[1:4] {
		seeds = append(seeds, sdk.SeedStore{StoreID: p.ID, Origin: p.origin})
	}
	client, err := sdk.NewClient(sdk.Config{SeedStores: seeds, Credentials: sdk.Credentials{Certificate: cert, RootCAs: roots},
		OperationTimeout: 2 * time.Second, Observe: observe})
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(client.Close)
	main, err := client.Keyspace(1)
	if err != nil {
		f.t.Fatal(err)
	}
	aux, err := client.Keyspace(2)
	if err != nil {
		f.t.Fatal(err)
	}
	return main, aux
}

func periodicMutation(key, value []byte) *kv.Mutation {
	return &kv.Mutation{Key: key, Operation: &kv.Mutation_PutValue{PutValue: value}}
}

func periodicPut(t *testing.T, ctx context.Context, space *sdk.Keyspace, key, value []byte) *kv.Record {
	t.Helper()
	r := periodicApply(t, ctx, space, periodicMutation(key, value))
	return &kv.Record{Key: key, Value: value, Revision: r}
}

func periodicApply(t *testing.T, ctx context.Context, space *sdk.Keyspace, mutations ...*kv.Mutation) []byte {
	t.Helper()
	reply, err := periodicObservedApply(ctx, space, mutations...)
	r := reply.GetApplied().GetRevision()
	if err != nil || len(r) != 24 {
		t.Fatalf("SDK Apply did not acknowledge a revision: %v", err)
	}
	return r
}

type periodicReceiptKey struct{}

type periodicReceipts struct {
	fixture *qualificationCluster
	ledger  *diagReceiptLedger
}

func periodicObservedApply(ctx context.Context, space *sdk.Keyspace, mutations ...*kv.Mutation) (*kv.ApplyResponse, error) {
	tap, _ := ctx.Value(periodicReceiptKey{}).(*periodicReceipts)
	var mark int
	if tap != nil {
		mark = tap.ledger.mark()
	}
	reply, err := space.Apply(ctx, &kv.ApplyRequest{Mutations: mutations})
	if tap != nil && (err != nil || len(reply.GetApplied().GetRevision()) != 24) {
		keys := make([][]byte, 0, len(mutations))
		for _, m := range mutations {
			keys = append(keys, m.GetKey())
		}
		slices.SortFunc(keys, bytes.Compare)
		tap.ledger.reconcileSince(tap.fixture, space, keys[0], keys, mutations[0].GetPutValue(), err, mark)
	}
	return reply, err
}

func periodicGet(t *testing.T, ctx context.Context, space *sdk.Keyspace, record *kv.Record) {
	t.Helper()
	if err := periodicRead(ctx, space, record); err != nil {
		t.Fatal(err)
	}
}

func periodicRead(ctx context.Context, space *sdk.Keyspace, want *kv.Record) error {
	reply, err := space.Get(ctx, &kv.GetRequest{Key: want.Key})
	if err != nil || !proto.Equal(reply.GetRecord(), want) {
		return fmt.Errorf("SDK Get %q differs from acknowledged record: %v", want.Key, err)
	}
	return nil
}

type periodicLoadResult struct {
	gets     []time.Duration
	auxGets  int
	acks     [splitHistoryWindows]int
	maxBurst time.Duration
	records  []*kv.Record
}

func periodicLoad(t *testing.T, ctx context.Context, main, aux *sdk.Keyspace, want []*kv.Record, readCal *kv.Record,
	start, end time.Time, diagnose func(int, error),
) (out periodicLoadResult) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var lanes sync.WaitGroup
	failed := make(chan error, 3)
	run := func(name string, first time.Time, interval time.Duration, invoke func(int) error) {
		lanes.Go(func() {
			if err := periodicSlots(ctx, first, end, interval, invoke); err != nil {
				failed <- fmt.Errorf("%s: %w", name, err)
				cancel()
			}
		})
	}
	run("target Gets", start.Add(25*time.Millisecond), 250*time.Millisecond, func(slot int) error {
		stamp := time.Now()
		if err := periodicRead(ctx, main, want[slot%2]); err != nil {
			return err
		}
		out.gets = append(out.gets, time.Since(stamp))
		return nil
	})
	run("auxiliary Gets", start.Add(125*time.Millisecond), 250*time.Millisecond, func(_ int) error {
		if err := periodicRead(ctx, aux, readCal); err != nil {
			return err
		}
		out.auxGets++
		return nil
	})
	run("extra measured work", start.Add(2500*time.Millisecond), 10*time.Second, func(slot int) error {
		stamp := time.Now()
		value := fmt.Appendf(nil, "measured extra two-phase transaction %d", slot)
		low, high := fmt.Appendf(nil, "c-%d", slot), fmt.Appendf(nil, "y-%d", slot)
		reply, err := periodicObservedApply(ctx, aux,
			periodicMutation(low, value), periodicMutation(high, value),
		)
		revision := reply.GetApplied().GetRevision()
		if err != nil || len(revision) != 24 {
			diagnose(slot, err)
			return fmt.Errorf("SDK calibration 2PC did not acknowledge an exact revision: %v", err)
		}
		for _, key := range [][]byte{low, high} {
			out.records = append(out.records, &kv.Record{Key: key, Value: value, Revision: revision})
		}
		if i := int(time.Since(start) / splitWindowDuration); i >= 0 && i < len(out.acks) {
			out.acks[i]++
		}
		applied, err := periodicObservedApply(ctx, aux, periodicMutation([]byte("f"), readCal.Value))
		if err != nil || len(applied.GetApplied().GetRevision()) != 24 {
			return fmt.Errorf("SDK calibration 1PC did not acknowledge: %v", err)
		}
		scan, err := aux.Scan(ctx, &kv.ScanRequest{Range: &kv.KeyRange{Start: []byte("b"), End: []byte("ba")}, Limit: 1})
		if err != nil || len(scan.GetRecords()) != 1 || !proto.Equal(scan.Records[0], readCal) {
			return fmt.Errorf("SDK calibration Scan did not read exactly one acknowledged row: %v", err)
		}
		out.maxBurst = max(out.maxBurst, time.Since(stamp))
		return nil
	})
	lanes.Wait()
	select {
	case err := <-failed:
		t.Fatal(err)
	default:
	}
	timer := time.NewTimer(time.Until(end))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-timer.C:
	}
	return out
}

// Each lane has its own bounded wall-clock slots. Do not issue stale catch-up
// traffic after a slow RPC or let a calibration commit starve the target.
func periodicSlots(ctx context.Context, start, end time.Time, interval time.Duration, invoke func(int) error) error {
	for slot, at := 0, start; at.Before(end); slot, at = slot+1, at.Add(interval) {
		timer := time.NewTimer(time.Until(at))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		now := time.Now()
		if !now.Before(end) || !now.Before(at.Add(interval)) {
			continue
		}
		if err := invoke(slot); err != nil {
			return err
		}
	}
	return nil
}

func periodicP95(values []time.Duration) time.Duration {
	slices.Sort(values)
	return values[(95*len(values)+99)/100-1]
}

func periodicLeaderRoom(t *testing.T, sampler *splitSampler, shard uint64, epoch splitSampleEpoch, start, end time.Time) splitRate {
	t.Helper()
	windows, _ := sampler.recent(shard, epoch)
	var room splitRate
	complete := 0
	for _, w := range windows {
		from := sampler.start.Add(time.Duration(w.number) * splitWindowDuration)
		if from.Before(start) || from.Add(splitWindowDuration).After(end) {
			continue
		}
		if w.attempts[splitRetry]+w.attempts[splitUnknown] != 0 || w.kinds[splitGet] < minSplitSamples {
			t.Fatal("cannot claim a rate from retry work or from an incomplete calibration")
		}
		rate := w.work[splitFirst].perSecond(splitWindowDuration.Seconds())
		t.Logf("additional_leader_window_start=%s first_retry_unknown=%v first_work=%+v",
			from.UTC().Format(time.RFC3339Nano), w.attempts, w.work[splitFirst])
		if complete == 0 {
			room = rate
		} else {
			room = splitRate{min(room.Reads, rate.Reads), min(room.Writes, rate.Writes), min(room.Bytes, rate.Bytes), min(room.Examined, rate.Examined)}
		}
		complete++
	}
	if complete < 2 || min(room.Reads, room.Writes, room.Bytes, room.Examined) <= 0 {
		t.Fatalf("positive per-dimension room not measured in two complete overlapping windows: %+v (%d)", room, complete)
	}
	return room
}

func periodicHeadroom(f *qualificationCluster, orig *cluster.ShardRoute, maxLag uint64) []splitStoreEvidence {
	f.t.Helper()
	n := f.leader(catalogGroupID).node
	result := n.splitCatalogProbe(f.ctx, splitProbeInput{Target: orig.Target, Catalog: true, MaxLag: maxLag})
	if result.Reason != splitRecommended || !proto.Equal(result.Route, orig) {
		f.t.Fatalf("live Catalog quorum or target probe failed: %s", splitReasonNames[result.Reason])
	}
	var stores []splitStoreEvidence
	for _, p := range f.stores[1:] {
		input := splitProbeInput{Target: orig.Target, NeedBytes: moveStagingBytes, MaxLag: maxLag}
		if p.ID == 4 {
			input.Target, input.Destination = nil, true
		}
		probe := p.node.splitStoreProbeContext(f.ctx, input)
		var data, staging syscall.Statfs_t
		if err := syscall.Statfs(p.cfg.DataDir, &data); err != nil {
			f.t.Fatal(err)
		}
		if err := syscall.Statfs(p.node.snapshotStaging, &staging); err != nil {
			f.t.Fatal(err)
		}
		if probe != splitRecommended {
			f.t.Fatalf("Store%d live lag/staging/space probe failed: %s", p.ID, splitReasonNames[probe])
		}
		var lag uint64
		if local := p.node.localReplica(orig.Target.ShardId); local != nil {
			state := local.raft.OperationalState()
			if state.Committed > state.Applied {
				lag = state.Committed - state.Applied
			}
		}
		f.t.Logf("headroom Store%d required_before_reserve=%d data_avail=%d staging_avail=%d local_apply_lag=%d probe=%s",
			p.ID, moveStagingBytes, uint64(data.Bavail)*uint64(data.Bsize), uint64(staging.Bavail)*uint64(staging.Bsize),
			lag, splitReasonNames[probe])
		if p.ID != 4 {
			ok := probe == splitRecommended
			stores = append(stores, splitStoreEvidence{StoreID: p.ID, SharedHeadroom: &ok})
		}
	}
	return stores
}

func periodicReasonCount(f *qualificationCluster, reason string) uint64 {
	var count uint64
	for _, p := range f.stores[1:] {
		ops := p.node.operations
		ops.mu.Lock()
		count += ops.automatic[reason]
		ops.mu.Unlock()
	}
	return count
}

func periodicFailureState(f *qualificationCluster) {
	f.t.Helper()
	for _, p := range f.stores[1:] {
		o := p.node.operations
		o.mu.Lock()
		reasons, err := json.Marshal(o.automatic)
		o.mu.Unlock()
		if err != nil {
			f.t.Errorf("marshal observed periodic counts: %v", err)
		}
		f.t.Logf("Store%d periodic_results=%s", p.ID, reasons)
		for _, group := range p.node.localReplicas() {
			state := group.raft.OperationalState()
			f.t.Logf("Store%d group=%d replica=%d raft_after_failure=%+v raft_err=%v",
				p.ID, group.Route().GetTarget().GetShardId(), group.replicaID, state, group.raft.Err())
		}
	}
}

func periodicVerifyRoutes(f *qualificationCluster, orig, cal, other *cluster.ShardRoute, boundary []byte, moved catalog.AutomaticStatus) {
	f.t.Helper()
	c := f.leader(catalogGroupID).node.catalog
	parent := c.Lookup(mvcc.PhysicalPosition(1, []byte("alpha")))
	child := c.Lookup(boundary)
	if len(c.Routes()) != 4 || parent.GetTarget().GetShardId() != orig.Target.ShardId || child.GetTarget().GetShardId() != moved.Child.GetShardId() ||
		!proto.Equal(c.Route(cal.Target.ShardId), cal) || !proto.Equal(c.Route(other.Target.ShardId), other) ||
		!bytes.Equal(parent.GetRange().GetStart(), orig.Range.Start) || !bytes.Equal(parent.GetRange().GetEnd(), boundary) ||
		!bytes.Equal(child.GetRange().GetStart(), boundary) || !bytes.Equal(child.GetRange().GetEnd(), orig.Range.End) ||
		child.Target.RangeEpoch != moved.Child.RangeEpoch || child.Target.MembershipVersion != moved.Child.MembershipVersion+3 ||
		!slices.EqualFunc(parent.Replicas, orig.Replicas, func(a, b *cluster.ShardReplica) bool { return proto.Equal(a, b) }) {
		f.t.Fatal("expected one adjacent split, untouched calibration ranges and an unchanged parent voter set")
	}
	var replicaIDs, voters, expected []uint64
	for _, r := range orig.Replicas {
		if r.GetStore().GetStoreId() != moved.Placement.SourceStore {
			expected = append(expected, r.GetStore().GetStoreId())
		}
	}
	expected = append(expected, 4)
	slices.Sort(expected)
	for _, r := range child.Replicas {
		if r.Learner {
			f.t.Fatal("child still has a learner")
		}
		replicaIDs = append(replicaIDs, r.ReplicaId)
		voters = append(voters, r.GetStore().GetStoreId())
	}
	slices.Sort(replicaIDs)
	slices.Sort(voters)
	leader := f.leader(child.Target.ShardId)
	status, err := leader.node.localReplica(child.Target.ShardId).raft.Status(f.ctx)
	if err != nil || !slices.Equal(sortedIDs(status.Progress), replicaIDs) ||
		!slices.Equal(voters, expected) || len(voters) != 3 {
		f.t.Fatalf("Catalog voters and real Raft configuration disagree: stores=%v replica_ids=%v err=%v", voters, replicaIDs, err)
	}
	for _, progress := range status.Progress {
		if progress.IsLearner {
			f.t.Fatal("actual Raft membership still includes a learner")
		}
	}
	f.t.Logf("ownership parent=%d child=%d boundary=%x child_raft_voter_stores=%v replica_ids=%v",
		parent.Target.ShardId, child.Target.ShardId, boundary, voters, replicaIDs)
}
