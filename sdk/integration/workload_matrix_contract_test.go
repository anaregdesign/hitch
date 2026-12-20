package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func matrixExample() matrixSpec {
	return matrixSpec{
		Name: "matrix-check", Seed: 881, Workers: 8, Keys: 2, Shards: 2,
		KeyBytes: 11, ValueBytes: 23, Distribution: "uniform", Mutation: "put", Records: 128,
		ReadPercent: 50, ScanPercent: 10, OfferRate: 380,
	}
}

func testMatrixProfile(t *testing.T, m matrixSpec) workloadProfile {
	t.Helper()
	raw, err := json.Marshal([]matrixSpec{m})
	if err != nil {
		t.Fatal(err)
	}
	profiles, err := matrixProfiles(string(raw))
	if err != nil {
		t.Fatal(err)
	}
	return profiles[0]
}

func TestMatrixValidation(t *testing.T) {
	spec := matrixExample()
	encoded, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	raw := string(encoded)
	for _, bad := range []string{"", "[]", "[null]", "[" + raw + "][]", "[" + raw + "," + raw + "]", "[" + strings.Replace(raw, "seed", "steed", 1) + "]"} {
		if _, err := matrixProfiles(bad); err == nil {
			t.Fatalf("accepted malformed %q", bad)
		}
	}
	for _, bad := range []func(*matrixSpec){
		func(m *matrixSpec) { m.Workers = 0 },
		func(m *matrixSpec) { m.Seed = -1 },
		func(m *matrixSpec) { m.KeyBytes = 7 },
		func(m *matrixSpec) { m.Keys = 1 },
		func(m *matrixSpec) { m.Keys = 4; m.Shards = 3 },
		func(m *matrixSpec) { m.Records = 1 },
		func(m *matrixSpec) { m.Keys = 128; m.Mutation = "checked" },
		func(m *matrixSpec) { m.ValueBytes = 512 << 10; m.Keys = 8 },
		func(m *matrixSpec) { m.ValueBytes = 512 << 10; m.Records = 1024 },
		func(m *matrixSpec) { m.OfferRate = -1 },
		func(m *matrixSpec) { m.ScanPercent = m.ReadPercent + 1 },
		func(m *matrixSpec) { m.Distribution = "other" },
		func(m *matrixSpec) { m.Mutation = "other" },
		func(m *matrixSpec) { m.Shards, m.Keys, m.Mutation = 1, 1, "mixed" },
	} {
		m := spec
		bad(&m)
		if err := m.validate(); err == nil {
			t.Fatalf("accepted %+v", m)
		}
	}
	p := testMatrixProfile(t, spec)
	if !slices.Equal(p.mix, []workloadShare{{"matrix_get", 40}, {"matrix_scan", 10}, {"matrix_put_2pc", 50}}) {
		t.Fatalf("wrong mix %+v", p.mix)
	}
}

type matrixCapture struct {
	*fakeCrudSpace
	apply *kv.ApplyRequest
}

func (s *matrixCapture) Apply(ctx context.Context, r *kv.ApplyRequest) (*kv.ApplyResponse, error) {
	s.apply = r
	return s.fakeCrudSpace.Apply(ctx, r)
}

func TestMatrixTransactionShapes(t *testing.T) {
	for _, tc := range []struct {
		mode                       string
		keys, shards, puts, checks int
		outcome                    string
	}{
		{"put", 1, 1, 1, 0, "ok"},
		{"put", 2, 2, 2, 0, "ok"},
		{"checked", 2, 2, 2, 1, "ok"},
		{"reject", 2, 2, 2, 1, "condition_failed"},
		{"cas", 3, 2, 3, 1, "ok"},
		{"mixed", 5, 1, 3, 0, "ok"},
		{"mixed", 8, 2, 4, 0, "ok"},
		{"delete", 8, 2, 0, 0, "ok"},
		{"put", 128, 1, 128, 0, "ok"},
	} {
		m := matrixExample()
		m.Mutation, m.Keys, m.Shards = tc.mode, tc.keys, tc.shards
		p := testMatrixProfile(t, m)
		m = *p.matrix
		space := newFakeCrudSpace()
		m.prepare(t, space, 0, 0, [8]byte{}, 0)
		s := &matrixCapture{fakeCrudSpace: space}
		w := workloadWorker{space: s, rng: workloadSlotRNG(int(m.Seed), 0)}
		call := w.matrixApply(t.Context(), &m, 1, m.Records-1)
		if call.outcome != tc.outcome || len(s.apply.GetChecks()) != tc.checks || call.outcome == "ok" && call.bytes != m.ValueBytes*tc.puts {
			t.Fatalf("%+v returned %+v", tc, call)
		}
		if tc.outcome == "condition_failed" && summarizeWorkload([]workloadCall{call}, time.Second)[""].Successful != 0 {
			t.Fatal("negative condition counted as successful mutation")
		}
		keys, shards := map[string]bool{}, map[byte]bool{}
		puts := 0
		for _, mut := range s.apply.GetMutations() {
			if len(mut.GetKey()) != m.KeyBytes {
				t.Fatal("incorrect key width")
			}
			keys[string(mut.GetKey())] = true
			shards[mut.GetKey()[0]] = true
			if _, ok := mut.GetOperation().(*kv.Mutation_PutValue); ok {
				puts++
			}
		}
		if len(keys) != tc.keys || len(shards) != tc.shards || puts != tc.puts {
			t.Fatalf("wrong shape %+v", tc)
		}
		if got := w.matrixScan(t.Context(), &m, 1, m.Records-4, 16); got.outcome != "ok" {
			t.Fatalf("scan at boundary %+v", got)
		}
		m.prepare(t, space, 0, 0, [8]byte{}, 1)
		if len(space.records) != 2*m.Records {
			t.Fatal("destructive workload not reseeded")
		}
	}
}

func TestMatrixSharedPopulationAndSlotReplay(t *testing.T) {
	for _, dist := range []string{"uniform", "hot", "sequential", "zipf"} {
		m := matrixExample()
		m.Distribution, m.ReadPercent, m.ScanPercent = dist, 0, 0
		p := testMatrixProfile(t, m)
		hot := 0
		for slot := range int64(200) {
			var first *kv.ApplyRequest
			for _, id := range []int{0, 7} {
				space := &matrixCapture{fakeCrudSpace: newFakeCrudSpace()}
				w := workloadWorker{space: space, id: id, slot: slot, rng: workloadSlotRNG(int(m.Seed)^1, slot)}
				w.invoke(t.Context(), p)
				if id == 0 {
					first = space.apply
				} else if !proto.Equal(first, space.apply) {
					t.Fatalf("slot %d depends on worker in %s", slot, dist)
				}
			}
			if bytes.Equal(first.GetMutations()[0].GetKey(), p.matrix.key(0, 0)) {
				hot++
			}
		}
		if dist == "hot" && hot < 150 {
			t.Fatalf("hotspot not shared, %d hits", hot)
		}
	}
	for n := range 34 {
		if len(workloadValue(workloadSlotRNG(1, 1), n)) != n {
			t.Fatal("wrong value width")
		}
	}
}

func TestMatrixTailAndPacedWindow(t *testing.T) {
	var samples []time.Duration
	for i := 1; i <= 1000; i++ {
		samples = append(samples, time.Duration(i)*time.Millisecond)
	}
	q := workloadQuantiles(samples)
	if q.P50 != 500 || q.P95 != 950 || q.P99 != 990 || q.P999 != 999 || q.Max != 1000 {
		t.Fatalf("nearest rank %+v", q)
	}
	m := matrixExample()
	m.Mutation = "cas"
	m.Distribution = "hot"
	p := testMatrixProfile(t, m)
	space := newFakeCrudSpace()
	fixture := &workloadFixture{path: "direct", spaces: []kvKeyspace{space}}
	state := p.matrix.prepare(t, space, 0, 0, [8]byte{}, 0)
	runWorkloadWithCrud(t, fixture, p, state, 1, 200*time.Millisecond, 0, [8]byte{}, 0, p.offerRate, new(workloadReadbacks))
}

type matrixRetryProbe struct{}

func (*matrixRetryProbe) SetTransactionRetryObserver(func(string, string)) {}

func TestMatrixRetryEventCapability(t *testing.T) {
	var current *matrixRetryProbe
	type legacyCoordinator struct{}
	if !workloadRetryEventsObserved("direct", current) || workloadRetryEventsObserved("gateway", current) ||
		workloadRetryEventsObserved("direct", (*legacyCoordinator)(nil)) {
		t.Fatal("retry counts require both Direct access and an instrumented SDK")
	}
}

func TestMatrixOutcomeLatency(t *testing.T) {
	samples := []workloadCall{
		{operation: "cas", outcome: "ok", latency: time.Millisecond},
		{operation: "cas", outcome: "condition_failed", latency: 10 * time.Millisecond},
		{operation: "cas", outcome: "condition_failed", latency: 25 * time.Millisecond},
		{operation: "cas", outcome: "deadline_exceeded", latency: time.Second},
		{operation: "reject", outcome: "condition_failed", latency: 5 * time.Millisecond},
		{operation: "get", outcome: "ok", latency: 2 * time.Millisecond},
	}
	stats := summarizeWorkload(samples, time.Second)
	cas := stats["cas"]
	failed := cas.OutcomeLatency["condition_failed"]
	if cas.Attempted != 4 || cas.Successful != 1 || cas.Outcomes["condition_failed"] != 2 ||
		cas.AllLatency.P99 != 1000 || cas.SuccessLatency.P99 != 1 || cas.OutcomeLatency["ok"] != cas.SuccessLatency ||
		failed.P50 != 10 || failed.P99 != 25 || cas.OutcomeLatency["deadline_exceeded"].P99 != 1000 {
		t.Fatalf("mixed outcomes lost: %+v", cas)
	}
	if r := stats["reject"]; r.SuccessLatency != nil || r.Successful != 0 || r.OutcomeLatency["condition_failed"].P99 != 5 {
		t.Fatalf("failed check counted as an ACK: %+v", r)
	}
	if g := stats["get"]; len(g.OutcomeLatency) != 1 || g.OutcomeLatency["ok"].P99 != 2 {
		t.Fatalf("unexpected Get outcomes: %+v", g)
	}
}

func TestMatrixControlledDeletes(t *testing.T) {
	m := matrixExample()
	m.Mutation, m.Distribution, m.DeleteState = "delete", "sequential", "present"
	m.Keys, m.Shards, m.ReadPercent, m.ScanPercent = 1, 1, 0, 0
	m.Records, m.OfferRate = 67, 134
	for _, change := range []func(*matrixSpec){
		func(m *matrixSpec) { m.DeleteState = "unknown" },
		func(m *matrixSpec) { m.Mutation = "put" },
		func(m *matrixSpec) { m.Distribution = "hot" },
		func(m *matrixSpec) { m.OfferRate = 0 },
		func(m *matrixSpec) { m.Keys = 2 },
		func(m *matrixSpec) { m.ReadPercent = 1 },
	} {
		bad := m
		change(&bad)
		if bad.validate() == nil {
			t.Fatalf("accepted uncontrolled Delete shape %+v", bad)
		}
	}
	if m.checkDeleteSchedule(0, m.OfferRate) == nil || m.checkDeleteSchedule(time.Second, m.OfferRate-1) == nil ||
		m.checkDeleteSchedule(time.Second+10*time.Millisecond, m.OfferRate) == nil {
		t.Fatal("accepted empty, changed or wrapping Delete schedule")
	}
	for _, state := range []string{"present", "absent"} {
		m.DeleteState = state
		p := testMatrixProfile(t, m)
		space := newFakeCrudSpace()
		for repeat := range 2 {
			p.matrix.prepare(t, space, time.Second, m.OfferRate, [8]byte{}, repeat)
			seen := make(map[string]bool)
			// Exercise both bands in reverse slot order on different workers.
			for slot := m.OfferRate - 1; slot >= 0; slot-- {
				s := &matrixCapture{fakeCrudSpace: space}
				w := workloadWorker{space: s, slot: int64(slot), id: (slot + repeat) % m.Workers,
					rng: workloadSlotRNG(int(m.Seed)^(repeat+1), int64(slot))}
				shard, index := p.matrix.target(&w)
				key := p.matrix.key(shard, index)
				_, exists := space.records[string(key)]
				if seen[string(key)] || exists != (state == "present") {
					t.Fatalf("repeat %d slot %d did not start with a distinct %s key", repeat, slot, state)
				}
				seen[string(key)] = true
				w.invoke(t.Context(), p)
				if len(w.rpcs) != 1 || w.rpcs[0].operation != "Apply" || w.operations[0].outcome != "ok" ||
					len(s.apply.Checks) != 0 || len(s.apply.Mutations) != 1 || s.apply.Mutations[0].GetDelete() == nil ||
					!bytes.Equal(s.apply.Mutations[0].Key, key) {
					t.Fatalf("timed Delete changed: %+v", s.apply)
				}
			}
			if len(space.records) != 0 {
				t.Fatal("Delete missed a prepared key")
			}
		}
	}
}

func TestMatrixGroupTopology(t *testing.T) {
	spec := matrixExample()
	other := spec
	other.Name, other.Groups = "matrix-other", 4
	encoded, _ := json.Marshal([]matrixSpec{spec, other})
	if _, err := matrixProfiles(string(encoded)); err == nil {
		t.Fatal("allowed a group count change inside one fixture")
	}
	for _, groups := range []int{1, 3, 5, 7, 9} {
		spec.Groups = groups
		if spec.validate() == nil {
			t.Fatalf("accepted %d groups", groups)
		}
	}
	spec = matrixExample()
	spec.Groups = 8
	spec.Records = 1024
	spec.ValueBytes = 64 << 10
	if spec.validate() == nil {
		t.Fatal("ignored the cost of seeding all groups")
	}
	for _, groups := range []int{2, 4, 8} {
		var layout workloadLayout
		split := func(i int) []byte {
			if i == 0 || i == groups {
				return nil
			}
			return physicalKeyFor("default", []byte{byte(256 * i / groups)})
		}
		for i := range groups {
			layout.Routes = append(layout.Routes, &cluster.ShardRoute{
				Target: &cluster.ShardTarget{ShardId: uint64(i + 2)},
				Range:  &cluster.PhysicalKeyRange{Start: split(i), End: split(i + 1)},
			})
		}
		m := matrixExample()
		m.Groups = groups
		if err := m.checkLayout(layout); err != nil {
			t.Fatalf("%d-group layout rejected: %v", groups, err)
		}
		if m.checkLayout(workloadLayout{Routes: layout.Routes[1:]}) == nil {
			t.Fatal("accepted incomplete route set")
		}
		layout.Routes[1].Target.ShardId = 2
		if m.checkLayout(layout) == nil {
			t.Fatal("accepted a duplicate shard")
		}
		layout.Routes[1].Target.ShardId = 3
		layout.Routes[1].Range.Start = physicalKeyFor("default", m.key(1, 1))
		if m.checkLayout(layout) == nil {
			t.Fatal("accepted a split inside a key band")
		}
	}
}

func TestMatrixFanoutAndProtocol(t *testing.T) {
	for _, groups := range []int{4, 8} {
		for participants := 1; participants <= groups; participants++ {
			m := matrixExample()
			m.Groups, m.Shards, m.Keys, m.Records = groups, participants, participants*2+1, 24
			m.ReadPercent, m.ScanPercent = 0, 0
			p := testMatrixProfile(t, m)
			m = *p.matrix
			mode := "2pc"
			if participants == 1 {
				mode = "1pc"
			}
			if p.crud.commitMode != mode || p.mix[0].Operation != "matrix_put_"+mode {
				t.Fatalf("wrong protocol %+v", p)
			}
			space := newFakeCrudSpace()
			m.prepare(t, space, 0, 0, [8]byte{}, 0)
			if len(space.records) != groups*m.Records {
				t.Fatal("incomplete seed")
			}
			s := &matrixCapture{fakeCrudSpace: space}
			w := workloadWorker{space: s, rng: workloadSlotRNG(18, 0)}
			for start := range groups {
				call := w.matrixApply(t.Context(), &m, start, m.Records-1)
				if call.outcome != "ok" || len(space.records) != groups*m.Records {
					t.Fatal("write missed seeded records")
				}
				distinct, shards := map[string]bool{}, map[byte]bool{}
				for _, mut := range s.apply.Mutations {
					distinct[string(mut.Key)] = true
					shards[mut.Key[0]] = true
				}
				if len(distinct) != m.Keys || len(shards) != participants {
					t.Fatalf("expected %d keys and %d shards, got %d and %d", m.Keys, participants, len(distinct), len(shards))
				}
			}
		}
	}
}

func TestMatrixDefaultGroupReplay(t *testing.T) {
	m := matrixExample()
	m.ReadPercent, m.ScanPercent = 0, 0
	implicit := testMatrixProfile(t, m)
	raw, _ := json.Marshal(implicit.matrix)
	if bytes.Contains(raw, []byte("groups")) {
		t.Fatal("default plan echo changed")
	}
	m.Groups = 2
	explicit := testMatrixProfile(t, m)
	for slot := range int64(64) {
		generate := func(profile workloadProfile) *kv.ApplyRequest {
			s := &matrixCapture{fakeCrudSpace: newFakeCrudSpace()}
			w := workloadWorker{space: s, rng: workloadSlotRNG(12, slot), slot: slot}
			w.invoke(t.Context(), profile)
			return s.apply
		}
		a, b := generate(implicit), generate(explicit)
		if !proto.Equal(a, b) {
			t.Fatal("default route introduces a different transaction")
		}
		for _, op := range a.Mutations {
			if op.Key[0] != 0x24 && op.Key[0] != 0xa4 {
				t.Fatal("default key bands changed")
			}
		}
	}
}

func TestMatrixColdSessionLifecycle(t *testing.T) {
	m := matrixExample()
	m.ReadPercent, m.ScanPercent = 0, 0
	warm := testMatrixProfile(t, m)
	raw, _ := json.Marshal(warm.matrix)
	if bytes.Contains(raw, []byte("cold")) {
		t.Fatal("ordinary plan echo changed")
	}
	m.Cold = true
	profiles := []workloadProfile{warm, testMatrixProfile(t, m)}
	if bindMatrixSessions(profiles, &workloadFixture{path: "gateway"}) == nil {
		t.Fatal("gateway accepted SDK cold session")
	}
	var opened, closed int
	fixture := &workloadFixture{path: "direct", newDirect: func() (kvKeyspace, func(), error) {
		if opened != closed {
			t.Fatal("cold client survived into next operation")
		}
		opened++
		s := newFakeCrudSpace()
		if opened == 2 {
			s.nextErr = context.DeadlineExceeded
		}
		return s, func() { closed++ }, nil
	}}
	if err := bindMatrixSessions(profiles, fixture); err != nil {
		t.Fatal(err)
	}
	shared := newFakeCrudSpace()
	w := workloadWorker{space: shared, rng: workloadSlotRNG(100, 0)}
	for i := 0; i < 3; i++ {
		w.invoke(t.Context(), profiles[1])
		if w.space != shared || len(shared.records) > 0 || opened != i+1 || closed != opened {
			t.Fatal("cold operation reused or retained a session")
		}
		if (w.operations[i].outcome == "ok") != (i != 1) {
			t.Fatalf("unexpected outcome %+v", w.operations[i])
		}
	}
	w.invoke(t.Context(), profiles[0])
	if opened != 3 || closed != 3 || len(shared.records) != m.Keys {
		t.Fatal("ordinary operation failed to reuse the shared client")
	}
}
