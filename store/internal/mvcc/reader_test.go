package mvcc

import (
	"errors"
	"path/filepath"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
)

func TestExplicitSnapshotReaderSurvivesSplitAndHistorySweep(t *testing.T) {
	m := openTestMachine(t, filepath.Join(t.TempDir(), "parent"))
	k := []byte("z")
	applyTestPut(t, m, 1, "default", k, []byte("obsolete"), 1)
	applyTestPut(t, m, 2, "default", k, []byte("retained"), 3)
	q := getRequest(m, "default", k)
	if _, err := m.PinSnapshotRead(5, q); !errors.Is(err, ErrStaleTarget) {
		t.Fatalf("unfenced pin: %v", err)
	}
	fence, err := ReadFenceCommand(5, q)
	requireNoError(t, err)
	applyHistoryTest(t, m, fence)
	del := singlePut(m, "default", k, nil, 6)
	del.Request.Mutations[0].Operation = &kv.Mutation_Delete{Delete: &kv.Delete{}}
	cmd, err := ApplyCommand(del, 7)
	requireNoError(t, err)
	applyHistoryTest(t, m, cmd)
	raiseHistoryFloor(t, m, 5)
	plan, err := m.PlanHistory(t.Context(), nil)
	requireNoError(t, err)
	if len(plan.Command) == 0 {
		t.Fatal("missing obsolete version")
	}
	applyHistoryTest(t, m, plan.Command)
	src := m.Route()
	child := &cluster.ShardRoute{Target: &cluster.ShardTarget{ShardId: 7, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: src.Target.ClusterIncarnation}, Range: &cluster.PhysicalKeyRange{Start: PhysicalPosition("default", k)}}
	split, err := m.ProveSplit(t.Context(), &cluster.TopologyStep{Id: topologyID(m, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT), Source: src, Assignment: &cluster.TopologyStep_Child{Child: child}})
	requireNoError(t, err)
	applyTopologyTest(t, m, m.Applied()+1, split.Command)
	if _, err := m.PinSnapshotRead(5, q); !errors.Is(err, ErrStaleTarget) {
		t.Fatalf("stale owner: %v", err)
	}
	seed, err := m.SplitSeed(t.Context(), child)
	requireNoError(t, err)
	dest, err := Open(filepath.Join(t.TempDir(), "child"), child.Target, child.Range, telemetry.TarpDatabase{})
	requireNoError(t, err)
	defer dest.Close()
	requireNoError(t, dest.Restore(0, seed))
	applyTestPut(t, dest, 1, "default", k, []byte("recreated"), 8)
	get := getRequest(dest, "default", k)
	a, err := dest.PinSnapshotRead(5, get)
	requireNoError(t, err)
	defer a.Close()
	b, err := dest.PinSnapshotRead(5, get)
	requireNoError(t, err)
	defer b.Close()
	raiseHistoryFloor(t, dest, 10)
	if _, err := dest.PinSnapshotRead(5, get); !errors.Is(err, ErrReadTooOld) {
		t.Fatalf("late read bypassed floor: %v", err)
	}
	for _, pin := range []*ReadPin{a, b} {
		result, err := pin.Get(t.Context(), get)
		requireNoError(t, err)
		if string(result.GetResponse().GetRecord().GetValue()) != "retained" {
			t.Fatalf("wrong result after split and recreation: %v", result)
		}
	}
}
