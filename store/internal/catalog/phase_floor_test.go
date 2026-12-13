package catalog

import (
	"errors"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
)

func TestPhaseFloorRequiresEveryCurrentGenerationAfterCatalogRestore(t *testing.T) {
	f := openTestCatalog(t)
	split := func(id byte, target *cluster.ShardTarget, boundary byte) *cluster.ShardRoute {
		t.Helper()
		address := []byte{'d', 'e', 'f', 'a', 'u', 'l', 't', 0, boundary}
		if _, err := f.submit(requestSplit(id, target, address)); err != nil {
			t.Fatal(err)
		}
		report := &cluster.TopologyStepId{Change: topologyID(id), Kind: fenceParent}
		if _, err := f.report(1, report); err != nil {
			t.Fatal(err)
		}
		report.Kind = bootstrapChild
		for _, voter := range []uint64{1, 2, 3} {
			if _, err := f.report(voter, report); err != nil {
				t.Fatal(err)
			}
		}
		return f.machine.Lookup(address)
	}
	upper := split(1, f.machine.Route(2).Target, 'm')
	lower := f.machine.Route(2)
	phase := func(target *cluster.ShardTarget, through uint64, want PhaseFloor, wantErr error) {
		t.Helper()
		cmd, err := PhaseCommand(PhaseRequest{Store: 1, Target: target, Through: through})
		if err != nil {
			t.Fatal(err)
		}
		got, err := DecodePhaseFloor(f.apply(cmd))
		if !errors.Is(err, wantErr) || (wantErr == nil && got != want) {
			t.Fatalf("phase receipt for %v: got %+v, %v; want %+v, %v", target, got, err, want, wantErr)
		}
	}
	_, through, err := TimestampReservation(f.apply(TimestampReservationCommand(2)), 2)
	if err != nil {
		t.Fatal(err)
	}
	pending := PhaseFloor{Through: through}
	phase(nil, 0, pending, nil)
	phase(lower.Target, through, pending, nil)
	start, commit, err := TimestampReservation(f.apply(TimestampReservationCommand(2)), 2)
	if err != nil || start <= through {
		t.Fatalf("allocated start %d crossed the sealed cut %d: %v", start, through, err)
	}
	phase(nil, 0, pending, nil)

	middle := split(2, lower.Target, 'g')
	phase(upper.Target, through, pending, nil)
	phase(middle.Target, through, pending, nil)
	phase(lower.Target, through, PhaseFloor{}, ErrStale)
	restored := openTestCatalog(t)
	f.snapshotTo(restored)
	f = restored
	if got := f.machine.PhaseFloor(); got != pending {
		t.Fatalf("restore forgot the uncertified round: %+v", got)
	}
	currentLower := f.machine.Route(lower.Target.ShardId).Target
	phase(currentLower, commit, PhaseFloor{}, ErrStale)
	certified := PhaseFloor{Through: through, Certified: through}
	phase(currentLower, through, certified, nil)
	phase(currentLower, through, certified, nil)
	phase(nil, 0, PhaseFloor{Through: commit, Certified: through}, nil)
}
