package catalog

import (
	"errors"
	"math"
	"path/filepath"
	"testing"

	"github.com/anaregdesign/hitch/store/internal/telemetry"
)

func TestOnePhaseTimestampsReplayAndRestoreHighWaterMark(t *testing.T) {
	identity := []byte("pair replay fixture")
	open := func(dir string, existing bool) *Machine {
		t.Helper()
		machine, err := Open(dir, identity, existing, telemetry.TarpDatabase{})
		if err != nil {
			t.Fatal(err)
		}
		return machine
	}
	apply := func(machine *Machine, index uint64, command byte) []byte {
		t.Helper()
		result, err := machine.Apply(index, []byte{command})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	checkPair := func(machine *Machine, index, first uint64) {
		t.Helper()
		start, commit, err := OnePhaseTimestamps(apply(machine, index, AllocateOnePhaseCommand))
		if err != nil || start != first || commit != first+1 {
			t.Fatalf("pair at %d was (%d,%d), %v, expected (%d,%d)", index, start, commit, err, first, first+1)
		}
	}
	old := open(filepath.Join(t.TempDir(), "scalar-only"), false)
	defer old.Close()
	if previous, err := Timestamp(apply(old, 1, AllocateCommand)); err != nil || previous != 1 {
		t.Fatalf("initial scalar allocation = %d, %v", previous, err)
	}
	oldSnapshot, err := old.Snapshot(1)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "pair")
	machine := open(dir, false)
	if err := machine.Restore(1, oldSnapshot); err != nil {
		t.Fatal(err)
	}
	checkPair(machine, 2, 2)
	if err := machine.Close(); err != nil {
		t.Fatal(err)
	}
	machine = open(dir, true)
	defer machine.Close()
	checkPair(machine, 2, 2)
	pairedSnapshot, err := machine.Snapshot(2)
	if err != nil {
		t.Fatal(err)
	}
	replica := open(filepath.Join(t.TempDir(), "replica"), false)
	defer replica.Close()
	if err := replica.Restore(2, pairedSnapshot); err != nil {
		t.Fatal(err)
	}
	checkPair(replica, 2, 2)
	if next, err := Timestamp(apply(replica, 3, AllocateCommand)); err != nil || next != 4 {
		t.Fatalf("scalar after restore reused part of the pair: %d, %v", next, err)
	}
	checkPair(replica, 4, 5)
}

func TestOnePhaseTimestampsRejectExhaustionWithoutSpendingLastScalar(t *testing.T) {
	for _, scenario := range []struct {
		name  string
		floor uint64
		fits  bool
	}{
		{"last pair", math.MaxUint64 - 3, true},
		{"only one remains", math.MaxUint64 - 2, false},
		{"already exhausted", math.MaxUint64, false},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			machine, err := Open(filepath.Join(t.TempDir(), "catalog"), []byte("exhaustion fixture"), false, telemetry.TarpDatabase{})
			if err != nil {
				t.Fatal(err)
			}
			defer machine.Close()
			if err := machine.persist(0, scenario.floor, 0, nil, nil, false); err != nil {
				t.Fatal(err)
			}
			pair, err := machine.Apply(1, []byte{AllocateOnePhaseCommand})
			if err != nil {
				t.Fatal(err)
			}
			start, commit, err := OnePhaseTimestamps(pair)
			if scenario.fits {
				if err != nil || start != math.MaxUint64-2 || commit != math.MaxUint64-1 || machine.timestampHighWater != commit {
					t.Fatalf("last valid pair = (%d,%d), %v, high-water=%d", start, commit, err, machine.timestampHighWater)
				}
			} else if !errors.Is(err, ErrExhausted) || machine.timestampHighWater != scenario.floor {
				t.Fatalf("failed reservation changed high-water from %d to %d: %v", scenario.floor, machine.timestampHighWater, err)
			}
			single, err := machine.Apply(2, []byte{AllocateCommand})
			if err != nil {
				t.Fatal(err)
			}
			value, err := Timestamp(single)
			if scenario.floor == math.MaxUint64-2 {
				if err != nil || value != math.MaxUint64-1 {
					t.Fatalf("failed pair spent the last scalar: %d, %v", value, err)
				}
			} else if !errors.Is(err, ErrExhausted) || machine.timestampHighWater != math.MaxUint64 {
				t.Fatalf("scalar allocation wrapped after exhaustion: %d, %v", value, err)
			}
		})
	}
}

func TestClockReopenAndSnapshot(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "catalog")
	identity := []byte("fixed initial membership")
	machine, err := Open(directory, identity, false, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	checkAllocation := func(index, expected uint64) {
		t.Helper()
		outcome, err := machine.Apply(index, []byte{AllocateCommand})
		if err != nil {
			t.Fatal(err)
		}
		if timestamp, err := Timestamp(outcome); err != nil || timestamp != expected {
			t.Fatalf("allocation %d, %v, want %d", timestamp, err, expected)
		}
	}
	checkAllocation(1, 1)
	if err := machine.MarkBootstrapped(); err != nil {
		t.Fatal(err)
	}
	if err := machine.Close(); err != nil {
		t.Fatal(err)
	}
	if wrong, err := Open(directory, []byte("different membership"), true, telemetry.TarpDatabase{}); err == nil {
		wrong.Close()
		t.Fatal("changed bootstrap identity opened the catalog")
	}
	machine, err = Open(directory, identity, true, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer machine.Close()
	if ready, err := machine.Bootstrapped(); err != nil || !ready {
		t.Fatalf("bootstrap marker = %v, %v", ready, err)
	}
	checkAllocation(1, 1)
	checkAllocation(2, 2)
	snapshot, err := machine.Snapshot(2)
	if err != nil {
		t.Fatal(err)
	}
	checkAllocation(3, 3)
	if err := machine.Restore(2, snapshot); err == nil {
		t.Fatal("older snapshot replaced newer catalog state")
	}
	checkAllocation(4, 4)
}
