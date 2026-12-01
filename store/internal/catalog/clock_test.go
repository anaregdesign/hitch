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
	open := func(dir string, existing bool) *Clock {
		t.Helper()
		clock, err := Open(dir, identity, existing, telemetry.TarpDatabase{})
		if err != nil {
			t.Fatal(err)
		}
		return clock
	}
	apply := func(clock *Clock, index uint64, command byte) []byte {
		t.Helper()
		result, err := clock.Apply(index, []byte{command})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	checkPair := func(clock *Clock, index, first uint64) {
		t.Helper()
		start, commit, err := OnePhaseTimestamps(apply(clock, index, AllocateOnePhaseCommand))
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
	clock := open(dir, false)
	if err := clock.Restore(1, oldSnapshot); err != nil {
		t.Fatal(err)
	}
	checkPair(clock, 2, 2)
	if err := clock.Close(); err != nil {
		t.Fatal(err)
	}
	clock = open(dir, true)
	defer clock.Close()
	checkPair(clock, 2, 2)
	pairedSnapshot, err := clock.Snapshot(2)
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
			clock, err := Open(filepath.Join(t.TempDir(), "catalog"), []byte("exhaustion fixture"), false, telemetry.TarpDatabase{})
			if err != nil {
				t.Fatal(err)
			}
			defer clock.Close()
			if err := clock.persist(0, scenario.floor, 0, nil, nil, false); err != nil {
				t.Fatal(err)
			}
			pair, err := clock.Apply(1, []byte{AllocateOnePhaseCommand})
			if err != nil {
				t.Fatal(err)
			}
			start, commit, err := OnePhaseTimestamps(pair)
			if scenario.fits {
				if err != nil || start != math.MaxUint64-2 || commit != math.MaxUint64-1 || clock.value != commit {
					t.Fatalf("last valid pair = (%d,%d), %v, high-water=%d", start, commit, err, clock.value)
				}
			} else if !errors.Is(err, ErrExhausted) || clock.value != scenario.floor {
				t.Fatalf("failed reservation changed high-water from %d to %d: %v", scenario.floor, clock.value, err)
			}
			single, err := clock.Apply(2, []byte{AllocateCommand})
			if err != nil {
				t.Fatal(err)
			}
			value, err := Timestamp(single)
			if scenario.floor == math.MaxUint64-2 {
				if err != nil || value != math.MaxUint64-1 {
					t.Fatalf("failed pair spent the last scalar: %d, %v", value, err)
				}
			} else if !errors.Is(err, ErrExhausted) || clock.value != math.MaxUint64 {
				t.Fatalf("scalar allocation wrapped after exhaustion: %d, %v", value, err)
			}
		})
	}
}

func TestClockReopenAndSnapshot(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "catalog")
	identity := []byte("fixed initial membership")
	clock, err := Open(directory, identity, false, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	checkAllocation := func(index, expected uint64) {
		t.Helper()
		outcome, err := clock.Apply(index, []byte{AllocateCommand})
		if err != nil {
			t.Fatal(err)
		}
		if timestamp, err := Timestamp(outcome); err != nil || timestamp != expected {
			t.Fatalf("allocation %d, %v, want %d", timestamp, err, expected)
		}
	}
	checkAllocation(1, 1)
	if err := clock.MarkBootstrapped(); err != nil {
		t.Fatal(err)
	}
	if err := clock.Close(); err != nil {
		t.Fatal(err)
	}
	if wrong, err := Open(directory, []byte("different membership"), true, telemetry.TarpDatabase{}); err == nil {
		wrong.Close()
		t.Fatal("changed bootstrap identity opened the catalog")
	}
	clock, err = Open(directory, identity, true, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer clock.Close()
	if ready, err := clock.Bootstrapped(); err != nil || !ready {
		t.Fatalf("bootstrap marker = %v, %v", ready, err)
	}
	checkAllocation(1, 1)
	checkAllocation(2, 2)
	snapshot, err := clock.Snapshot(2)
	if err != nil {
		t.Fatal(err)
	}
	checkAllocation(3, 3)
	if err := clock.Restore(2, snapshot); err == nil {
		t.Fatal("older snapshot replaced newer clock")
	}
	checkAllocation(4, 4)
}
