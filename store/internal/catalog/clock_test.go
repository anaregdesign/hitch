package catalog

import (
	"bytes"
	"errors"
	"math"
	"path/filepath"
	"testing"

	"github.com/anaregdesign/hitch/store/internal/telemetry"
)

func TestTwoTimestampReservationReplayAndRestoreHighWaterMark(t *testing.T) {
	identity := []byte("pair replay fixture")
	open := func(dir string, existing bool) *Machine {
		t.Helper()
		machine, err := Open(dir, identity, existing, telemetry.TarpDatabase{})
		if err != nil {
			t.Fatal(err)
		}
		return machine
	}
	apply := func(machine *Machine, index uint64, command []byte) []byte {
		t.Helper()
		result, err := machine.Apply(index, command)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	checkPair := func(machine *Machine, index, first uint64) {
		t.Helper()
		start, commit, err := TimestampReservation(apply(machine, index, TimestampReservationCommand(2)), 2)
		if err != nil || start != first || commit != first+1 {
			t.Fatalf("pair at %d was (%d,%d), %v, expected (%d,%d)", index, start, commit, err, first, first+1)
		}
	}
	old := open(filepath.Join(t.TempDir(), "scalar-only"), false)
	defer old.Close()
	if previous, err := Timestamp(apply(old, 1, []byte{AllocateCommand})); err != nil || previous != 1 {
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
	if next, err := Timestamp(apply(replica, 3, []byte{AllocateCommand})); err != nil || next != 4 {
		t.Fatalf("scalar after restore reused part of the pair: %d, %v", next, err)
	}
	checkPair(replica, 4, 5)
}

func TestTwoTimestampReservationRejectsExhaustionWithoutSpendingLastScalar(t *testing.T) {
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
			pair, err := machine.Apply(1, TimestampReservationCommand(2))
			if err != nil {
				t.Fatal(err)
			}
			start, commit, err := TimestampReservation(pair, 2)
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

func TestApplyBatchCoalescesIntoSingleSyncAndReplaysIdempotently(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "catalog")
	identity := []byte("batch fixture")
	var metrics telemetry.Tarp
	machine, err := Open(dir, identity, false, metrics.Database("catalog", "state"))
	if err != nil {
		t.Fatal(err)
	}
	syncCount := func() uint64 {
		return metrics.Snapshot().Series[telemetry.TarpLabels{
			Group: "catalog", Database: "state", Phase: "data_sync", Path: "append", Outcome: "committed",
		}].Count
	}
	beforeSyncs := syncCount()
	entries := []BatchEntry{
		{Index: 1, Data: []byte{AllocateCommand}},
		{Index: 2, Data: TimestampReservationCommand(2)},
		{Index: 3, Data: TimestampReservationCommand(4)},
		{Index: 4},
		{Index: 5, Data: TimestampReservationCommand(2)},
		{Index: 6, Data: []byte{AllocateCommand}},
	}
	outcomes, err := machine.ApplyBatch(entries)
	if err != nil {
		t.Fatal(err)
	}
	if got := syncCount() - beforeSyncs; got != 1 {
		t.Fatalf("ApplyBatch executed %d state data_syncs for 6 commands, want 1", got)
	}
	if ts, err := Timestamp(outcomes[0]); err != nil || ts != 1 {
		t.Fatalf("entry 1 = %d, %v, want 1", ts, err)
	}
	if s, c, err := TimestampReservation(outcomes[1], 2); err != nil || s != 2 || c != 3 {
		t.Fatalf("entry 2 = (%d,%d), %v, want (2,3)", s, c, err)
	}
	if first, last, err := TimestampReservation(outcomes[2], 4); err != nil || first != 4 || last != 7 {
		t.Fatalf("entry 3 = [%d,%d], %v, want [4,7]", first, last, err)
	}
	if len(outcomes[3]) != 0 {
		t.Fatalf("no-op returned %x", outcomes[3])
	}
	if s, c, err := TimestampReservation(outcomes[4], 2); err != nil || s != 8 || c != 9 {
		t.Fatalf("entry 5 = (%d,%d), %v, want (8,9)", s, c, err)
	}
	if ts, err := Timestamp(outcomes[5]); err != nil || ts != 10 {
		t.Fatalf("entry 6 = %d, %v, want 10", ts, err)
	}
	if err := machine.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir, identity, true, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if applied, err := reopened.Applied(); err != nil || applied != 6 {
		t.Fatalf("reopened applied = %d, %v, want 6", applied, err)
	}
	replayed, err := reopened.ApplyBatch([]BatchEntry{
		{Index: 6, Data: []byte{AllocateCommand}},
		{Index: 7, Data: TimestampReservationCommand(2)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if ts, err := Timestamp(replayed[0]); err != nil || ts != 10 {
		t.Fatalf("replayed entry 6 = %d, %v, want 10", ts, err)
	}
	if s, c, err := TimestampReservation(replayed[1], 2); err != nil || s != 11 || c != 12 {
		t.Fatalf("entry 7 = (%d,%d), %v, want (11,12)", s, c, err)
	}
}

func TestCatalogRejectsRetiredCommandTags(t *testing.T) {
	dir := t.TempDir()
	identity := []byte("retired commands")
	m, err := Open(dir, identity, false, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	for _, tag := range []byte{1, 5} {
		if _, err := m.ApplyBatch([]BatchEntry{
			{Index: 1, Data: []byte{AllocateCommand}},
			{Index: 2, Data: []byte{tag}},
		}); err == nil {
			t.Fatalf("accepted retired command %d", tag)
		}
		state := encodeState(2, 1, tag)
		snapshot := appendField(append(bytes.Clone(format), state...), nil)
		if err := m.Restore(2, snapshot); err == nil {
			t.Fatalf("restored retired command %d", tag)
		}
		if m.applied != 0 || m.timestampHighWater != 0 {
			t.Fatalf("rejected command %d advanced the catalog", tag)
		}
	}
}
