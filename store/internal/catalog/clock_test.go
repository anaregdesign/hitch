package catalog

import (
	"path/filepath"
	"testing"

	"github.com/anaregdesign/hitch/store/internal/telemetry"
)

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
