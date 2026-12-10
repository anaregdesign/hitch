package mvcc

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

func TestKeyOrderMaintenancePreservesLogicalOrderAndData(t *testing.T) {
	machine := openTestMachine(t, filepath.Join(t.TempDir(), "store"))
	for i, key := range [][]byte{{'z'}, {'a', 0}, {'a'}} {
		applyTestPut(t, machine, uint64(i+1), "default", key, bytes.Repeat([]byte{byte(i)}, 4096), uint64(i*2+1))
	}
	query := &cluster.ScanRequest{Target: machine.Target(), Keyspace: "default", PhysicalRange: &cluster.PhysicalKeyRange{
		Start: PhysicalPosition("default", nil), End: KeyspaceEnd("default"),
	}}
	before := pinTestRead(t, machine, 4, 7, query)
	want, err := before.Scan(t.Context(), query)
	requireNoError(t, err)
	requireNoError(t, before.Close())
	_, err = machine.CompactKeyOrder(t.Context())
	requireNoError(t, err)
	stats := machine.MaintenanceStats()
	_, err = machine.CompactKeyOrder(t.Context())
	requireNoError(t, err)
	if stats.Storage.SelectedDataBytes != machine.MaintenanceStats().Storage.SelectedDataBytes {
		t.Fatal("an already-ordered repeat changed the selected footprint")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := machine.CompactKeyOrder(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled checkpoint returned %v", err)
	}
	after := pinTestRead(t, machine, 5, 8, query)
	got, err := after.Scan(t.Context(), query)
	requireNoError(t, err)
	if !proto.Equal(got, want) {
		t.Fatal("physical ordering changed the logical snapshot")
	}
}
