package mvcc

import (
	"bytes"
	"errors"
	"io"
	"path/filepath"
	"slices"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func TestHistoryPruneRetainsFloorTombstonePinnedViewAndOnePhaseReplay(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "history")
	m := openTestMachine(t, dir)
	key := []byte{0, 'k'}
	query := getRequest(m, 1, key)
	first, err := ApplyCommand(singlePut(m, 1, key, []byte("first"), 1, 2))
	requireNoError(t, err)
	receipt := applyHistoryTest(t, m, first)
	pinned := pinTestRead(t, m, 2, 3, query)
	applyTestPut(t, m, 3, 1, key, []byte("second"), 4)
	del := singlePut(m, 1, key, nil, 6, 7)
	del.Request.Mutations[0].Operation = &kv.Mutation_Delete{Delete: &kv.Delete{}}
	delCommand, err := ApplyCommand(del)
	requireNoError(t, err)
	applyHistoryTest(t, m, delCommand)

	waiting, err := m.PinFencedRead(7)
	requireNoError(t, err)
	defer waiting.Close()
	raiseHistoryFloor(t, m, 8)
	delay, err := ReadFenceCommand(7, query)
	requireNoError(t, err)
	out, err := m.Apply(6, delay)
	requireNoError(t, err)
	if !errors.Is(CheckOutcome(out), ErrReadTooOld) {
		t.Fatal("a reserved but not applied read bypassed the newer floor")
	}
	if _, err := m.PinFencedRead(6); !errors.Is(err, ErrReadTooOld) {
		t.Fatalf("new pin below floor: %v", err)
	}
	applyTestPut(t, m, 7, 1, key, []byte("recreated"), 9)
	latest, err := m.PinCurrentRead(t.Context(), query)
	requireNoError(t, err)
	viewBefore, err := latest.Get(t.Context(), query)
	requireNoError(t, err)
	requireNoError(t, latest.Close())
	page, err := m.PlanHistory(t.Context(), nil)
	requireNoError(t, err)
	pruned, err := PrunedHistoryBytes(applyHistoryTest(t, m, page.Command))
	requireNoError(t, err)
	if pruned == 0 || page.Before != nil {
		t.Fatalf("unexpected prune result: %d bytes, %x continuation", pruned, page.Before)
	}
	replayed, err := PrunedHistoryBytes(applyHistoryTest(t, m, page.Command))
	requireNoError(t, err)
	if replayed != 0 {
		t.Fatalf("idempotent batch reclaimed %d bytes twice", replayed)
	}
	older, err := pinned.Get(t.Context(), query)
	requireNoError(t, err)
	if record := older.GetResponse().GetRecord(); string(record.GetValue()) != "first" ||
		!bytes.Equal(record.GetRevision(), Revision(m.target.ClusterIncarnation, 2)) {
		t.Fatalf("prune changed the already pinned read: %v", record)
	}
	requireNoError(t, pinned.Close())
	atFloor := pinTestRead(t, m, 10, 8, query)
	deleted, err := atFloor.Get(t.Context(), query)
	requireNoError(t, err)
	if deleted.GetResponse().GetRecord() != nil {
		t.Fatalf("prune resurrected a deleted version at the floor: %v", deleted)
	}
	requireNoError(t, atFloor.Close())
	latest, err = m.PinCurrentRead(t.Context(), query)
	requireNoError(t, err)
	after, err := latest.Get(t.Context(), query)
	requireNoError(t, err)
	requireNoError(t, latest.Close())
	if !proto.Equal(after, viewBefore) || string(after.GetResponse().GetRecord().GetValue()) != "recreated" {
		t.Fatalf("prune changed the latest response or view token: %v", after)
	}
	requireNoError(t, m.Close())
	m = openTestMachine(t, dir)
	if m.MaintenanceStats().ReadFloor != 8 || !bytes.Equal(applyHistoryTest(t, m, first), receipt) {
		t.Fatal("reopen lost the read floor or exact 1PC response")
	}
}

func TestHistoryPruneRevalidatesAndCompactsFixedKeys(t *testing.T) {
	m := openTestMachine(t, filepath.Join(t.TempDir(), "overwrites"))
	const keys, rounds, valueBytes = 8, 24, 16 << 10
	values := make([]byte, valueBytes)
	for round := range rounds {
		values[0] = byte(round)
		ts := uint64(2*round + 1)
		request := singlePut(m, 1, []byte{0}, values, ts, ts+1)
		for i := 1; i < keys; i++ {
			request.Request.Mutations = append(request.Request.Mutations, put([]byte{byte(i)}, values))
		}
		command, err := ApplyCommand(request)
		requireNoError(t, err)
		if result, err := DecodeApply(applyHistoryTest(t, m, command)); err != nil || result.GetResponse().GetApplied() == nil {
			t.Fatalf("overwrite %d: %v, %v", round, result, err)
		}
	}
	sample := func() MaintenanceStats {
		pin, err := m.PinCheckpoint(m.Applied())
		requireNoError(t, err)
		requireNoError(t, pin.Write(t.Context(), io.Discard))
		requireNoError(t, pin.Close())
		return m.MaintenanceStats()
	}
	before := sample()
	raiseHistoryFloor(t, m, 2*rounds+1)
	page, err := m.PlanHistory(t.Context(), nil)
	requireNoError(t, err)
	target := m.Target()
	next := proto.CloneOf(target)
	next.MembershipVersion++
	change, err := SetTargetCommand(target, next, topologyID(m, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ADD_LEARNER))
	requireNoError(t, err)
	applyHistoryTest(t, m, change)
	result, err := m.Apply(m.Applied()+1, page.Command)
	requireNoError(t, err)
	if !errors.Is(CheckOutcome(result), ErrStaleTarget) {
		t.Fatal("a delayed plan survived the applied membership change")
	}
	var cursor []byte
	var pruned uint64
	var batches int
	for {
		page, err := m.PlanHistory(t.Context(), cursor)
		requireNoError(t, err)
		if len(page.Command) != 0 {
			deleted, err := PrunedHistoryBytes(applyHistoryTest(t, m, page.Command))
			requireNoError(t, err)
			pruned += deleted
			batches++
		}
		cursor = page.Before
		if cursor == nil {
			break
		}
	}
	_, err = m.CompactKeyOrder(t.Context())
	requireNoError(t, err)
	after := sample()
	version := slices.Index(RecordFamilies[:], "version")
	primary := slices.Index(RecordFamilies[:], "primary")
	if after.ReadFloor != 2*rounds+1 || after.Mutations != before.Mutations ||
		before.Families.Usage[version].Records != keys*rounds || after.Families.Usage[version].Records != keys ||
		pruned != before.Families.Usage[version].Bytes-after.Families.Usage[version].Bytes || batches < 2 ||
		before.Families.Usage[primary] != after.Families.Usage[primary] ||
		after.Storage.SelectedDataBytes*2 >= before.Storage.SelectedDataBytes {
		t.Fatalf("compaction did not remove only obsolete data: before=%+v after=%+v reclaimed=%d batches=%d", before, after, pruned, batches)
	}
	query := getRequest(m, 1, []byte{0})
	pin, err := m.PinCurrentRead(t.Context(), query)
	requireNoError(t, err)
	defer pin.Close()
	read, err := pin.Get(t.Context(), query)
	requireNoError(t, err)
	if record := read.GetResponse().GetRecord(); len(record.GetValue()) != valueBytes || record.Value[0] != rounds-1 ||
		!bytes.Equal(record.GetRevision(), Revision(m.target.ClusterIncarnation, 2*rounds)) {
		t.Fatalf("compacted latest value or revision changed: %v", record.GetRevision())
	}
	t.Logf("fixed_keys=%d obsolete_encoded_bytes=%d selected_bytes_before=%d selected_bytes_after=%d primary_records=%d",
		keys, pruned, before.Storage.SelectedDataBytes, after.Storage.SelectedDataBytes, after.Families.Usage[primary].Records)
}

func applyHistoryTest(t *testing.T, m *Machine, command []byte) []byte {
	t.Helper()
	result, err := m.Apply(m.Applied()+1, command)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(result))
	return result
}

func raiseHistoryFloor(t *testing.T, m *Machine, floor uint64) {
	t.Helper()
	command, err := ReadFloorCommand(m.Target(), floor)
	requireNoError(t, err)
	applyHistoryTest(t, m, command)
}
