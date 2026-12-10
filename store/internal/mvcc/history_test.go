package mvcc

import (
	"bytes"
	"errors"
	"io"
	"path/filepath"
	"slices"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func TestHistoryPruneRetainsFloorTombstonePinnedViewAndOnePhaseReplay(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "history")
	m := openTestMachine(t, dir)
	key := []byte{0, 'k'}
	query := getRequest(m, "default", key)
	first, err := ApplyCommand(singlePut(m, "default", key, []byte("first"), 1), 2)
	requireNoError(t, err)
	receipt := applyHistoryTest(t, m, first)
	pinned := pinTestRead(t, m, 2, 3, query)
	applyTestPut(t, m, 3, "default", key, []byte("second"), 4)
	del := singlePut(m, "default", key, nil, 6)
	del.Request.Mutations[0].Operation = &kv.Mutation_Delete{Delete: &kv.Delete{}}
	delCommand, err := ApplyCommand(del, 7)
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
	applyTestPut(t, m, 7, "default", key, []byte("recreated"), 9)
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
	var first *cluster.ApplyRequest
	var receipt []byte
	var applyTimes []time.Duration
	for round := range rounds {
		values[0] = byte(round)
		ts := uint64(2*round + 1)
		request := singlePut(m, "default", []byte{0}, values, ts)
		for i := 1; i < keys; i++ {
			request.Request.Mutations = append(request.Request.Mutations, put([]byte{byte(i)}, values))
		}
		command, err := ApplyCommand(request, ts+1)
		requireNoError(t, err)
		start := time.Now()
		outcome := applyHistoryTest(t, m, command)
		applyTimes = append(applyTimes, time.Since(start))
		if result, err := DecodeApply(outcome); err != nil || result.GetResponse().GetApplied() == nil {
			t.Fatalf("overwrite %d: %v, %v", round, result, err)
		}
		if round == 0 {
			first, receipt = proto.CloneOf(request), outcome
		}
	}
	sample := func() MaintenanceStats {
		pin, err := m.PinCheckpoint(m.Applied())
		requireNoError(t, err)
		requireNoError(t, pin.Write(t.Context(), io.Discard))
		requireNoError(t, pin.Close())
		return m.MaintenanceStats()
	}
	measureReads := func() []time.Duration {
		t.Helper()
		var elapsed []time.Duration
		for i := range keys * 4 {
			query := getRequest(m, "default", []byte{byte(i % keys)})
			start := time.Now()
			pin, err := m.PinCurrentRead(t.Context(), query)
			requireNoError(t, err)
			got, err := pin.Get(t.Context(), query)
			requireNoError(t, errors.Join(err, pin.Close()))
			elapsed = append(elapsed, time.Since(start))
			if record := got.GetResponse().GetRecord(); !bytes.Equal(record.GetValue(), values) ||
				!bytes.Equal(record.GetRevision(), Revision(m.target.ClusterIncarnation, 2*rounds)) {
				t.Fatalf("read at step %d changed an acknowledged value or revision: %x", i, record.GetRevision())
			}
		}
		return elapsed
	}
	logTimes := func(phase string, values []time.Duration) {
		slices.Sort(values)
		t.Logf("%s samples=%d p50=%s p95=%s max=%s", phase,
			len(values), values[(len(values)-1)*50/100], values[(len(values)-1)*95/100], values[len(values)-1])
	}
	before := sample()
	logTimes("foreground apply during churn", applyTimes)
	logTimes("point reads before prune", measureReads())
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
	versionsPruned := sample()
	version := slices.Index(RecordFamilies[:], "version")
	primary := slices.Index(RecordFamilies[:], "primary")
	if versionsPruned.ReadFloor != 2*rounds+1 || versionsPruned.Mutations != before.Mutations ||
		before.Families.Usage[version].Records != keys*rounds || versionsPruned.Families.Usage[version].Records != keys ||
		pruned != before.Families.Usage[version].Bytes-versionsPruned.Families.Usage[version].Bytes || batches < 2 ||
		before.Families.Usage[primary] != versionsPruned.Families.Usage[primary] {
		t.Fatalf("version pruning changed live evidence: before=%+v after=%+v reclaimed=%d batches=%d", before, versionsPruned, pruned, batches)
	}
	// Drive the state-machine half of retirement after sealing. The native
	// Store qualification covers Catalog certification before invoking it.
	const through = 2 * rounds
	seal, err := PhaseSealCommand(m.Target(), through)
	requireNoError(t, err)
	applyHistoryTest(t, m, seal)
	var terminalBytes uint64
	cursor = nil
	for {
		page, err := m.PlanTerminalHistory(t.Context(), through, cursor)
		requireNoError(t, err)
		if len(page.Command) != 0 {
			deleted, err := PrunedHistoryBytes(applyHistoryTest(t, m, page.Command))
			requireNoError(t, err)
			terminalBytes += deleted
		}
		cursor = page.Before
		if cursor == nil {
			break
		}
	}
	terminalPruned := sample()
	compactStart := time.Now()
	_, err = m.CompactKeyOrder(t.Context())
	requireNoError(t, err)
	after := sample()
	if terminalBytes == 0 || after.PhaseFloor != through || after.Families.Usage[primary].Records != rounds ||
		after.Families.Usage[primary].Bytes >= before.Families.Usage[primary].Bytes ||
		after.Families.Usage != terminalPruned.Families.Usage ||
		after.Storage.SelectedDataBytes*2 >= before.Storage.SelectedDataBytes {
		t.Fatalf("retirement/compaction did not retain compact exact receipts: before=%+v after=%+v terminal_reclaimed=%d", before, after, terminalBytes)
	}
	t.Logf("fixed_keys=%d rounds=%d value_bytes=%d read_floor=%d sealed_through=%d version_bytes_reclaimed=%d terminal_bytes_reclaimed=%d selected_bytes_before=%d selected_bytes_pruned=%d selected_bytes_compacted=%d compact_elapsed=%s",
		keys, rounds, valueBytes, after.ReadFloor, after.PhaseFloor, pruned, terminalBytes, before.Storage.SelectedDataBytes,
		terminalPruned.Storage.SelectedDataBytes, after.Storage.SelectedDataBytes, time.Since(compactStart).Round(time.Millisecond))
	for i, name := range RecordFamilies {
		original, kept := before.Families.Usage[i], after.Families.Usage[i]
		t.Logf("family=%s before_records=%d before_bytes=%d after_records=%d after_bytes=%d",
			name, original.Records, original.Bytes, kept.Records, kept.Bytes)
	}
	logTimes("point reads after compact", measureReads())
	first.Target = m.Target()
	firstCommand, err := ApplyCommand(first, 1000)
	requireNoError(t, err)
	if got := applyHistoryTest(t, m, firstCommand); !bytes.Equal(got, receipt) {
		t.Fatal("terminal compaction changed the exact oldest acknowledgement")
	}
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
