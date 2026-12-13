package consensus

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"github.com/anaregdesign/tarp"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestSharedStoreJournalNamespacesAndReopen(t *testing.T) {
	root := t.TempDir()
	openStore := func() *StoreJournal {
		t.Helper()
		w, err := OpenStoreJournal(root, true, telemetry.TarpDatabase{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := w.Close(); err != nil {
				t.Error(err)
			}
		})
		return w
	}
	a, b := filepath.Join(root, "raft-1"), filepath.Join(root, "raft-2-replica-1")
	open := func(w *StoreJournal, dir string, existing bool) *journal {
		t.Helper()
		j, _, _, err := openJournal(Config{ID: 1, Dir: dir, InitialVoters: []uint64{1, 2, 3},
			StoreJournal: w, RequireExisting: existing})
		if err != nil {
			t.Fatal(err)
		}
		return j
	}
	w := openStore()
	first, second := open(w, a, false), open(w, b, false)
	if _, _, _, err := openJournal(Config{ID: 1, Dir: a, StoreJournal: w}); err == nil {
		t.Fatal("duplicate replica acquired the same shared namespace")
	}
	key := []byte("same-journal-key")
	for i, j := range []*journal{first, second} {
		batch := j.newBatch()
		batch.Put(key, []byte{byte(i)})
		if err := j.write(batch, j.state); err != nil {
			t.Fatal(err)
		}
		if err := j.close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStoreJournal(root, false, telemetry.TarpDatabase{}); err == nil {
		t.Fatal("dedicated mode silently opened a Store with a shared journal")
	}

	w = openStore()
	for i, dir := range []string{a, b} {
		j := open(w, dir, true)
		data, err := j.get(key)
		if err != nil || len(data) != 1 || data[0] != byte(i) {
			t.Fatalf("namespace %d recovered %x instead of %d: %v", i, data, i, err)
		}
		if err := j.close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.commitStripe(w.stripes[0], -1, []journalOp{{key: prefixedKey(storeJournalPrefix(b), journalKey), remove: true}}, false); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := openJournal(Config{ID: 1, Dir: b, StoreJournal: w, RequireExisting: true}); err == nil {
		t.Fatal("recreated lost metadata for an initialized replica")
	}
	j := open(w, a, true)
	if err := j.close(); err != nil {
		t.Fatal(err)
	}
}

func TestSharedStoreJournalRejectsInitializedDedicatedStore(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "raft-1"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStoreJournal(root, true, telemetry.TarpDatabase{}); err == nil {
		t.Fatal("enabling shared mode silently initialized over existing Raft data")
	}
}

func TestDedicatedModeRejectsSharedJournal(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, storeJournalName), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStoreJournal(root, false, telemetry.TarpDatabase{}); err == nil {
		t.Fatal("disabling shared mode ignored existing Raft data")
	}
}

func TestStoreJournalGroupCommitsConcurrentReplicaBatches(t *testing.T) {
	root := t.TempDir()
	var metrics telemetry.Tarp
	w, err := OpenStoreJournal(root, true, metrics.Database("store", "journal"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	const groups = 8
	const entriesPerGroup = 8
	journals := make([]*journal, groups)
	for g := range groups {
		j, _, _, err := openJournal(Config{
			ID: 1, Dir: filepath.Join(root, fmt.Sprintf("raft-%d", g+1)),
			InitialVoters: []uint64{1}, StoreJournal: w,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer j.close()
		journals[g] = j
	}
	syncCount := func() uint64 {
		return metrics.Snapshot().Series[telemetry.TarpLabels{
			Group: "store", Database: "journal", Phase: "data_sync", Path: "append", Outcome: "committed",
		}].Count
	}
	beforeSyncs := syncCount()
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, groups*entriesPerGroup)
	for g, j := range journals {
		wg.Add(1)
		go func(groupIdx int, j *journal) {
			defer wg.Done()
			<-start
			for idx := uint64(1); idx <= entriesPerGroup; idx++ {
				payload := []byte(fmt.Sprintf("g%d-e%d", groupIdx, idx))
				if err := j.saveReady(raft.Ready{
					HardState: &raftpb.HardState{Term: new(uint64(1)), Vote: new(uint64(1)), Commit: new(idx)},
					Entries:   []*raftpb.Entry{{Term: new(uint64(1)), Index: new(idx), Data: payload}},
				}); err != nil {
					errs <- err
					return
				}
			}
		}(g, j)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	totalBatches := uint64(groups * entriesPerGroup)
	actualSyncs := syncCount() - beforeSyncs
	if actualSyncs == 0 || actualSyncs >= totalBatches {
		t.Fatalf("StoreJournal executed %d data_syncs for %d concurrent batches; expected coalescing (< %d)", actualSyncs, totalBatches, totalBatches)
	}
	for g, j := range journals {
		for idx := uint64(1); idx <= entriesPerGroup; idx++ {
			raw, err := j.get(entryKey(idx))
			if err != nil {
				t.Fatalf("group %d entry %d missing: %v", g+1, idx, err)
			}
			var entry raftpb.Entry
			if err := proto.Unmarshal(raw, &entry); err != nil || string(entry.Data) != fmt.Sprintf("g%d-e%d", g, idx) {
				t.Fatalf("group %d entry %d corrupted: %q, %v", g+1, idx, entry.Data, err)
			}
		}
	}
}

func TestStoreJournalUrgentWriteDoesNotWakeNextBatch(t *testing.T) {
	w, err := OpenStoreJournal(t.TempDir(), true, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	s := w.stripes[0]
	var batch StoreWALBatchSample
	w.SetObserver(func(sample StoreWALBatchSample) { batch = sample })
	if err := w.commitStripe(s, -1, []journalOp{{key: []byte("k"), value: []byte("v")}}, false); err != nil {
		t.Fatal(err)
	}
	// The observer runs before the writer replies. No other requests can
	// consume a stale wake or change the sample in this test.
	if !batch.OK || batch.Trigger != StoreWALTriggerUrgent || len(batch.Requests) != 1 || batch.Requests[0].Batchable {
		t.Fatalf("unexpected urgent batch: %+v", batch)
	}
	if cap(batch.Requests) != len(batch.Requests) {
		t.Errorf("sample capacity = %d for %d requests", cap(batch.Requests), len(batch.Requests))
	}
	select {
	case <-s.urgentWake:
		t.Error("completed write left an urgent wake for an unrelated batch")
	default:
	}
}

func TestStoreJournalCoalesceTargetMatchesFullScan(t *testing.T) {
	var s storeJournalStripe
	const now = int64(time.Second)
	const cutoff = now - int64(storeJournalStreamHorizon)
	const gap = storeJournalMinStreamGap
	for i := range s.slotActiveAt {
		s.slotActiveAt[i].Store(cutoff - 1)
		s.slotGapNs[i].Store(int64(gap))
	}
	// Activate slots from the end. The cap applies to matches, not slots visited.
	for active := 0; active <= maxJournalGroup; active++ {
		if active > 0 {
			s.slotActiveAt[maxJournalGroup-active].Store(cutoff)
		}
		for _, groups := range []int{1, 2, storeJournalMaxCoalesce - 1, storeJournalMaxCoalesce, maxJournalGroup + 1} {
			want := min(storeJournalMaxCoalesce, max(1, min(active, groups)))
			if got := s.coalesceTarget(groups, now, gap, true); got != want {
				t.Fatalf("%d groups, %d active: target = %d, want %d", groups, active, got, want)
			}
			if got := s.coalesceTarget(groups, now, gap, false); got != 1 {
				t.Fatalf("%d groups, %d active without overlap: target = %d, want 1", groups, active, got)
			}
		}
	}
}

func TestStoreJournalTimerRequiresRecentOverlap(t *testing.T) {
	const horizon = 25 * time.Millisecond
	start := time.Unix(100, 0)
	var overlap journalOverlap
	check := func(elapsed time.Duration, drained int, want bool) {
		t.Helper()
		if got := overlap.afterDrain(start.Add(elapsed), drained); got != want {
			t.Fatalf("at %s, drained %d: overlap = %t, want %t", elapsed, drained, got, want)
		}
	}
	check(0, 1, false)
	check(time.Millisecond, 2, true)
	// A second arrival during the wait met the target. It must not move
	// the expiry from the last immediate drain to this later sync.
	overlap.afterSync(start.Add(3*time.Millisecond), 0, StoreWALTriggerTarget, 2)
	check(time.Millisecond+horizon, 1, true)
	check(time.Millisecond+horizon+time.Nanosecond, 1, false)

	// A queued successor after sync proves overlap even if the initial
	// batch contained only one request. One solo timeout disarms it.
	overlap.afterSync(start.Add(30*time.Millisecond), 1, StoreWALTriggerTarget, 1)
	check(31*time.Millisecond, 1, true)
	overlap.afterSync(start.Add(32*time.Millisecond), 0, StoreWALTriggerTimer, 1)
	check(33*time.Millisecond, 1, false)
	check(34*time.Millisecond, 2, true)
	overlap.afterSync(start.Add(35*time.Millisecond), 0, StoreWALTriggerTimer, 2)
	check(36*time.Millisecond, 1, true)
	overlap.afterSync(start.Add(37*time.Millisecond), 1, StoreWALTriggerTimer, 1)
	check(37*time.Millisecond+horizon, 1, true)
	check(37*time.Millisecond+horizon+time.Nanosecond, 1, false)
}

func TestStoreJournalActiveGroupTargetIgnoresIdleGroups(t *testing.T) {
	root := t.TempDir()
	w, err := OpenStoreJournal(root, true, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}()

	var mu sync.Mutex
	var batches []StoreWALBatchSample
	w.SetObserver(func(sample StoreWALBatchSample) {
		cloned := sample
		cloned.Requests = append([]StoreWALRequestSample(nil), sample.Requests...)
		mu.Lock()
		batches = append(batches, cloned)
		mu.Unlock()
	})

	// Claim 4 groups (1 idle catalog + 3 active data shards).
	names := []string{"raft-catalog", "raft-2", "raft-3", "raft-4"}
	journals := make([]*journal, len(names))
	for i, name := range names {
		j, _, _, err := openJournal(Config{
			ID: 1, Dir: filepath.Join(root, name), InitialVoters: []uint64{1}, StoreJournal: w,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer j.close()
		journals[i] = j
	}

	// Clear startup metadata writes and wait beyond stream horizon so all groups start idle.
	time.Sleep(storeJournalStreamHorizon + 2*time.Millisecond)
	mu.Lock()
	batches = nil
	mu.Unlock()

	// Single active group must fire immediately via StoreWALTriggerTarget without timer wait.
	msg1 := []*raftpb.Message{{
		Entries: []*raftpb.Entry{{Term: new(uint64(1)), Index: new(uint64(1)), Data: []byte("solo")}},
		Term:    new(uint64(1)), Vote: new(uint64(1)), Commit: new(uint64(1)),
	}}
	if _, _, err := journals[1].saveAppendBatch(msg1, true); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if len(batches) != 1 || batches[0].Trigger != StoreWALTriggerTarget || len(batches[0].Requests) != 1 {
		t.Fatalf("single active group batch = %+v, want 1 target-triggered request", batches)
	}
	batches = nil
	mu.Unlock()

	// Activate all 3 data groups into active streaming state while raft-catalog stays idle, then submit a 3-way burst.
	for round := range 2 {
		var warmWG sync.WaitGroup
		warmErrs := make(chan error, 3)
		for i := 1; i <= 3; i++ {
			warmWG.Add(1)
			go func(groupIdx int) {
				defer warmWG.Done()
				idx := journals[groupIdx].lastIndex() + 1
				m := []*raftpb.Message{{
					Entries: []*raftpb.Entry{{Term: new(uint64(1)), Index: new(idx), Data: fmt.Appendf(nil, "warm-%d", round)}},
					Term:    new(uint64(1)), Vote: new(uint64(1)), Commit: new(idx),
				}}
				if _, _, err := journals[groupIdx].saveAppendBatch(m, true); err != nil {
					warmErrs <- err
				}
			}(i)
		}
		warmWG.Wait()
		close(warmErrs)
		for err := range warmErrs {
			t.Fatal(err)
		}
	}
	mu.Lock()
	batches = nil
	mu.Unlock()

	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, 3)
	for i := 1; i <= 3; i++ {
		wg.Add(1)
		go func(groupIdx int) {
			defer wg.Done()
			idx := journals[groupIdx].lastIndex() + 1
			m := []*raftpb.Message{{
				Entries: []*raftpb.Entry{{Term: new(uint64(1)), Index: new(idx), Data: []byte("burst")}},
			}}
			<-start
			if _, _, err := journals[groupIdx].saveAppendBatch(m, true); err != nil {
				errs <- err
			}
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(batches) == 0 {
		t.Fatal("expected recorded StoreWAL batches")
	}
	totalReqs := 0
	for _, b := range batches {
		totalReqs += len(b.Requests)
	}
	if totalReqs != 3 {
		t.Fatalf("recorded %d requests across batches, want 3", totalReqs)
	}
}

func TestOpenStoreJournalStripedReopenAndInspectCut(t *testing.T) {
	root := t.TempDir()
	w, err := OpenStoreJournalStriped(root, true, 2, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	dirs := []string{
		filepath.Join(root, "raft-catalog"),
		filepath.Join(root, "raft-2"),
		filepath.Join(root, "raft-3"),
		filepath.Join(root, "raft-4"),
	}
	for _, dir := range dirs {
		j, _, _, err := openJournal(Config{
			ID: 1, Dir: dir, InitialVoters: []uint64{1}, StoreJournal: w,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := j.saveReady(raft.Ready{
			HardState: &raftpb.HardState{Term: new(uint64(1)), Vote: new(uint64(1)), Commit: new(uint64(1))},
			Entries:   []*raftpb.Entry{{Term: new(uint64(1)), Index: new(uint64(1)), Data: []byte("v")}},
		}); err != nil {
			t.Fatal(err)
		}
		if err := j.saveApplied(1, nil); err != nil {
			t.Fatal(err)
		}
		if err := j.close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := OpenStoreJournalStriped(root, true, 4, telemetry.TarpDatabase{}); err == nil {
		t.Fatal("accepted mismatched stripe count on reopen")
	}

	reopened, err := OpenStoreJournal(root, true, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	if len(reopened.stripes) != 2 {
		t.Fatalf("auto-detected stripes = %d, want 2", len(reopened.stripes))
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}

	for _, dir := range dirs {
		cut, err := InspectCut(t.Context(), dir, 1)
		if err != nil || cut.Index != 1 || cut.Term != 1 {
			t.Fatalf("InspectCut(%s) = (%+v, %v), want index=1 term=1", dir, cut, err)
		}
	}
}

func TestStripedJournalManifestReadIsBounded(t *testing.T) {
	for width := 2; width <= maxStoreJournalStripes; width++ {
		want := fmt.Sprintf("%d\n", width)
		for _, input := range []string{want, "", want[:1], "0" + want, "1\n", want + "trailing data"} {
			r := strings.NewReader(input)
			if err := checkStripeManifest(r, width); (err == nil) != (input == want) {
				t.Errorf("width %d, manifest %q: %v", width, input, err)
			}
			if n := len(input) - r.Len(); n > 3 {
				t.Errorf("read %d bytes for a two-byte manifest", n)
			}
		}
	}
}

func TestStripedJournalRejectsMissingLastStripe(t *testing.T) {
	root := t.TempDir()
	w, err := OpenStoreJournalStriped(root, true, 3, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, storeJournalName)
	if err := os.Rename(filepath.Join(dir, "stripe-2"), filepath.Join(root, "lost")); err != nil {
		t.Fatal(err)
	}
	if reopened, err := OpenStoreJournal(root, true, telemetry.TarpDatabase{}); err == nil {
		reopened.Close()
		t.Fatal("remaining directories changed the routing modulus")
	}
	if _, err := resolveSharedJournalDBPath(dir, "raft-1"); err == nil {
		t.Fatal("offline inspection accepted an incomplete journal")
	}
	if err := os.Remove(filepath.Join(dir, stripeManifest)); err != nil {
		t.Fatal(err)
	}
	if _, err := detectExistingStripes(dir); err == nil {
		t.Fatal("accepted striped journal without its manifest")
	}
}

func TestJournalActivitySampleDoesNotLimitReplicaCount(t *testing.T) {
	root := t.TempDir()
	w, err := OpenStoreJournal(root, true, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for i := range maxJournalGroup + 1 {
		name, stripe, slot, err := w.claim(filepath.Join(root, fmt.Sprintf("raft-%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		defer w.release(name)
		if i == maxJournalGroup {
			if slot != -1 {
				t.Fatalf("overflow sample slot = %d", slot)
			}
			if err := w.commitStripe(stripe, slot, []journalOp{{key: []byte("overflow"), value: []byte("ok")}}, true); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// Force the immediate drain to hit a capacity boundary while the adaptive
// timer would otherwise be armed. A second rejected request must never
// overwrite the first carry or leave its replica waiting forever.
func TestStoreJournalCarriesOverflowInOrder(t *testing.T) {
	db, err := tarp.Open(t.TempDir(), tarp.Options{MaxRecordBytes: 256})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := storeJournalStripe{
		owner: &StoreJournal{}, db: db,
		queue: make(chan journalWrite, 5), done: make(chan struct{}),
	}
	s.groupCount.Store(5)
	now := time.Now().UnixNano()
	var replies [5]chan error
	for i, size := range []int{1, 1, 512, 512, 2} {
		s.slotActiveAt[i].Store(now)
		s.slotGapNs[i].Store(1)
		replies[i] = make(chan error, 1)
		s.queue <- journalWrite{
			ops:  []journalOp{{key: []byte("key"), value: make([]byte, size)}},
			done: replies[i], batchable: true,
		}
	}
	close(s.queue)
	s.run()
	for i, reply := range replies {
		select {
		case err := <-reply:
			if (err != nil) != (i == 2 || i == 3) {
				t.Errorf("request %d returned %v", i, err)
			}
		default:
			t.Errorf("request %d lost its reply", i)
		}
	}
	if v, err := db.Get([]byte("key")); err != nil || len(v) != 2 {
		t.Fatalf("last write missing: got %d bytes, %v", len(v), err)
	}
}
