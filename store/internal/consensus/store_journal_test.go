package consensus

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/anaregdesign/hitch/store/internal/telemetry"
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
	if err := w.commit([]journalOp{{key: prefixedKey(storeJournalPrefix(b), journalKey), remove: true}}); err != nil {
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

func TestResolveStoreJournalModeAutoDetectsExistingLayouts(t *testing.T) {
	fresh := t.TempDir()
	if shared, err := ResolveStoreJournalMode(fresh, true, true); err != nil || !shared {
		t.Fatalf("fresh directory resolved (%v, %v), want (true, nil)", shared, err)
	}
	if shared, err := ResolveStoreJournalMode(fresh, false, false); err != nil || shared {
		t.Fatalf("explicit disabled resolved (%v, %v), want (false, nil)", shared, err)
	}

	legacy := t.TempDir()
	if err := os.MkdirAll(filepath.Join(legacy, "raft-1", "log"), 0o700); err != nil {
		t.Fatal(err)
	}
	if shared, err := ResolveStoreJournalMode(legacy, true, true); err != nil || shared {
		t.Fatalf("existing dedicated directory resolved (%v, %v), want (false, nil)", shared, err)
	}

	sharedRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(sharedRoot, storeJournalName), 0o700); err != nil {
		t.Fatal(err)
	}
	if shared, err := ResolveStoreJournalMode(sharedRoot, false, true); err != nil || !shared {
		t.Fatalf("existing shared journal resolved (%v, %v), want (true, nil)", shared, err)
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
