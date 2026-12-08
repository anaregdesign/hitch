package consensus

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/anaregdesign/hitch/store/internal/telemetry"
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
