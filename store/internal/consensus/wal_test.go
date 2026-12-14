package consensus

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
)

func testWAL(t *testing.T, dir string, existing bool) *walLog {
	t.Helper()
	w, err := openWAL(t.Context(), dir, existing)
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

func writeFrame(t *testing.T, w *walLog, ops ...journalOp) {
	t.Helper()
	buf := make([]byte, frameHeader)
	if err := addJournalOps(&buf, ops, maxFrameBytes); err != nil {
		t.Fatal(err)
	}
	if err := w.commit(buf); err != nil {
		t.Fatal(err)
	}
}

func TestJournalPrefixTrimKeepsColdGroupAcrossRotations(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "journal")
	w := testWAL(t, dir, false)
	w.segmentBytes = 1024
	k := func(group string, index uint64) []byte {
		return prefixedKey(storeJournalPrefix(group), entryKey(index))
	}
	writeFrame(t, w, journalOp{key: k("cold", 1), value: []byte("protected")})
	const last uint64 = 50
	for i := uint64(1); i <= last; i++ {
		writeFrame(t, w, journalOp{key: k("hot", i), value: bytes.Repeat([]byte{byte(i)}, 240)})
		if i > 2 {
			writeFrame(t, w, journalOp{key: k("hot", 1), through: i - 2})
		}
	}
	if w.first <= 6 || w.last-w.first > 5 || len(w.rows) != 3 || uint64(len(w.segmentLive)) > w.last-w.first+1 {
		t.Fatalf("unbounded retention %d..%d, rows=%d", w.first, w.last, len(w.rows))
	}
	if _, err := openWAL(t.Context(), dir, true); err == nil {
		t.Fatal("second writer acquired the same journal")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w = testWAL(t, dir, true)
	if got, err := w.Get(k("cold", 1)); err != nil || string(got) != "protected" {
		t.Fatalf("cold group lost: %q %v", got, err)
	}
	if _, err := w.Get(k("hot", last-2)); !errors.Is(err, errMissingRow) {
		t.Fatalf("trimmed prefix returned: %v", err)
	}
	for i := last - 1; i <= last; i++ {
		if got, err := w.Get(k("hot", i)); err != nil || !bytes.Equal(got, bytes.Repeat([]byte{byte(i)}, 240)) {
			t.Fatalf("incorrect suffix at %d: %x %v", i, got, err)
		}
	}
}

func TestJournalRecoveryAcrossSegmentRetirement(t *testing.T) {
	for _, publish := range []bool{false, true} {
		t.Run(fmt.Sprintf("selected=%t", publish), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "wal")
			w := testWAL(t, dir, false)
			cold := journalOp{key: []byte("cold"), value: []byte("retained")}
			hot := journalOp{key: []byte("hot"), value: []byte("old")}
			writeFrame(t, w, cold, hot)
			oldPath := w.path(w.first)
			if err := w.rotate(); err != nil {
				t.Fatal(err)
			}
			hot.value = []byte("latest")
			writeFrame(t, w, hot)
			// Simulate losing the process after the relocation has been
			// synced, on either side of root publication and before unlink.
			writeFrame(t, w, cold)
			if publish {
				if err := w.publish(w.first+1, w.last); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			w = testWAL(t, dir, true)
			for _, op := range []journalOp{cold, hot} {
				value, err := w.Get(op.key)
				if err != nil || !bytes.Equal(value, op.value) {
					t.Fatalf("recovered %q = %q: %v", op.key, value, err)
				}
			}
			if _, err := os.Stat(oldPath); publish && !errors.Is(err, os.ErrNotExist) || !publish && err != nil {
				t.Fatalf("incorrect retirement after reopen: %v", err)
			}
		})
	}
}

func TestJournalRetirementRejectsOversizedSealedSegment(t *testing.T) {
	w := testWAL(t, filepath.Join(t.TempDir(), "wal"), false)
	hot := journalOp{key: []byte("hot"), value: []byte("live")}
	writeFrame(t, w, hot)
	if err := w.rotate(); err != nil {
		t.Fatal(err)
	}
	writeFrame(t, w, hot)
	// No live rows remain in segment 1. Validate its header and extent
	// without trusting the on-disk size for allocation or deleting a file.
	path := w.path(w.first)
	if err := os.Truncate(path, walHeader+maxFrameBytes+1); err != nil {
		t.Fatal(err)
	}
	w.segmentBytes = 1
	if err := w.retire(); err == nil || w.first != 1 {
		t.Fatal("retired a damaged sealed segment")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
}

func TestJournalRangeTrimHasConstantWireSize(t *testing.T) {
	j := journal{prefix: storeJournalPrefix("raft-1")}
	batch := j.newBatch()
	deleteEntries(batch, 1, 12288)
	buf := make([]byte, frameHeader)
	if err := addJournalOps(&buf, batch.ops, maxFrameBytes); err != nil {
		t.Fatal(err)
	}
	if len(batch.ops) != 1 || len(buf) > 128 {
		t.Fatalf("trim of 12288 entries encoded as %d operations in %d bytes", len(batch.ops), len(buf))
	}
}

func TestJournalRecoveryRequiresWholeSelectedFrame(t *testing.T) {
	for _, damage := range []string{"data", "end", "root", "truncate", "missing", "unselected"} {
		t.Run(damage, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "wal")
			w := testWAL(t, dir, false)
			writeFrame(t, w, journalOp{key: []byte("k"), value: []byte("val")})
			path, end := w.path(w.last), w.end
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			if damage == "root" {
				path = filepath.Join(dir, walRoot)
			}
			f, err := os.OpenFile(path, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			switch damage {
			case "data":
				_, err = f.WriteAt([]byte("x"), end-1)
			case "truncate":
				err = f.Truncate(end - 1)
			case "end", "root":
				_, err = f.WriteAt([]byte{255}, 0)
			case "missing":
				err = os.Remove(path)
			case "unselected":
				_, err = f.WriteAt([]byte("unselected suffix"), end)
			}
			if err := errors.Join(err, f.Close()); err != nil {
				t.Fatal(err)
			}
			reopened, err := openWAL(t.Context(), dir, true)
			if err == nil {
				defer reopened.Close()
			}
			if damage != "unselected" {
				if err == nil {
					t.Fatal("accepted damaged journal")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			got, err := reopened.Get([]byte("k"))
			if err != nil || string(got) != "val" {
				t.Fatalf("selected row %q %v", got, err)
			}
			if st, err := os.Stat(path); err != nil || st.Size() != end {
				t.Fatalf("unselected tail remains: %v %v", st, err)
			}
		})
	}
}

func TestJournalFailedWriterStaysStopped(t *testing.T) {
	w := testWAL(t, filepath.Join(t.TempDir(), "wal"), false)
	writeFrame(t, w, journalOp{key: []byte("k"), value: []byte("val")})
	if err := w.active.Close(); err != nil {
		t.Fatal(err)
	}
	frame := make([]byte, frameHeader)
	if err := addJournalOps(&frame, []journalOp{{key: []byte("k"), value: []byte("replacement")}}, maxFrameBytes); err != nil {
		t.Fatal(err)
	}
	first := w.commit(frame)
	if first == nil || w.commit(frame) != first {
		t.Fatalf("writer did not retain its first failure: %v", first)
	}
	w.active = nil
}

func TestAsyncApplyNeverPersistsRAMAsRecoveryMarker(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var applied atomic.Uint64
	crash := errors.New("persistence worker stopped before save")
	cfg := Config{ID: 1, Dir: filepath.Join(t.TempDir(), "raft"), InitialVoters: []uint64{1}, Tick: 10 * time.Millisecond,
		Apply:          func(index uint64, cmd []byte) ([]byte, error) { applied.Store(index); return cmd, nil },
		FlushApplied:   func(uint64) error { return crash },
		RecoverApplied: func() (uint64, error) { return 0, nil },
	}
	g, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	if err := g.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	waitForTest(t, ctx, "single voter leadership", g.IsLeader)
	for _, value := range []string{"one", "two", "three"} {
		if _, err := g.Propose(ctx, []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	if got := g.journal.observedApplied.Load(); got != 0 {
		t.Fatalf("RAM watermark entered journal: %d", got)
	}
	if err := g.Close(); !errors.Is(err, crash) {
		t.Fatalf("close failed to report persistence error: %v", err)
	}
	// Discard every volatile effect. Recovery must start at zero and include
	// the acknowledged entries even after subsequent appends folded metadata.
	cfg.RequireExisting = true
	var count atomic.Uint64
	cfg.Apply = func(index uint64, cmd []byte) ([]byte, error) {
		if index != count.Add(1) {
			return nil, fmt.Errorf("skipped application at %d", index)
		}
		if index >= 2 && index <= 4 && string(cmd) != []string{"one", "two", "three"}[index-2] {
			return nil, fmt.Errorf("bad command %q at %d", cmd, index)
		}
		return cmd, nil
	}
	cfg.FlushApplied = func(index uint64) error {
		if index > count.Load() {
			return errors.New("unapplied flush")
		}
		return nil
	}
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	waitForTest(t, ctx, "replay of acknowledged prefix", func() bool { return reopened.Applied() == applied.Load() })
	if count.Load() != 4 || reopened.Err() != nil {
		t.Fatalf("replayed=%d, err=%v", count.Load(), reopened.Err())
	}
}

func TestLocalCheckpointCanBecomeTransferableAtSameIndex(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var state, persisted, captures atomic.Uint64
	cfg := Config{ID: 1, Dir: filepath.Join(t.TempDir(), "raft"), InitialVoters: []uint64{1}, Tick: 10 * time.Millisecond, SnapshotEvery: 2,
		Apply: func(index uint64, cmd []byte) ([]byte, error) { state.Store(index); return cmd, nil },
		FlushApplied: func(index uint64) error {
			if index > state.Load() {
				return errors.New("flushed ahead of apply")
			}
			persisted.Store(index)
			return nil
		},
		RecoverApplied: func() (uint64, error) { return persisted.Load(), nil },
		PinCheckpoint: func(index uint64) (CheckpointPin, error) {
			if persisted.Load() < index {
				return nil, errors.New("pinned ahead of durable state")
			}
			captures.Add(1)
			return checkpointTestPin{write: func(_ context.Context, w io.Writer) error { return binary.Write(w, binary.BigEndian, index) }, close: func() {}}, nil
		},
		PrepareRestore: func(context.Context, uint64, io.Reader, [32]byte) (PreparedRestore, error) {
			return nil, errors.New("unexpected restore")
		},
	}
	g, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	if err := g.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	waitForTest(t, ctx, "leadership", g.IsLeader)
	if _, err := g.Propose(ctx, []byte("cut")); err != nil {
		t.Fatal(err)
	}
	waitForTest(t, ctx, "local checkpoint", g.journal.localCut)
	index := g.Applied()
	if index != persisted.Load() || captures.Load() != 0 {
		t.Fatalf("local checkpoint %d, persisted %d, exports %d", index, persisted.Load(), captures.Load())
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.RequireExisting = true
	persisted.Store(index - 1)
	if bad, err := Open(cfg); err == nil {
		_ = bad.Close()
		t.Fatal("accepted state behind local cut")
	}
	persisted.Store(index)
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if _, err := reopened.storage.Snapshot(); !errors.Is(err, raft.ErrSnapshotTemporarilyUnavailable) {
		t.Fatalf("local metadata escaped as transfer snapshot: %v", err)
	}
	waitForTest(t, ctx, "on-demand transfer", func() bool { return reopened.EnsureCheckpoint(ctx, index) == nil })
	snap, err := reopened.storage.Snapshot()
	if err != nil || snap.GetMetadata().GetIndex() != index || captures.Load() != 1 {
		t.Fatalf("transfer snapshot %v, %v, exports %d", snap, err, captures.Load())
	}
	file, _, err := reopened.OpenCheckpoint(snap.GetData())
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var got uint64
	if err := binary.Read(file, binary.BigEndian, &got); err != nil || got != index {
		t.Fatalf("transfer at index %d, want %d: %v", got, index, err)
	}
}
