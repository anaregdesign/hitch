package checkpoint

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"testing"
)

func TestDescriptorSupportsMultiGiBPayloads(t *testing.T) {
	const fiveGiB = (5 << 30) + 4096
	sum := sha256.Sum256([]byte("multi-gib-manifest"))
	want := Descriptor{Size: fiveGiB, Sum: sum}
	decoded, err := Decode(want.Encode())
	if err != nil {
		t.Fatalf("Decode(>2GiB descriptor): %v", err)
	}
	if decoded != want {
		t.Fatalf("decoded descriptor = %+v, want %+v", decoded, want)
	}
	oversized := Descriptor{Size: MaxBytes + 1, Sum: sum}
	if _, err := Decode(oversized.Encode()); !errors.Is(err, ErrSize) {
		t.Fatalf("Decode(MaxBytes+1) err = %v, want ErrSize", err)
	}
}

func TestResumeStoreRecoversInterruptedAndCorruptChunkStreams(t *testing.T) {
	dir := t.TempDir()
	store := NewResumeStore(dir, 4)
	defer func() { _ = store.Close() }()

	const chunkSize = 1024
	payload := make([]byte, 4*chunkSize+333)
	for i := range payload {
		payload[i] = byte((i*31 + 7) & 0xff)
	}
	payloadSum := sha256.Sum256(payload)
	totalChunks := uint64(5)
	key := ResumeKey{
		ShardID:           2,
		RangeEpoch:        3,
		MembershipVersion: 1,
		Incarnation:       [16]byte{1, 2, 3, 4},
		TargetReplicaID:   2,
		LastIncludedIndex: 120,
		LastIncludedTerm:  4,
		FormatVersion:     6,
		PayloadSHA256:     payloadSum,
	}

	chunkSlice := func(idx uint64) (offset uint64, data []byte, sum [32]byte) {
		start := idx * chunkSize
		end := min(start+chunkSize, uint64(len(payload)))
		part := payload[start:end]
		return start, part, sha256.Sum256(part)
	}

	// Attempt 1: send chunks 0 and 1, then corrupt chunk 2 and drop stream.
	w1, err := store.Begin(t.Context(), key, uint64(len(payload)), totalChunks, 0, 0, chunkSize)
	if err != nil {
		t.Fatalf("Begin(attempt 1): %v", err)
	}
	for idx := range uint64(2) {
		off, part, sum := chunkSlice(idx)
		if err := w1.AppendChunk(t.Context(), idx, off, sum[:], part); err != nil {
			t.Fatalf("AppendChunk(%d): %v", idx, err)
		}
	}
	off2, part2, sum2 := chunkSlice(2)
	corrupt := bytes.Clone(part2)
	corrupt[0] ^= 0xff
	if err := w1.AppendChunk(t.Context(), 2, off2, sum2[:], corrupt); !errors.Is(err, ErrChunkDigest) {
		t.Fatalf("corrupt chunk 2 err = %v, want ErrChunkDigest", err)
	}
	if _, _, err := w1.Commit(t.Context()); !errors.Is(err, ErrIncompleteStream) {
		t.Fatalf("incomplete Commit err = %v, want ErrIncompleteStream", err)
	}
	if err := w1.Close(); err != nil {
		t.Fatalf("Close(attempt 1): %v", err)
	}

	// Progress must report the exact verified prefix (2 chunks, 2048 bytes).
	gotChunks, gotBytes := store.Progress(key)
	if gotChunks != 2 || gotBytes != 2*chunkSize {
		t.Fatalf("Progress after drop = (%d, %d), want (2, %d)", gotChunks, gotBytes, 2*chunkSize)
	}

	// Wrong resume offset must be rejected without losing verified progress.
	if _, err := store.Begin(t.Context(), key, uint64(len(payload)), totalChunks, 3, 3*chunkSize, chunkSize); !errors.Is(err, ErrResumeOffset) {
		t.Fatalf("Begin(wrong offset) err = %v, want ErrResumeOffset", err)
	}
	gotChunks, gotBytes = store.Progress(key)
	if gotChunks != 2 || gotBytes != 2*chunkSize {
		t.Fatalf("Progress after wrong-offset probe = (%d, %d), want (2, %d)", gotChunks, gotBytes, 2*chunkSize)
	}

	// Attempt 2: resume cleanly at chunk 2 and finish chunks 2, 3, 4.
	w2, err := store.Begin(t.Context(), key, uint64(len(payload)), totalChunks, gotChunks, gotBytes, chunkSize)
	if err != nil {
		t.Fatalf("Begin(resume): %v", err)
	}
	for idx := gotChunks; idx < totalChunks; idx++ {
		off, part, sum := chunkSlice(idx)
		if err := w2.AppendChunk(t.Context(), idx, off, sum[:], part); err != nil {
			t.Fatalf("AppendChunk(resumed %d): %v", idx, err)
		}
	}
	artifact, verifiedChunks, err := w2.Commit(t.Context())
	if err != nil {
		t.Fatalf("Commit(resumed): %v", err)
	}
	defer func() { _ = artifact.Close() }()
	_ = w2.Close()

	if verifiedChunks != totalChunks || artifact.Size != uint64(len(payload)) || artifact.Sum != payloadSum {
		t.Fatalf("committed artifact = (chunks=%d, size=%d, sum=%x), want (%d, %d, %x)",
			verifiedChunks, artifact.Size, artifact.Sum, totalChunks, len(payload), payloadSum)
	}
	file, err := artifact.Open()
	if err != nil {
		t.Fatalf("artifact.Open: %v", err)
	}
	reconstructed, err := io.ReadAll(file)
	_ = file.Close()
	if err != nil || !bytes.Equal(reconstructed, payload) {
		t.Fatalf("reconstructed payload mismatch (len=%d, err=%v)", len(reconstructed), err)
	}
	if c, b := store.Progress(key); c != 0 || b != 0 {
		t.Fatalf("Progress after Commit = (%d, %d), want (0, 0)", c, b)
	}
}

func TestResumeStoreZeroProgressAttemptLeavesNoStagingFile(t *testing.T) {
	dir := t.TempDir()
	store := NewResumeStore(dir, 2)
	defer func() { _ = store.Close() }()

	key := ResumeKey{
		ShardID:           3,
		RangeEpoch:        1,
		MembershipVersion: 1,
		Incarnation:       [16]byte{9},
		TargetReplicaID:   1,
		LastIncludedIndex: 10,
		LastIncludedTerm:  1,
		FormatVersion:     6,
		PayloadSHA256:     sha256.Sum256([]byte("hello")),
	}
	w, err := store.Begin(t.Context(), key, 5, 1, 0, 0, 64)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	badSum := sha256.Sum256([]byte("other"))
	if err := w.AppendChunk(t.Context(), 0, 0, badSum[:], []byte("hello")); !errors.Is(err, ErrChunkDigest) {
		t.Fatalf("AppendChunk bad sum = %v, want ErrChunkDigest", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("expected empty staging dir after zero-progress failure, got %v (err=%v)", entries, err)
	}
}

func TestInstalledManifestScopeAndRetention(t *testing.T) {
	store := NewResumeStore(t.TempDir(), 1)
	defer store.Close()
	payload := bytes.Repeat([]byte{11}, ChunkBytes+23)
	key := ResumeKey{ShardID: 2, RangeEpoch: 1, MembershipVersion: 3, Incarnation: [16]byte{4},
		TargetReplicaID: 7, LastIncludedIndex: 100, LastIncludedTerm: 5, FormatVersion: 8,
		PayloadSHA256: sha256.Sum256(payload)}
	selected := Descriptor{Sum: key.PayloadSHA256, Size: uint64(len(payload))}
	newer := key
	newer.LastIncludedIndex++
	newer.PayloadSHA256 = sha256.Sum256([]byte("new image"))
	first, last := sha256.Sum256(payload[:ChunkBytes]), sha256.Sum256(payload[ChunkBytes:])
	install := func(k ResumeKey) {
		t.Helper()
		w, err := store.Begin(t.Context(), k, selected.Size, 2, 0, 0, ChunkBytes)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AppendChunk(t.Context(), 0, 0, first[:], payload[:ChunkBytes]); err != nil {
			t.Fatal(err)
		}
		if err := w.AppendChunk(t.Context(), 1, ChunkBytes, last[:], payload[ChunkBytes:]); err != nil {
			t.Fatal(err)
		}
		w.RememberBase()
		if len(store.bases) != 0 && store.bases[0].key.ShardID == k.ShardID {
			t.Fatal("uncommitted writer published a base")
		}
		image, _, err := w.Commit(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer image.Close()
		w.RememberBase()
	}
	install(key)
	want := append(first[:], last[:]...)
	got := store.BaseManifest(newer, selected)
	if !bytes.Equal(got, want) {
		t.Fatalf("got manifest %x, want %x", got, want)
	}
	got[0]++
	if !bytes.Equal(store.BaseManifest(newer, selected), want) {
		t.Fatal("returned mutable manifest")
	}
	for _, change := range []func(*ResumeKey){
		func(k *ResumeKey) { k.ShardID++ }, func(k *ResumeKey) { k.RangeEpoch++ },
		func(k *ResumeKey) { k.MembershipVersion++ }, func(k *ResumeKey) { k.Incarnation[0]++ },
		func(k *ResumeKey) { k.TargetReplicaID++ }, func(k *ResumeKey) { k.FormatVersion++ },
		func(k *ResumeKey) { k.LastIncludedIndex-- }, func(k *ResumeKey) { k.LastIncludedTerm-- },
		func(k *ResumeKey) { k.PayloadSHA256 = key.PayloadSHA256 },
	} {
		other := newer
		change(&other)
		if store.BaseManifest(other, selected) != nil {
			t.Fatalf("accepted wrong base for %+v", other)
		}
	}
	replaced := selected
	replaced.Sum[0]++
	if store.BaseManifest(newer, replaced) != nil {
		t.Fatal("advertised superseded image")
	}
	other := key
	other.ShardID++
	install(other)
	if store.BaseManifest(newer, selected) != nil || len(store.bases) != 1 {
		t.Fatal("cache exceeded retention bound")
	}
	newer.ShardID++
	store.ForgetBase(replaced)
	if !bytes.Equal(store.BaseManifest(newer, selected), want) {
		t.Fatal("stale failure evicted the new image")
	}
	store.ForgetBase(selected)
	if store.BaseManifest(newer, selected) != nil {
		t.Fatal("advertised damaged image")
	}
	install(other)
	if err := store.PruneShard(other.ShardID); err != nil || store.BaseManifest(newer, selected) != nil {
		t.Fatalf("prune left a stale manifest, err=%v", err)
	}
}
