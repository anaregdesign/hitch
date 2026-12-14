package node

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"google.golang.org/protobuf/proto"
)

func TestSnapshotReferenceValidation(t *testing.T) {
	header := bytes.Repeat([]byte{17}, snapshotChunk)
	tail := []byte("unchanged suffix")
	first, last := sha256.Sum256(header), sha256.Sum256(tail)
	whole := sha256.Sum256(append(header, tail...))
	dir := t.TempDir()
	file, err := os.CreateTemp(dir, "base")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err := file.WriteAt(tail, snapshotChunk); err != nil {
		t.Fatal(err)
	}
	size := uint64(snapshotChunk + len(tail))
	base := &snapshotBaseReader{file: file, base: checkpoint.Descriptor{Size: size, Sum: whole}, manifest: append(first[:], last[:]...)}
	ref := &cluster.SnapshotChunk{ChunkIndex: 1, OffsetBytes: snapshotChunk, ChunkSha256: last[:], Kind: cluster.SnapshotChunkKind_SNAPSHOT_CHUNK_KIND_REFERENCE}
	for _, change := range []func(*cluster.SnapshotChunk){
		func(c *cluster.SnapshotChunk) { c.ChunkIndex = 0; c.OffsetBytes = 0; c.ChunkSha256 = first[:] },
		func(c *cluster.SnapshotChunk) { c.ChunkIndex = ^uint64(0) },
		func(c *cluster.SnapshotChunk) { c.OffsetBytes++ }, func(c *cluster.SnapshotChunk) { c.Data = tail },
		func(c *cluster.SnapshotChunk) { c.ChunkSha256[0]++ },
	} {
		other := proto.CloneOf(ref)
		change(other)
		if _, err := base.read(other, size); !errors.Is(err, checkpoint.ErrChunkFrame) {
			t.Fatalf("accepted malformed reference %+v, err=%v", other, err)
		}
	}
	if _, err := (*snapshotBaseReader)(nil).read(ref, size); !errors.Is(err, checkpoint.ErrChunkFrame) {
		t.Fatal("allowed missing base")
	}
	if _, err := base.read(ref, size+1); !errors.Is(err, checkpoint.ErrChunkFrame) {
		t.Fatal("allowed length mismatch")
	}
	data, err := base.read(ref, size)
	if err != nil || !bytes.Equal(data, tail) {
		t.Fatalf("valid reference: %q, %v", data, err)
	}

	// The advertised digest remains unchanged as the backing file is damaged.
	if _, err := file.WriteAt([]byte{0}, snapshotChunk); err != nil {
		t.Fatal(err)
	}
	data, err = base.read(ref, size)
	if err != nil {
		t.Fatal(err)
	}
	store := checkpoint.NewResumeStore(dir, 1)
	defer store.Close()
	w, err := store.Begin(t.Context(), checkpoint.ResumeKey{PayloadSHA256: whole}, size, 2, 0, 0, snapshotChunk)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.AppendChunk(t.Context(), 0, 0, first[:], header); err != nil {
		t.Fatal(err)
	}
	if err := w.AppendChunk(t.Context(), ref.ChunkIndex, ref.OffsetBytes, ref.ChunkSha256, data); !errors.Is(err, checkpoint.ErrChunkDigest) {
		t.Fatalf("damaged base became a verified target chunk: %v", err)
	}
	if image, _, err := w.Commit(t.Context()); image != nil || !errors.Is(err, checkpoint.ErrIncompleteStream) {
		t.Fatalf("selected damaged image: %v", err)
	}
}
