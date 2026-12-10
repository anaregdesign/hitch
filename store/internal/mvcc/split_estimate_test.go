package mvcc

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"path/filepath"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

func TestSplitEstimateUsesSeedEncodingWithoutFencing(t *testing.T) {
	parent := openTestMachine(t, filepath.Join(t.TempDir(), "parent"))
	t.Cleanup(func() { requireNoError(t, parent.Close()) })
	boundaryKey := []byte{'m', 0}
	boundary := PhysicalPosition("default", boundaryKey)
	applyTestPut(t, parent, 1, "default", []byte{'a'}, bytes.Repeat([]byte{1}, 128), 1)
	applyTestPut(t, parent, 2, "default", boundaryKey, bytes.Repeat([]byte{2}, 4096), 3)
	source := parent.Route()
	parentBytes, upperBound, err := parent.EstimateSplitSeedBytes(t.Context(), source.Target, boundary, MaxSplitSeedBytes)
	requireNoError(t, err)
	if parentBytes == 0 || parentBytes >= upperBound || parent.Applied() != 2 || !proto.Equal(source, parent.Route()) {
		t.Fatalf("read-only sizing returned parent=%d child=%d or fenced serving state", parentBytes, upperBound)
	}
	if _, _, err := parent.EstimateSplitSeedBytes(t.Context(), source.Target, boundary, 4096); !errors.Is(err, ErrSplitSeedTooLarge) {
		t.Fatalf("encoded growth over the seed cap returned %v", err)
	}
	if _, _, err := parent.EstimateSplitSeedBytes(t.Context(), source.Target, PhysicalPosition("0", nil), MaxSplitSeedBytes); !errors.Is(err, ErrInvalid) {
		t.Fatalf("accepted the first physical domain position: %v", err)
	}
	if _, _, err := parent.EstimateSplitSeedBytes(t.Context(), source.Target, PhysicalPosition("default", nil), MaxSplitSeedBytes); err != nil {
		t.Fatalf("rejected interior bare Keyspace boundary: %v", err)
	}
	child := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 7, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: source.Target.ClusterIncarnation},
		Range:  &cluster.PhysicalKeyRange{Start: boundary, End: source.Range.End},
	}
	work, err := splitWork(&cluster.TopologyStep{
		Id: topologyID(parent, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT), Source: source,
		Assignment: &cluster.TopologyStep_Child{Child: child},
	})
	requireNoError(t, err)
	raw, err := deterministic.Marshal(work)
	requireNoError(t, err)
	plan, _, err := parent.pinSplitPlan(t.Context(), work, sha256.Sum256(raw))
	requireNoError(t, err)
	if plan == nil {
		t.Fatal("expected a fresh split plan")
	}
	seed, err := plan.export(t.Context())
	requireNoError(t, err)
	if int(upperBound) != len(seed)+9 { // The estimate reserves a 10-byte rather than one-byte shard ID.
		t.Fatalf("upper bound %d did not use the same encoded rows as the %d-byte seed", upperBound, len(seed))
	}
	if parent.Applied() != 2 || !proto.Equal(source, parent.Route()) {
		t.Fatal("canonical seed comparison changed serving state")
	}
}
