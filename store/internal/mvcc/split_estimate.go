package mvcc

import (
	"bytes"
	"context"
	"math"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

func InteriorSplitBoundary(bounds *cluster.PhysicalKeyRange, key []byte) bool {
	return bounds != nil && ValidPhysicalPosition(key) && bytes.Compare(key, MinPhysicalPosition) > 0 &&
		bytes.Compare(key, bounds.Start) > 0 && Contains(bounds, key)
}

// EstimateSplitSeedBytes counts both encoded ranges at the same applied state.
// It neither creates an artifact nor proves a future fence can be applied.
func (m *Machine) EstimateSplitSeedBytes(ctx context.Context, target *cluster.ShardTarget, boundary []byte, childLimit int) (parent, child uint64, err error) {
	left, right, err := m.pinSplitEstimate(ctx, target, boundary, childLimit)
	if err != nil {
		return 0, 0, err
	}
	childSink := &seedSink{remaining: childLimit}
	if _, err := right.encode(ctx, childSink); err != nil {
		left.snapshot.Close()
		return 0, 0, err
	}
	parentSink := &seedSink{remaining: MaxSplitSeedBytes}
	if _, err := left.encode(ctx, parentSink); err != nil {
		return 0, 0, err
	}
	return uint64(MaxSplitSeedBytes - parentSink.remaining), uint64(childLimit - childSink.remaining), nil
}

func (m *Machine) pinSplitEstimate(ctx context.Context, target *cluster.ShardTarget, boundary []byte, childLimit int) (*splitSeed, *splitSeed, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if m.db == nil {
		return nil, nil, tarp.ErrClosed
	}
	if err := checkTarget(target, m.target); err != nil {
		return nil, nil, err
	}
	if !InteriorSplitBoundary(m.bounds, boundary) || target.RangeEpoch == math.MaxUint64 || childLimit <= 0 || childLimit > MaxSplitSeedBytes {
		return nil, nil, ErrInvalid
	}
	parentTarget := proto.CloneOf(target)
	parentTarget.RangeEpoch++
	childTarget := &cluster.ShardTarget{
		// The Catalog has not allocated the child ID; use the largest encoding.
		ShardId: math.MaxUint64, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: bytes.Clone(target.ClusterIncarnation),
	}
	left, err := m.db.Snapshot()
	if err != nil {
		return nil, nil, err
	}
	right, err := m.db.Snapshot()
	if err != nil {
		left.Close()
		return nil, nil, err
	}
	state := splitState(m.state, 0).encode()
	parent := &splitSeed{snapshot: left, state: state, route: &cluster.ShardRoute{
		Target: parentTarget, Range: &cluster.PhysicalKeyRange{Start: bytes.Clone(m.bounds.Start), End: bytes.Clone(boundary)},
	}}
	child := &splitSeed{snapshot: right, state: state, route: &cluster.ShardRoute{
		Target: childTarget, Range: &cluster.PhysicalKeyRange{Start: bytes.Clone(boundary), End: bytes.Clone(m.bounds.End)},
	}}
	return parent, child, nil
}
