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
	childSink := &seedSink{remaining: uint64(childLimit)}
	if _, err := right.encode(ctx, childSink); err != nil {
		left.snapshot.Close()
		return 0, 0, err
	}
	parentSink := &seedSink{remaining: MaxSplitSeedBytes}
	if _, err := left.encode(ctx, parentSink); err != nil {
		return 0, 0, err
	}
	return MaxSplitSeedBytes - parentSink.remaining, uint64(childLimit) - childSink.remaining, nil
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
	if err := m.checkActiveTarget(target); err != nil {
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
	left, err := m.persistedSnapshot()
	if err != nil {
		return nil, nil, err
	}
	right, err := m.persistedSnapshot()
	if err != nil {
		left.Close()
		return nil, nil, err
	}
	state := splitState(m.state, 0)
	parent := &splitSeed{snapshot: left, state: state, route: &cluster.ShardRoute{
		Target: parentTarget, Range: &cluster.PhysicalKeyRange{Start: bytes.Clone(m.bounds.Start), End: bytes.Clone(boundary)},
	}}
	child := &splitSeed{snapshot: right, state: state, route: &cluster.ShardRoute{
		Target: childTarget, Range: &cluster.PhysicalKeyRange{Start: bytes.Clone(boundary), End: bytes.Clone(m.bounds.End)},
	}}
	return parent, child, nil
}

// EstimateRangeBytes scans up to cutoff+1 bytes of live MVCC and terminal
// receipt records within m's active range so automatic size hysteresis checks
// stay bounded even on large shards.
func (m *Machine) EstimateRangeBytes(ctx context.Context, target *cluster.ShardTarget, cutoff uint64) (uint64, error) {
	m.mu.Lock()
	if err := ctx.Err(); err != nil {
		m.mu.Unlock()
		return 0, err
	}
	if m.db == nil {
		m.mu.Unlock()
		return 0, tarp.ErrClosed
	}
	if err := m.checkActiveTarget(target); err != nil {
		m.mu.Unlock()
		return 0, err
	}
	bounds := proto.CloneOf(m.bounds)
	snapshot, err := m.persistedSnapshot()
	m.mu.Unlock()
	if err != nil {
		return 0, err
	}
	defer snapshot.Close()

	var total uint64
	for _, family := range mergeExportFamilies {
		lower, upper := familyBounds(family, bounds)
		for entry, err := range snapshot.ScanRange(ctx, lower, upper) {
			if err != nil {
				return 0, err
			}
			entrySize := uint64(len(entry.Key)) + uint64(len(entry.Value))
			if math.MaxUint64-total < entrySize {
				total = math.MaxUint64
			} else {
				total += entrySize
			}
			if cutoff > 0 && total > cutoff {
				return total, nil
			}
		}
	}
	return total, ctx.Err()
}
