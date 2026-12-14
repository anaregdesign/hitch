package node

import (
	"context"
	"math"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/consensus"
)

// The lower half of a bucket belongs exclusively to Catalog. The upper
// half has 2048 Store lanes. The configured clock bound must hold across
// processes and restarts. See docs/design/concurrent-pipeline.md.
const (
	bucketMicros      uint64 = 64
	bucketWidth       uint64 = 1 << 18
	storeOffset              = bucketWidth / 2
	lastTimeBucket           = math.MaxUint64/bucketWidth - 1
	maxLookahead             = 50_000 / bucketMicros
	maxCatalogBuckets        = 512
)

type boundedTime struct {
	local   atomic.Uint64 // last 1PC bucket, shared across data leaders
	granted atomic.Uint64
	// Serialize Catalog grants and cuts. Never taken on the data path
	// or by a Raft callback. Retain the high end even on an uncertain write.
	mu                sync.Mutex
	term, next, upper uint64
}

func (n *Node) peerPolicy(policy string) string {
	if d := n.cfg.ClockUncertaintyMicros; d != 0 {
		return policy + ".clock." + strconv.FormatUint(d, 10)
	}
	return policy
}

func timeBucket(now int64, bound, floor, previous uint64) (uint64, error) {
	if now <= 0 || bound == 0 || bound > 5000 {
		return 0, rpcError(connect.CodeUnavailable, "bounded clock unavailable")
	}
	upper := (uint64(now) + bound) / bucketMicros
	high := max(upper, floor/bucketWidth, previous)
	if high >= lastTimeBucket || high-upper > maxLookahead {
		return 0, connect.NewError(connect.CodeResourceExhausted, catalog.ErrExhausted)
	}
	return high + 1, nil
}

// Waiting before submission also orders lost replies, delayed proposals
// and reuse of a Store identity. No future bucket escapes on cancellation.
func (n *Node) waitBucket(ctx context.Context, b uint64) error {
	target := int64(b*bucketMicros + n.cfg.ClockUncertaintyMicros)
	for {
		if err := ctx.Err(); err != nil {
			return proposalError(err)
		}
		if n.ctx.Err() != nil {
			return proposalError(consensus.ErrClosed)
		}
		now := time.Now().UnixMicro()
		if now >= target {
			return nil
		}
		if now <= 0 || target-now > 100000 {
			return rpcError(connect.CodeUnavailable, "clock moved outside allocation horizon")
		}
		if target-now <= 100 {
			runtime.Gosched()
			continue
		}
		timer := time.NewTimer(time.Duration(target-now) * time.Microsecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		case <-n.ctx.Done():
			timer.Stop()
		}
	}
}

func (n *Node) localTimeRange(ctx context.Context, count uint32, floor uint64) (uint64, error) {
	if count == 0 || count > maxOnePhaseBatch || n.cfg.StoreID == 0 || n.cfg.StoreID > storeOffset/maxOnePhaseBatch {
		return 0, rpcError(connect.CodeInvalidArgument, "invalid 1PC time lane")
	}
	clock := &n.timestamps.clock
	for {
		if err := ctx.Err(); err != nil {
			return 0, proposalError(err)
		}
		prev := clock.local.Load()
		b, err := timeBucket(time.Now().UnixMicro(), n.cfg.ClockUncertaintyMicros, floor, prev)
		if err != nil {
			return 0, err
		}
		if !clock.local.CompareAndSwap(prev, b) {
			continue
		}
		if err := n.waitBucket(ctx, b); err != nil {
			return 0, err
		}
		clock.granted.Add(uint64(count))
		return b*bucketWidth + storeOffset + (n.cfg.StoreID-1)*maxOnePhaseBatch, nil
	}
}

func (n *Node) catalogTimeRange(ctx context.Context, current *raftReplica, count, floor uint64) (uint64, error) {
	term, err := n.confirmCatalogLeaderTerm(ctx, current, count)
	if err != nil {
		return 0, err
	}
	c := &n.timestamps.clock
	c.mu.Lock()
	b, err := n.takeBucketLocked(ctx, current, term, floor, false)
	c.mu.Unlock()
	if err != nil {
		return 0, err
	}
	if err := n.waitBucket(ctx, b); err != nil {
		return 0, err
	}
	if !current.raft.StillLeader(term) {
		return 0, proposalError(consensus.ErrNotLeader)
	}
	return b * bucketWidth, nil
}

// Grant a complete span using one quorum update of its inclusive raw high
// watermark. A cut burns that span and takes an aligned bucket of its own,
// leaving the immediately following offset for the replicated pin command.
func (n *Node) takeBucketLocked(ctx context.Context, current *raftReplica, term, floor uint64, cut bool) (uint64, error) {
	c := &n.timestamps.clock
	if term < c.term || !current.raft.StillLeader(term) {
		return 0, proposalError(consensus.ErrNotLeader)
	}
	if err := ctx.Err(); err != nil {
		return 0, proposalError(err)
	}
	if cut || c.term != term {
		c.term, c.next = term, c.upper+1
	}
	b, err := timeBucket(time.Now().UnixMicro(), n.cfg.ClockUncertaintyMicros, floor, c.next-1)
	if err != nil {
		return 0, err
	}
	if b > c.upper {
		b, err = timeBucket(time.Now().UnixMicro(), n.cfg.ClockUncertaintyMicros, max(floor, n.catalog.TimestampHighWater()), c.upper)
		if err != nil {
			return 0, err
		}
		span := uint64(min(max(1, n.cfg.CatalogTimestampWindow), maxCatalogBuckets))
		if cut {
			span = 1
		}
		end := min(lastTimeBucket, b+span-1)
		high := end * bucketWidth
		if !cut {
			high += catalog.MaxTimestampWindow - 1
		}
		// Burn before I/O. A timed out proposal might still commit.
		c.upper, c.next = end, end+1
		got, err := n.proposeTimestamp(ctx, current, term, 1, high-1)
		if err != nil {
			return 0, err
		}
		if got != high {
			return 0, proposalError(consensus.ErrNotLeader)
		}
	}
	c.next = b + 1
	return b, nil
}

func (n *Node) proposeTimeCut(ctx context.Context, current *raftReplica, term uint64, command []byte) ([]byte, error) {
	c := &n.timestamps.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	b, err := n.takeBucketLocked(ctx, current, term, 0, true)
	if err != nil {
		return nil, err
	}
	if err = n.waitBucket(ctx, b); err != nil {
		return nil, err
	}
	result, err := current.raft.ProposeIfTerm(ctx, term, command)
	if err != nil {
		return nil, proposalError(err)
	}
	return result, nil
}
