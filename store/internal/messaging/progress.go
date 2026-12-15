package messaging

import (
	"bytes"
	"crypto/sha256"
	"math"
	"math/bits"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

const (
	MaxTransferKeys  = 32
	MaxLanes         = 16
	MaxReceipts      = 128
	MaxProducerBytes = 48 << 10
	laneBytes        = 32
)

func charge(key []byte) int { return len(key) + 96 }

// Past is meaningful only for a quorum-confirmed, nonempty queue.
func Past(p *cluster.PrefixReceipt, generation, first uint64) bool {
	return generation > p.Generation || generation == p.Generation && first >= p.First && first-p.First >= uint64(p.Count)
}

func laneEnd(l *cluster.ProducerLane) uint64 {
	p := l.Prefixes[len(l.Prefixes)-1]
	return p.Offset + uint64(p.Count)
}

func ValidateProgress(s *cluster.TopicPartitionState) error {
	if len(s.Lanes) > MaxLanes {
		return ErrInvalid
	}
	var mask uint16
	var end, watermark uint64
	var used, count int
	latest := make(map[string]*cluster.PrefixReceipt)
	for _, l := range s.Lanes {
		if l == nil || l.Slot >= MaxLanes || mask&(1<<l.Slot) != 0 || len(l.Prefixes) == 0 || len(l.Prefixes) > MaxTransferKeys || l.Sequence < end {
			return ErrInvalid
		}
		mask |= 1 << l.Slot
		// Each gap consists of whole collected intervals.
		if l.Sequence > end {
			watermark = l.Sequence
			end = l.Sequence
		}
		used += laneBytes
		count += len(l.Prefixes)
		for _, p := range l.Prefixes {
			if p == nil || len(p.Key) == 0 || len(p.Key) > 16384 || p.Generation == 0 ||
				p.Count == 0 || p.Count > MaxTransferEvents || p.First > math.MaxUint64-uint64(p.Count) ||
				len(p.Digest) != sha256.Size || p.Offset != end || end > math.MaxUint64-uint64(p.Count) {
				return ErrInvalid
			}
			if old := latest[string(p.Key)]; old != nil && (old.Offset >= l.Sequence || !Past(old, p.Generation, p.First)) {
				return ErrInvalid
			}
			latest[string(p.Key)] = p
			used += charge(p.Key)
			end += uint64(p.Count)
		}
		if end-l.Sequence > MaxTransferEvents || used > MaxProducerBytes || count > MaxReceipts {
			return ErrInvalid
		}
	}
	if end != s.Next || watermark != s.ReclaimedAt || proto.Size(&cluster.TopicPartitionState{Lanes: s.Lanes}) > MaxProducerBytes {
		return ErrInvalid
	}
	return nil
}

func match(s *cluster.TopicPartitionState, b *cluster.SourcePrefix) *cluster.PrefixReceipt {
	for _, l := range s.Lanes {
		for _, p := range l.Prefixes {
			if p.Generation == b.Generation && p.First == b.First && bytes.Equal(p.Key, b.Key) {
				return p
			}
		}
	}
	return nil
}

// A receipt present at sample time can disappear without advancing the
// collection watermark beyond the sampled tail. Check both observations.
func Recheck(sample, now *cluster.TopicPartitionState, batches []*cluster.SourcePrefix) bool {
	if now.Next < sample.Next || now.ReclaimedAt > sample.Next {
		return false
	}
	for _, b := range batches {
		if old := match(sample, b); old != nil && !proto.Equal(old, match(now, b)) {
			return false
		}
	}
	return true
}

type laneTable struct {
	lanes       []*cluster.ProducerLane
	mask        uint16
	used, count int
	watermark   uint64
}

func (t laneTable) fits(key []byte) bool {
	return t.mask != math.MaxUint16 && t.count < MaxReceipts && t.used+laneBytes+charge(key) <= MaxProducerBytes
}

func (t laneTable) allocate(next uint64) *cluster.ProducerLane {
	return &cluster.ProducerLane{Slot: uint32(bits.TrailingZeros16(^t.mask)), Sequence: next}
}

// Removals form an ordered subsequence. Require exact identity at apply.
func remaining(s *cluster.TopicPartitionState, forget []*cluster.LaneRef) (laneTable, error) {
	t := laneTable{watermark: s.ReclaimedAt, lanes: make([]*cluster.ProducerLane, 0, len(s.Lanes)+1)}
	for _, l := range s.Lanes {
		if len(forget) > 0 && forget[0] != nil && l.Slot == forget[0].Slot && l.Sequence == forget[0].Sequence {
			t.watermark = max(t.watermark, laneEnd(l))
			forget = forget[1:]
			continue
		}
		t.lanes = append(t.lanes, l)
		t.mask |= 1 << l.Slot
		t.used += laneBytes
		t.count += len(l.Prefixes)
		for _, p := range l.Prefixes {
			t.used += charge(p.Key)
		}
	}
	if len(forget) != 0 {
		return laneTable{}, ErrFenced
	}
	return t, nil
}

// Collectible requires an authoritative position for every member. A
// missing owner never proves that a queue is empty.
func Collectible(s *cluster.TopicPartitionState, proofs map[string]*cluster.SourceProof) []*cluster.LaneRef {
	var refs []*cluster.LaneRef
lanes:
	for _, l := range s.Lanes {
		for _, p := range l.Prefixes {
			proof := proofs[string(p.Key)]
			if !proof.GetOwned() || !(proof.Generation == 0 && proof.First == 0 || Past(p, proof.Generation, proof.First)) {
				continue lanes
			}
		}
		refs = append(refs, &cluster.LaneRef{Slot: l.Slot, Sequence: l.Sequence})
	}
	return refs
}

// Avoid contacting another owner if the offer can already progress.
func NeedsSpace(s *cluster.TopicPartitionState, batches []*cluster.SourcePrefix, forget []*cluster.LaneRef) bool {
	t, err := remaining(s, forget)
	if err != nil {
		return true
	}
	for _, b := range batches {
		if match(s, b) != nil {
			return false
		}
	}
	return !t.fits(batches[0].Key)
}

// ApplyProgress expands the single new interval under the revision CAS.
// On ACK or trim the prior table may intentionally be unloaded.
func ApplyProgress(prior, delta *cluster.TopicPartitionState, forget []*cluster.LaneRef) error {
	if delta.Next == prior.Next {
		if len(delta.Lanes) != 0 || len(forget) != 0 || delta.ReclaimedAt != prior.ReclaimedAt {
			return ErrInvalid
		}
		delta.Lanes = prior.Lanes
		return nil
	}
	if delta.Next < prior.Next || len(delta.Lanes) != 1 || delta.Lanes[0] == nil || delta.Lanes[0].Sequence != prior.Next {
		return ErrInvalid
	}
	t, err := remaining(prior, forget)
	if err != nil {
		return err
	}
	if t.watermark != delta.ReclaimedAt {
		return ErrInvalid
	}
	lane := delta.Lanes[0]
	for _, p := range lane.Prefixes {
		if p == nil {
			return ErrInvalid
		}
		for _, l := range prior.Lanes {
			for _, old := range l.Prefixes {
				if bytes.Equal(old.Key, p.Key) && !Past(old, p.Generation, p.First) {
					return ErrFenced
				}
			}
		}
	}
	delta.Lanes = append(t.lanes, lane)
	return ValidateProgress(delta)
}
