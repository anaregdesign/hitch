package messaging

import (
	"bytes"
	"crypto/sha256"
	"math"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

const (
	MaxProducers     = 128
	MaxProducerBytes = 48 << 10
)

// Charge the maximum wire overhead once. Advancing a live producer never
// needs more space, even when all of its counters gain a varint byte.
func charge(key []byte) int { return len(key) + 96 }

func producer(s *cluster.TopicPartitionState, key []byte) *cluster.ProducerProgress {
	for _, p := range s.Producers {
		if bytes.Equal(p.Key, key) {
			return p
		}
	}
	return nil
}

// Past reports whether an authoritative, nonempty FIFO starts beyond p.
// A zero generation is only meaningful in an explicit empty-queue proof.
func Past(p *cluster.ProducerProgress, generation, first uint64) bool {
	return generation > p.Generation ||
		generation == p.Generation && first >= p.First && first-p.First >= uint64(p.Count)
}

func ValidateProgress(s *cluster.TopicPartitionState) error {
	if len(s.Producers) > MaxProducers || s.ReclaimedAt > s.Next {
		return ErrInvalid
	}
	seen := make(map[string]bool, len(s.Producers))
	var end uint64
	var used int
	for _, p := range s.Producers {
		if p == nil || len(p.Key) == 0 || len(p.Key) > 16384 || seen[string(p.Key)] ||
			p.Generation == 0 || p.Count == 0 || p.Count > MaxTransferEvents ||
			p.First > math.MaxUint64-uint64(p.Count) || len(p.Digest) != sha256.Size ||
			p.Offset < end || p.Offset > s.Next || uint64(p.Count) > s.Next-p.Offset {
			return ErrInvalid
		}
		used += charge(p.Key)
		if used > MaxProducerBytes || proto.Size(p)+4 > charge(p.Key) {
			return ErrInvalid
		}
		seen[string(p.Key)] = true
		end = p.Offset + uint64(p.Count)
	}
	// The newest record can only be evicted by another append.
	if end != s.Next {
		return ErrInvalid
	}
	return nil
}

// PlanReclaim runs outside writer admission. Ask for proof only if a new
// producer cannot fit. Missing or failed lookups leave the record intact.
func PlanReclaim(s *cluster.TopicPartitionState, key []byte, retired func(*cluster.ProducerProgress) bool) ([]*cluster.ProducerProgress, error) {
	if producer(s, key) != nil {
		return nil, nil
	}
	used := charge(key)
	for _, p := range s.Producers {
		used += charge(p.Key)
	}
	var victims []*cluster.ProducerProgress
	fits := func() bool { return len(s.Producers)-len(victims) < MaxProducers && used <= MaxProducerBytes }
	for _, p := range s.Producers {
		if fits() {
			break
		}
		if retired(p) {
			victims = append(victims, p)
			used -= charge(p.Key)
		}
	}
	if !fits() {
		return nil, ErrFull
	}
	return victims, nil
}

// Reclaim applies verified removals to the private proposal image. The
// caller can only publish it together with a fresh append. Recheck exact
// victims because another append can advance them during verification.
func Reclaim(s *cluster.TopicPartitionState, key []byte, victims []*cluster.ProducerProgress) ([][]byte, error) {
	if len(victims) == 0 || producer(s, key) != nil {
		return nil, nil
	}
	keys := make([][]byte, 0, len(victims))
	kept := make([]*cluster.ProducerProgress, 0, len(s.Producers))
	for _, p := range s.Producers {
		if len(keys) < len(victims) && proto.Equal(p, victims[len(keys)]) {
			keys = append(keys, p.Key)
		} else {
			kept = append(kept, p)
		}
	}
	if len(keys) != len(victims) {
		return nil, ErrFenced
	}
	s.Producers = kept
	return keys, nil
}

// advance builds a new table without mutating the preimage. Evictions are
// in offset order, refer to distinct existing keys and cannot include p.
func advance(prior []*cluster.ProducerProgress, p *cluster.ProducerProgress, forget [][]byte) ([]*cluster.ProducerProgress, error) {
	used := charge(p.Key)
	out := make([]*cluster.ProducerProgress, 0, len(prior)+1)
	collecting := len(forget) != 0
	for _, old := range prior {
		switch {
		case bytes.Equal(old.Key, p.Key):
			if collecting || !Past(old, p.Generation, p.First) {
				return nil, ErrFenced
			}
		case len(forget) != 0 && bytes.Equal(old.Key, forget[0]):
			forget = forget[1:]
		default:
			used += charge(old.Key)
			out = append(out, old)
		}
	}
	if len(forget) != 0 {
		return nil, ErrInvalid
	}
	if len(out) >= MaxProducers || used > MaxProducerBytes {
		return nil, ErrFull
	}
	return append(out, p), nil
}

// ApplyProgress expands a replicated delta under the exact revision CAS.
// For a position-only update the caller may leave the prior row unloaded.
func ApplyProgress(prior, delta *cluster.TopicPartitionState, forget [][]byte) error {
	if delta.Next == prior.Next {
		if len(delta.Producers) != 0 || len(forget) != 0 || delta.ReclaimedAt != prior.ReclaimedAt {
			return ErrInvalid
		}
		delta.Producers = prior.Producers
		return nil
	}
	if delta.Next < prior.Next || len(delta.Producers) != 1 {
		return ErrInvalid
	}
	fence := prior.ReclaimedAt
	if len(forget) != 0 {
		fence = delta.Next
	}
	p := delta.Producers[0]
	if p == nil || p.Offset != prior.Next || uint64(p.Count) != delta.Next-prior.Next || delta.ReclaimedAt != fence {
		return ErrInvalid
	}
	next, err := advance(prior.Producers, p, forget)
	if err != nil {
		return err
	}
	delta.Producers = next
	return ValidateProgress(delta)
}
