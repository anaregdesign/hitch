package messaging

import (
	"bytes"
	"math"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

const MaxTransferEvents = 128

// PrefixDigest binds the ordered, unassigned source events. The head
// fingerprint alone cannot prove an accepted suffix after a lost reply.
func PrefixDigest(events []*cluster.TopicEvent) ([]byte, error) {
	if len(events) == 0 || len(events) > MaxTransferEvents {
		return nil, ErrInvalid
	}
	for _, e := range events {
		if e == nil {
			return nil, ErrInvalid
		}
	}
	if len(events) == 1 {
		return Fingerprint(events[0])
	}
	return Fingerprint(&cluster.MessageQueue{Events: events})
}

// ValidateOffer bounds peer-controlled work before quorum verification.
func (t *Topic) ValidateOffer(partition *cluster.TopicPartition, batches []*cluster.SourcePrefix) error {
	if len(batches) == 0 || len(batches) > MaxTransferKeys {
		return ErrInvalid
	}
	seen := make(map[string]bool, len(batches))
	var count, size int
	for _, b := range batches {
		if b == nil || b.Generation == 0 || b.First > math.MaxUint64-uint64(len(b.Events)) ||
			len(b.Events) == 0 || len(b.Key) == 0 || len(b.Key) > 16384 || seen[string(b.Key)] || !proto.Equal(partition, t.Route(b.Key)) {
			return ErrInvalid
		}
		seen[string(b.Key)] = true
		count += len(b.Events)
		if count > MaxTransferEvents {
			return ErrInvalid
		}
		for _, e := range b.Events {
			if len(e.GetPublication().GetPayload()) > MaxPayload || len(e.GetEventId()) != 32 || len(e.TransactionId) != 32 || e.GetPublication().GetTopicId() != t.ID ||
				!bytes.Equal(e.Publication.Key, b.Key) || e.Offset != 0 || e.AcceptedUnixMillis != 0 || e.CommitTs == 0 {
				return ErrInvalid
			}
		}
		size += proto.Size(&cluster.MessageQueue{Events: b.Events})
		if size > MaxQueueBytes {
			return ErrInvalid
		}
	}
	return nil
}

func confirms(b *cluster.SourcePrefix, p *cluster.PrefixReceipt) bool {
	if p == nil || b == nil || p.Generation != b.Generation || p.First != b.First || p.Count == 0 || uint64(p.Count) > uint64(len(b.Events)) || p.Offset > math.MaxUint64-uint64(p.Count) {
		return false
	}
	digest, err := PrefixDigest(b.Events[:p.Count])
	return err == nil && bytes.Equal(p.Digest, digest)
}

// CheckReceipts binds the entire source retirement to the original offer.
func CheckReceipts(batches []*cluster.SourcePrefix, receipts []*cluster.PrefixReceipt) (uint64, error) {
	if len(receipts) == 0 || len(receipts) > len(batches) {
		return 0, ErrInvalid
	}
	pending := make(map[string]*cluster.SourcePrefix, len(batches))
	for _, b := range batches {
		pending[string(b.Key)] = b
	}
	var total uint64
	for _, p := range receipts {
		if !confirms(pending[string(p.GetKey())], p) {
			return 0, ErrInvalid
		}
		delete(pending, string(p.Key))
		total += uint64(p.Count)
	}
	return total, nil
}

// Transfer runs on a private image after verification. Process every
// replay even at capacity. Only fresh prefixes enter the new interval.
func (t *Topic) Transfer(s *cluster.TopicPartitionState, batches []*cluster.SourcePrefix, forget []*cluster.LaneRef) ([]*cluster.PrefixReceipt, error) {
	if err := t.ValidateOffer(s.Topic, batches); err != nil {
		return nil, err
	}
	table, err := remaining(s, forget)
	if err != nil {
		return nil, err
	}
	var fresh []*cluster.SourcePrefix
	var confirmed []*cluster.PrefixReceipt
	for _, b := range batches {
		if old := match(s, b); old != nil {
			if !confirms(b, old) {
				return nil, ErrInvalid
			}
			if len(forget) > 0 && match(&cluster.TopicPartitionState{Lanes: table.lanes}, b) == nil {
				return nil, ErrFenced
			}
			confirmed = append(confirmed, old)
			continue
		}
		for _, l := range s.Lanes {
			for _, old := range l.Prefixes {
				if bytes.Equal(old.Key, b.Key) && !Past(old, b.Generation, b.First) {
					return nil, ErrFenced
				}
			}
		}
		fresh = append(fresh, b)
	}
	if len(fresh) == 0 {
		return confirmed, nil
	}

	// Charge protected history first, then retain as much replay as fits.
	low := s.Next - uint64(len(s.History))
	first := max(t.ProtectedFloor(s), low) - low
	free := t.RetentionBytes
	for _, e := range s.History[first:] {
		free -= proto.Size(e)
	}
	var added []*cluster.TopicEvent
	lane := table.allocate(s.Next)
	next := s.Next
	for _, b := range fresh {
		if !table.fits(b.Key) {
			break
		}
		start := next
		for _, e := range b.Events {
			if next == math.MaxUint64 {
				break
			}
			row := proto.CloneOf(e)
			row.Offset, row.AcceptedUnixMillis = next, s.NowMillis
			size := proto.Size(row)
			if size > free {
				break
			}
			free -= size
			added = append(added, row)
			next++
		}
		if next == start {
			break
		}
		count := next - start
		hash, err := PrefixDigest(b.Events[:count])
		if err != nil {
			return nil, err
		}
		p := &cluster.PrefixReceipt{Key: b.Key, Generation: b.Generation, First: b.First, Count: uint32(count), Digest: hash, Offset: start}
		lane.Prefixes = append(lane.Prefixes, p)
		table.count++
		table.used += charge(b.Key)
		if count < uint64(len(b.Events)) {
			break
		}
	}
	if len(added) == 0 {
		if len(confirmed) == 0 {
			return nil, ErrFull
		}
		return confirmed, nil
	}
	if !t.RetainUntilAck {
		for first > 0 {
			free -= proto.Size(s.History[first-1])
			if free < 0 {
				break
			}
			first--
		}
		s.History = s.History[first:]
	}
	s.Lanes = append(table.lanes, lane)
	s.Next, s.ReclaimedAt = next, table.watermark
	s.History = append(s.History, added...)
	if t.RetainUntilAck {
		t.Trim(s)
	}
	return append(confirmed, lane.Prefixes...), nil
}
