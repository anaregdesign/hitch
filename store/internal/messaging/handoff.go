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

// AppendBatch accepts an authoritative FIFO head. Each producer keeps
// its original interval across intervening appends and history expiry.
func (t *Topic) AppendBatch(s *cluster.TopicPartitionState, events []*cluster.TopicEvent, generation, ordinal uint64) (uint64, uint32, error) {
	if generation == 0 || ordinal > math.MaxUint64-uint64(len(events)) || len(events) == 0 || len(events) > MaxTransferEvents {
		return 0, 0, ErrInvalid
	}
	key := events[0].GetPublication().GetKey()
	if len(key) == 0 || len(key) > 16384 || !proto.Equal(s.Topic, t.Route(key)) {
		return 0, 0, ErrInvalid
	}
	for _, e := range events {
		if len(e.GetEventId()) != 32 || len(e.TransactionId) != 32 || e.GetPublication().GetTopicId() != t.ID ||
			!bytes.Equal(e.Publication.Key, key) || e.Offset != 0 || e.AcceptedUnixMillis != 0 || e.CommitTs == 0 {
			return 0, 0, ErrInvalid
		}
	}
	if old := producer(s, key); old != nil && old.Generation == generation && old.First == ordinal {
		k := old.Count
		if k == 0 || k > uint32(len(events)) {
			return 0, 0, ErrInvalid
		}
		hash, err := PrefixDigest(events[:k])
		if err != nil || !bytes.Equal(old.Digest, hash) {
			return 0, 0, ErrInvalid
		}
		return old.Offset, k, nil
	}
	progress := &cluster.ProducerProgress{Key: key, Generation: generation, First: ordinal, Offset: s.Next}
	table, err := advance(s.Producers, progress, nil)
	if err != nil {
		return 0, 0, err
	}

	// Charge the mandatory suffix first, then the largest fitting
	// incoming prefix. Only older replay rows can yield to byte pressure.
	low := s.Next - uint64(len(s.History))
	first := max(t.ProtectedFloor(s), low) - low
	free := t.RetentionBytes
	for _, e := range s.History[first:] {
		free -= proto.Size(e)
	}
	start := s.Next
	added := make([]*cluster.TopicEvent, 0, len(events))
	for i, e := range events {
		if math.MaxUint64-start <= uint64(i) {
			break
		}
		row := proto.CloneOf(e)
		row.Offset, row.AcceptedUnixMillis = start+uint64(i), s.NowMillis
		size := proto.Size(row)
		if size > free {
			break
		}
		free -= size
		added = append(added, row)
	}
	if len(added) == 0 {
		return 0, 0, ErrFull
	}
	hash, err := PrefixDigest(events[:len(added)])
	if err != nil {
		return 0, 0, err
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
	progress.Digest, progress.Count = hash, uint32(len(added))
	s.Producers = table
	s.History = append(s.History, added...)
	s.Next += uint64(len(added))
	if t.RetainUntilAck {
		// After the last protected subscription has been removed only
		// the receipt is needed, including on a lost append reply.
		t.Trim(s)
	}
	return start, progress.Count, nil
}
