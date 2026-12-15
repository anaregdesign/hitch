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

// AppendBatch requires a quorum-verified offer and, when replacing a
// receipt, proof of retirement. The receipt covers exactly the accepted
// prefix. It survives an empty log and a longer offer on the next attempt.
func (t *Topic) AppendBatch(s *cluster.TopicPartitionState, events []*cluster.TopicEvent, retired bool) (uint64, uint32, error) {
	if len(events) == 0 || len(events) > MaxTransferEvents {
		return 0, 0, ErrInvalid
	}
	head := events[0]
	key := head.GetPublication().GetKey()
	if len(key) == 0 || !proto.Equal(s.Topic, t.Route(key)) {
		return 0, 0, ErrInvalid
	}
	for _, e := range events {
		if len(e.GetEventId()) != 32 || len(e.TransactionId) != 32 || e.GetPublication().GetTopicId() != t.ID ||
			!bytes.Equal(e.Publication.Key, key) || e.Offset != 0 || e.AcceptedUnixMillis != 0 || e.CommitTs == 0 {
			return 0, 0, ErrInvalid
		}
	}
	if bytes.Equal(s.PendingEventId, head.EventId) {
		k := s.PendingCount
		if k == 0 || k > uint32(len(events)) || s.Next < uint64(k) || !bytes.Equal(s.PendingKey, key) {
			return 0, 0, ErrInvalid
		}
		hash, err := PrefixDigest(events[:k])
		if err != nil || !bytes.Equal(s.PendingDigest, hash) {
			return 0, 0, ErrInvalid
		}
		return s.Next - uint64(k), k, nil
	}
	if len(s.PendingEventId) > 0 && !retired {
		return 0, 0, ErrFenced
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
	s.PendingEventId, s.PendingKey = head.EventId, key
	s.PendingDigest, s.PendingCount = hash, uint32(len(added))
	s.History = append(s.History, added...)
	s.Next += uint64(len(added))
	if t.RetainUntilAck {
		// After the last protected subscription has been removed only
		// the receipt is needed, including on a lost append reply.
		t.Trim(s)
	}
	return start, s.PendingCount, nil
}
