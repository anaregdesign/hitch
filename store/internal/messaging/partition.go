package messaging

import (
	"bytes"
	"crypto/rand"
	"math"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

const AssignmentMillis = 30_000

// OpenPartition returns a private copy. A failed transition is discarded,
// and only the resulting deterministic bytes are proposed to Raft.
func (t *Topic) OpenPartition(topic *cluster.TopicPartition, raw []byte, now int64) (*cluster.TopicPartitionState, error) {
	s, _, err := t.OpenForUpdate(topic, raw, now)
	return s, err
}

// OpenForUpdate also reports whether expiry itself needs to be persisted.
func (t *Topic) OpenForUpdate(topic *cluster.TopicPartition, raw []byte, now int64) (*cluster.TopicPartitionState, bool, error) {
	if t == nil || t.Keyspace != topic.GetKeyspace() || topic.GetTopicId() != t.ID || topic.GetPartition() >= t.Partitions || now <= 0 || now > math.MaxInt64-AssignmentMillis {
		return nil, false, ErrInvalid
	}
	s := &cluster.TopicPartitionState{Topic: topic, PolicyDigest: bytes.Clone(t.policyDigest)}
	if len(raw) > 0 {
		if proto.Unmarshal(raw, s) != nil || !proto.Equal(s.Topic, topic) || !bytes.Equal(s.PolicyDigest, t.policyDigest) || uint64(len(s.History)) > s.Next {
			return nil, false, ErrInvalid
		}
	}
	size := len(s.History)
	s.NowMillis = max(s.NowMillis, now)
	if t.RetainUntilAck {
		if t.ackFloor(s) != s.Next-uint64(size) {
			return nil, false, ErrInvalid
		}
		return s, false, nil
	}
	for len(s.History) > 0 && s.History[0].AcceptedUnixMillis <= s.NowMillis-t.RetentionMillis {
		s.History = s.History[1:]
	}
	return s, size != len(s.History), nil
}

// Append requires the current source head, verified AFTER reading this
// append position and receipt. The caller checks both again on a fresh
// revision after source verification. Only confirmed retirement permits
// receipt replacement. The final CAS also protects concurrent Group state.
func (t *Topic) Append(s *cluster.TopicPartitionState, e *cluster.TopicEvent, retired bool) (uint64, error) {
	if len(e.GetEventId()) != 32 || len(e.GetTransactionId()) != 32 || e.GetPublication().GetTopicId() != t.ID || len(e.GetPublication().GetKey()) == 0 || e.Offset != 0 || e.AcceptedUnixMillis != 0 || e.CommitTs == 0 || !proto.Equal(s.Topic, t.Route(e.Publication.Key)) {
		return 0, ErrInvalid
	}
	digest, err := Fingerprint(e)
	if err != nil {
		return 0, err
	}
	if bytes.Equal(s.PendingEventId, e.EventId) {
		if !bytes.Equal(s.PendingDigest, digest) || s.Next == 0 {
			return 0, ErrInvalid
		}
		return s.Next - 1, nil
	}
	if len(s.PendingEventId) > 0 && !retired {
		return 0, ErrFenced
	}
	if s.Next == math.MaxUint64 {
		return 0, ErrFull
	}
	event := proto.CloneOf(e)
	event.Offset = s.Next
	event.AcceptedUnixMillis = s.NowMillis
	size := proto.Size(event)
	if size > t.RetentionBytes {
		return 0, ErrFull
	}
	first := len(s.History)
	for first > 0 {
		size += proto.Size(s.History[first-1])
		if size > t.RetentionBytes {
			if t.RetainUntilAck {
				// Leave the source head and the previous receipt intact.
				return 0, ErrFull
			}
			break
		}
		first--
	}
	s.PendingEventId, s.PendingDigest, s.PendingKey = event.EventId, digest, event.Publication.Key
	s.History = append(s.History[first:], event)
	s.Next++
	return event.Offset, nil
}

func FindGroup(s *cluster.TopicPartitionState, group string) *cluster.GroupPosition {
	for _, g := range s.Groups {
		if g.Group == group {
			return g
		}
	}
	return nil
}

func (t *Topic) Subscribe(s *cluster.TopicPartitionState, in *cluster.SubscribeRequest, principal string) (*cluster.SubscribeResponse, error) {
	if !valid(in.Consumer) || in.MaxEvents == 0 || in.MaxEvents > 128 || in.MaxBytes == 0 || in.MaxBytes > 4<<20 {
		return nil, ErrInvalid
	}
	low := s.Next - uint64(len(s.History))
	g := FindGroup(s, in.Group)
	if g == nil {
		if t.RetainUntilAck && in.GetStartOffset() != 0 {
			return nil, ErrInvalid
		}
		next := low
		if in.StartOffset != nil {
			next = *in.StartOffset
		}
		if next < low {
			return &cluster.SubscribeResponse{OldestOffset: low, NextOffset: next, EndOffset: s.Next, OffsetExpired: true}, nil
		}
		if next > s.Next {
			return nil, ErrInvalid
		}
		g = &cluster.GroupPosition{Group: in.Group, Next: next}
		s.Groups = append(s.Groups, g)
	} else if in.StartOffset != nil && g.Next != *in.StartOffset {
		return nil, ErrFenced
	}
	out := &cluster.SubscribeResponse{OldestOffset: low, NextOffset: g.Next, EndOffset: s.Next}
	if g.Next < low {
		out.OffsetExpired = true
		return out, nil
	}
	if g.Next > s.Next {
		return nil, ErrInvalid
	}
	same := g.Principal == principal && g.Owner == in.Consumer
	current := bytes.Equal(g.Incarnation, in.Target.ClusterIncarnation) && g.LeaseUntilMillis > s.NowMillis
	if current && !same {
		return nil, ErrFenced
	}
	if !current {
		if g.Epoch == math.MaxUint64 {
			return nil, ErrFull
		}
		g.Owner, g.Principal = in.Consumer, principal
		g.Epoch++
		g.Incarnation = bytes.Clone(in.Target.ClusterIncarnation)
		g.Token, g.LastAck = nil, nil
		g.Sent = g.Next
	}
	// Idle streams renew at half the lease. Reconnecting or waking while
	// a batch is outstanding must never extend its original ACK deadline.
	if !current || len(g.Token) == 0 && g.LeaseUntilMillis <= s.NowMillis+AssignmentMillis/2 {
		g.LeaseUntilMillis = s.NowMillis + AssignmentMillis
	}
	size := 0
	stop := s.Next
	if len(g.Token) > 0 {
		stop = g.Sent
	}
	for _, e := range s.History[g.Next-low : stop-low] {
		size += proto.Size(e)
		if size > int(in.MaxBytes) || len(out.Events) == int(in.MaxEvents) {
			break
		}
		out.Events = append(out.Events, e)
		out.OutstandingBytes = uint32(size)
	}
	if len(out.Events) == 0 && g.Next < s.Next {
		return nil, ErrFull
	}
	end := g.Next + uint64(len(out.Events))
	if len(g.Token) > 0 && g.Sent != end {
		return nil, ErrFull
	}
	if len(out.Events) > 0 && len(g.Token) == 0 {
		// An opaque capability is stored with this exact scope and interval.
		// A refreshed assignment never reuses a token, including after restore.
		g.Token = make([]byte, 32)
		if _, err := rand.Read(g.Token); err != nil {
			return nil, err
		}
		g.Sent = end
		g.LeaseUntilMillis = s.NowMillis + AssignmentMillis
	}
	out.AckToken = bytes.Clone(g.Token)
	return out, nil
}

// Each authorized Group gets a durable position on its first subscription.
// Missing positions pin offset zero.
func (t *Topic) ackFloor(s *cluster.TopicPartitionState) uint64 {
	if len(s.Groups) < len(t.Groups) {
		return 0
	}
	floor := s.Next
	for _, g := range s.Groups {
		floor = min(floor, g.Next)
	}
	return floor
}

func (t *Topic) Ack(s *cluster.TopicPartitionState, in *cluster.AckRequest, principal string) (*cluster.AckResponse, error) {
	g := FindGroup(s, in.Group)
	if g == nil || g.Owner != in.Consumer || g.Principal != principal || len(in.AckToken) != 32 ||
		!bytes.Equal(g.Incarnation, in.Target.ClusterIncarnation) || g.LeaseUntilMillis <= s.NowMillis {
		return nil, ErrFenced
	}
	if bytes.Equal(in.AckToken, g.LastAck) {
		return &cluster.AckResponse{NextOffset: g.Next}, nil
	}
	if !bytes.Equal(g.Token, in.AckToken) || g.Sent <= g.Next || g.Sent > s.Next {
		return nil, ErrFenced
	}
	g.Next, g.LastAck, g.Token = g.Sent, g.Token, nil
	if t.RetainUntilAck {
		// Commit the common prefix removal with the ACK. A source may
		// still need the last append receipt after the history empties.
		low := s.Next - uint64(len(s.History))
		s.History = s.History[t.ackFloor(s)-low:]
	}
	return &cluster.AckResponse{NextOffset: g.Next}, nil
}
