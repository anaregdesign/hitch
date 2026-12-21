package messaging

import (
	"bytes"
	"crypto/rand"
	"math"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

const (
	AssignmentMillis  = 30_000
	maxDeliveryRanges = 16
)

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
	low, pin := s.Next-uint64(size), t.ProtectedFloor(s)
	if pin < low || t.RetainUntilAck && pin != low {
		return nil, false, ErrInvalid
	}
	t.trimBefore(s, pin)
	return s, size != len(s.History), nil
}

func FindGroup(s *cluster.TopicPartitionState, group string) *cluster.GroupPosition {
	for _, g := range s.Groups {
		if g.Group == group {
			return g
		}
	}
	return nil
}

// DeliveryCredits returns the issued end and the remaining event and byte
// credits for another range. A completion behind a gap frees no capacity.
func DeliveryCredits(g *cluster.GroupPosition, in *cluster.SubscribeRequest) (uint64, uint32, uint32, error) {
	limit := max(1, in.MaxInFlight)
	if len(g.Ranges) > int(limit) {
		return 0, 0, 0, ErrFull
	}
	end, free := g.Next, in.MaxBytes
	for _, r := range g.Ranges {
		if r.GetEnd() <= end || len(r.Token) != 32 || r.EncodedBytes == 0 {
			return 0, 0, 0, ErrInvalid
		}
		if r.EncodedBytes > free || r.End-g.Next > uint64(in.MaxEvents) {
			return 0, 0, 0, ErrFull
		}
		end, free = r.End, free-r.EncodedBytes
	}
	if len(g.Ranges) == int(limit) {
		return end, 0, 0, nil
	}
	return end, in.MaxEvents - uint32(end-g.Next), free, nil
}

// ValidSubscription checks the static fields before any member of a
// subscription set can acquire a lease. Authorization uses the quorum image.
func ValidSubscription(in *cluster.SubscribeRequest) bool {
	return valid(in.GetGroup()) && valid(in.GetConsumer()) && in.MaxEvents > 0 && in.MaxEvents <= 128 &&
		in.MaxBytes > 0 && in.MaxBytes <= 4<<20 && in.MaxInFlight <= maxDeliveryRanges
}

// sent is the exclusive end already delivered on this stream, zero on open.
// It controls replay on this connection only. A filter can advance g.Next
// over an excluded prefix only when the durable window is empty.
func (t *Topic) Subscribe(s *cluster.TopicPartitionState, in *cluster.SubscribeRequest, principal string, sent uint64) (*cluster.SubscribeResponse, error) {
	if !ValidSubscription(in) {
		return nil, ErrInvalid
	}
	p, err := t.Access(s, in.Group, principal, in.Consumer)
	if err != nil {
		return nil, err
	}
	g := FindGroup(s, in.Group)
	if in.Generation != g.GetControl().GetGeneration() ||
		in.ExpectedAssignmentEpoch != nil && *in.ExpectedAssignmentEpoch != g.GetEpoch() {
		return nil, ErrFenced
	}
	low := t.ReplayFloor(s, p)
	if g == nil {
		if p.Protected && in.GetStartOffset() != 0 {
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
	current := bytes.Equal(g.Incarnation, in.Target.GetClusterIncarnation()) && g.LeaseUntilMillis > s.NowMillis
	if current && !same {
		if in.WaitForAssignment {
			return nil, ErrHeld
		}
		return nil, ErrFenced
	}
	if !current {
		if g.Epoch == math.MaxUint64 {
			return nil, ErrFull
		}
		g.Owner, g.Principal = in.Consumer, principal
		g.Epoch++
		g.Incarnation = bytes.Clone(in.Target.GetClusterIncarnation())
		g.Ranges, g.LastAck = nil, nil
	}
	out.AssignmentEpoch = g.Epoch
	if !current || len(g.Ranges) == 0 && g.LeaseUntilMillis <= s.NowMillis+AssignmentMillis/2 {
		g.LeaseUntilMillis = s.NowMillis + AssignmentMillis
	}
	// Replay limits can shadow an older protected prefix. Index immutable
	// rows from the physical start, never from the per-Group horizon.
	base := s.Next - uint64(len(s.History))
	if len(g.Ranges) == 0 {
		for g.Next < s.Next && !t.Matches(p, s.History[g.Next-base]) {
			g.Next++
		}
		if g.Next != out.NextOffset {
			g.Nack = nil
			t.Trim(s)
			base = s.Next - uint64(len(s.History))
			out.NextOffset, out.OldestOffset = g.Next, t.ReplayFloor(s, p)
		}
	}
	// A reconnect must cover the entire existing window before replaying
	// any of it. A smaller window cannot silently truncate an old range.
	tail, count, credit, err := DeliveryCredits(g, in)
	if err != nil {
		return nil, err
	}
	if tail > s.Next {
		return nil, ErrInvalid
	}
	start := g.Next
	for _, r := range g.Ranges {
		if !r.Completed && r.End > sent {
			out.Events = append(out.Events, s.History[start-base:r.End-base]...)
			out.AckToken = bytes.Clone(r.Token)
			out.OutstandingBytes = r.EncodedBytes
			return out, nil
		}
		start = r.End
	}
	if p.MaxNacks > 0 {
		count = min(count, 1)
	}
	for _, e := range s.History[tail-base:] {
		if count == 0 || !t.Matches(p, e) {
			break
		}
		size := uint32(proto.Size(e))
		if size > credit {
			break
		}
		out.Events = append(out.Events, e)
		out.OutstandingBytes += size
		credit -= size
		count--
	}
	if len(out.Events) == 0 {
		// A pending range can release enough room on ACK. If the empty
		// window is too small the consumer must supply a larger byte limit.
		if tail < s.Next && len(g.Ranges) == 0 {
			return nil, ErrFull
		}
		return out, nil
	}
	r := &cluster.DeliveryRange{
		End: tail + uint64(len(out.Events)), EncodedBytes: out.OutstandingBytes,
		Token: make([]byte, 32), DeadlineMillis: s.NowMillis + AssignmentMillis,
	}
	if _, err := rand.Read(r.Token); err != nil {
		return nil, err
	}
	g.Ranges = append(g.Ranges, r)
	g.LeaseUntilMillis = g.Ranges[0].DeadlineMillis
	out.AckToken = bytes.Clone(r.Token)
	return out, nil
}
