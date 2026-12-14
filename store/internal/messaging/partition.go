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

func (t *Topic) Append(s *cluster.TopicPartitionState, e *cluster.TopicEvent, retired bool) (uint64, error) {
	offset, _, err := t.AppendBatch(s, []*cluster.TopicEvent{e}, retired)
	return offset, err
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

// sent is the exclusive end already delivered on this stream, zero on open.
// It controls replay on this connection only. Only Ack advances g.Next.
func (t *Topic) Subscribe(s *cluster.TopicPartitionState, in *cluster.SubscribeRequest, principal string, sent uint64) (*cluster.SubscribeResponse, error) {
	if !valid(in.Consumer) || in.MaxEvents == 0 || in.MaxEvents > 128 || in.MaxBytes == 0 || in.MaxBytes > 4<<20 || in.MaxInFlight > maxDeliveryRanges {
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
		g.Ranges, g.LastAck = nil, nil
	}
	if !current || len(g.Ranges) == 0 && g.LeaseUntilMillis <= s.NowMillis+AssignmentMillis/2 {
		g.LeaseUntilMillis = s.NowMillis + AssignmentMillis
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
			out.Events = append(out.Events, s.History[start-low:r.End-low]...)
			out.AckToken = bytes.Clone(r.Token)
			out.OutstandingBytes = r.EncodedBytes
			return out, nil
		}
		start = r.End
	}
	for _, e := range s.History[tail-low:] {
		if count == 0 {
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
	if g == nil || g.Owner != in.Consumer || g.Principal != principal ||
		!bytes.Equal(g.Incarnation, in.Target.ClusterIncarnation) || g.LeaseUntilMillis <= s.NowMillis {
		return nil, ErrFenced
	}
	if len(in.AdditionalTokens) >= maxDeliveryRanges {
		return nil, ErrInvalid
	}
	tokens := append([][]byte{in.AckToken}, in.AdditionalTokens...)
	requested := make(map[[32]byte]bool, len(tokens))
	for _, token := range tokens {
		if len(token) != 32 || requested[[32]byte(token)] {
			return nil, ErrInvalid
		}
		requested[[32]byte(token)] = true
	}
	// Fixed-width tokens make the exact order unambiguous. The digest
	// survives prefix reclamation and is cleared on every reassignment.
	digest := Digest(bytes.Join(tokens, nil))
	if bytes.Equal(digest, g.LastAck) {
		return &cluster.AckResponse{NextOffset: g.Next}, nil
	}
	// Resolve every token before touching even one completion mark.
	var matched []*cluster.DeliveryRange
	for _, r := range g.Ranges {
		if len(r.Token) != 32 || r.End > s.Next {
			return nil, ErrInvalid
		}
		if requested[[32]byte(r.Token)] {
			matched = append(matched, r)
		}
	}
	if len(matched) != len(tokens) {
		return nil, ErrFenced
	}
	for _, r := range matched {
		r.Completed = true
	}
	g.LastAck = digest
	for len(g.Ranges) > 0 && g.Ranges[0].Completed {
		g.Next = g.Ranges[0].End
		g.Ranges = g.Ranges[1:]
	}
	if len(g.Ranges) > 0 {
		g.LeaseUntilMillis = g.Ranges[0].DeadlineMillis
	}
	if t.RetainUntilAck {
		// Commit the common prefix removal with the ACK. A source may
		// still need the last append receipt after the history empties.
		low := s.Next - uint64(len(s.History))
		s.History = s.History[t.ackFloor(s)-low:]
	}
	return &cluster.AckResponse{NextOffset: g.Next}, nil
}
