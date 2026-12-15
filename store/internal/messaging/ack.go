package messaging

import (
	"bytes"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
)

// AckDigest uses fixed-width tokens. The effects representation has a
// distinct length so it cannot be confused with an ordered token vector.
func AckDigest(in *cluster.AckRequest) ([]byte, error) {
	if len(in.AckToken) != 32 || len(in.AdditionalTokens) >= maxDeliveryRanges {
		return nil, ErrInvalid
	}
	if in.Effects == nil {
		tokens := append([][]byte{in.AckToken}, in.AdditionalTokens...)
		for _, token := range tokens {
			if len(token) != 32 {
				return nil, ErrInvalid
			}
		}
		return Digest(bytes.Join(tokens, nil)), nil
	}
	if len(in.AdditionalTokens) != 0 {
		return nil, ErrInvalid
	}
	b, err := Encode(in.Effects)
	if err != nil {
		return nil, ErrInvalid
	}
	return Digest(bytes.Join([][]byte{{1}, in.AckToken, Digest(b)}, nil)), nil
}

// AckGroup applies only the Group delta. The ordered KV evaluator checks
// this transition against the preimage without materializing the event log.
func AckGroup(s *cluster.TopicPartitionState, in *cluster.AckRequest, principal string) (*cluster.AckResponse, error) {
	g := FindGroup(s, in.Group)
	if g == nil || g.Owner != in.Consumer || g.Principal != principal ||
		!bytes.Equal(g.Incarnation, in.Target.GetClusterIncarnation()) || g.LeaseUntilMillis <= s.NowMillis {
		return nil, ErrFenced
	}
	digest, err := AckDigest(in)
	if err != nil {
		return nil, err
	}
	if bytes.Equal(digest, g.LastAck) {
		return &cluster.AckResponse{NextOffset: g.Next}, nil
	}
	if in.Effects != nil && (len(g.Ranges) == 0 || g.Ranges[0].Completed || !bytes.Equal(g.Ranges[0].Token, in.AckToken)) {
		return nil, ErrFenced
	}
	tokens := append([][]byte{in.AckToken}, in.AdditionalTokens...)
	requested := make(map[[32]byte]bool, len(tokens))
	for _, token := range tokens {
		if len(token) != 32 || requested[[32]byte(token)] {
			return nil, ErrInvalid
		}
		requested[[32]byte(token)] = true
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
		g.Nack = nil
		g.Ranges = g.Ranges[1:]
	}
	if len(g.Ranges) > 0 {
		g.LeaseUntilMillis = g.Ranges[0].DeadlineMillis
	}
	return &cluster.AckResponse{NextOffset: g.Next}, nil
}

func (t *Topic) Ack(s *cluster.TopicPartitionState, in *cluster.AckRequest, principal string) (*cluster.AckResponse, error) {
	g := FindGroup(s, in.Group)
	p := t.PolicyFor(g, in.Group)
	if p == nil {
		return nil, ErrDenied
	}
	if g != nil && !p.Protected && g.Next < t.ReplayFloor(s, p) {
		// A successful ACK may itself have been followed by reclaim.
		d, err := AckDigest(in)
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(g.LastAck, d) {
			return nil, ErrExpired
		}
	}
	out, err := AckGroup(s, in, principal)
	if err == nil {
		t.Trim(s)
	}
	return out, err
}

// Nack never treats timeouts as failures. Revoke the entire window so
// that even a delayed completion from this worker cannot skip the retry.
func (t *Topic) Nack(s *cluster.TopicPartitionState, in *cluster.NackRequest, principal string) (*cluster.NackResponse, error) {
	p, err := t.Access(s, in.Group, principal, in.Consumer)
	if err != nil {
		return nil, err
	}
	if !validReason(in.Reason) || len(in.AckToken) != 32 || !p.Protected || p.MaxNacks == 0 {
		return nil, ErrInvalid
	}
	g := FindGroup(s, in.Group)
	if g == nil {
		return nil, ErrFenced
	}
	inc := in.Target.GetClusterIncarnation()
	q := &cluster.NackRequest{Topic: in.Topic, Group: in.Group, Consumer: in.Consumer, AckToken: in.AckToken, Reason: in.Reason}
	digest, err := Fingerprint(q)
	if err != nil {
		return nil, ErrInvalid
	}
	prior := g.Nack
	if prior != nil && prior.Principal == principal && prior.Consumer == in.Consumer && bytes.Equal(prior.Incarnation, inc) && bytes.Equal(prior.Digest, digest) {
		return &cluster.NackResponse{NextOffset: prior.NextOffset, Quarantined: prior.Quarantined, Attempts: prior.Attempts}, nil
	}
	if g.Owner != in.Consumer || g.Principal != principal || !bytes.Equal(g.Incarnation, inc) || g.LeaseUntilMillis <= s.NowMillis ||
		len(g.Ranges) == 0 || g.Ranges[0].Completed || g.Ranges[0].End != g.Next+1 || !bytes.Equal(g.Ranges[0].Token, in.AckToken) {
		return nil, ErrFenced
	}
	attempts := uint32(1)
	if prior != nil && !prior.Quarantined && prior.NextOffset == g.Next {
		attempts += prior.Attempts
	}
	quarantine := attempts >= p.MaxNacks
	if quarantine && g.DeadLetter != nil {
		return nil, ErrFull
	}
	if err := revoke(g); err != nil {
		return nil, err
	}
	if quarantine {
		g.DeadLetter = &cluster.DeadLetter{Offset: g.Next, Reason: in.Reason, Principal: principal, Attempts: attempts, UnixMillis: s.NowMillis}
		g.Next++
	}
	g.Nack = &cluster.NegativeAck{
		Principal: principal, Consumer: in.Consumer, Incarnation: bytes.Clone(inc),
		Digest: digest, Attempts: attempts, Reason: in.Reason,
		NextOffset: g.Next, Quarantined: quarantine, UnixMillis: s.NowMillis,
	}
	return &cluster.NackResponse{NextOffset: g.Next, Attempts: attempts, Quarantined: quarantine}, nil
}
