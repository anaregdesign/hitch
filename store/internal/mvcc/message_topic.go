package mvcc

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"

	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"google.golang.org/protobuf/proto"
)

// A wakeup borrows just the retained length. The backing array never
// contains event data and never grows with the number of partitions.
var emptyHistory [messaging.MaxRetentionBytes / minEventBytes]*cluster.TopicEvent

// Trim the logical prefix in constant reads. The byte position preceding
// each immutable event is a rolling uint32. Subtraction is unambiguous
// even across wrap because the live interval is much smaller than 2^32.
func (h *messageHead) trim(ctx context.Context, v keyGetter, ks string, key []byte, oldest uint64, r *messageHistory) error {
	if oldest == h.first {
		return nil
	}
	var remaining uint32
	if oldest < h.next {
		row, err := lookup(ctx, v, keyedTimestamp(topicEventFamily, ks, key, oldest))
		if err != nil {
			return err
		}
		if len(row) < 4 {
			return errCorrupt
		}
		remaining = h.position - binary.BigEndian.Uint32(row)
		if remaining == 0 || remaining >= h.eventBytes {
			return errCorrupt
		}
	}
	r.events = uint32(min(oldest, h.next) - h.first)
	r.payload = h.eventBytes - remaining + 4*r.events
	h.eventBytes, h.first = remaining, oldest
	return nil
}

func (m *Machine) updateTopic(batch txnWrites, next *state, v mvccReader, c *cluster.MessageCommand) error {
	s := c.GetTopic()
	ks, key := c.Keyspace, c.Key
	t := m.policy.Topic(ks, s.Topic.GetTopicId())
	if t == nil || s.Topic.GetPartition() >= t.Partitions || s.Topic.GetKeyspace() != ks ||
		!bytes.Equal(key, contract.TopicAnchor(s.Topic)) || !bytes.Equal(s.PolicyDigest, m.policy.Fingerprint()) {
		return ErrInvalid
	}
	ctx := context.Background()
	raw, err := lookup(ctx, v, addressKey(topicFamily, ks, key))
	if err != nil {
		return err
	}
	if reg := m.policy.Registry(); reg.Decision == "sealed" && reg.Frozen(ks, t.ID) {
		return ErrTxnConflict
	}
	if !bytes.Equal(RevisionDigest(messaging.Digest(raw), t.Revision()), c.ExpectedDigest) {
		return ErrTxnConflict
	}
	h, err := parseHead(raw, true)
	if err != nil {
		return err
	}
	appending := s.Next > h.next
	prior, err := h.topic(ctx, v, ks, key, appending)
	if err != nil {
		return err
	}
	if c.Oldest < h.first || c.Oldest > s.Next || s.Next < h.next || s.Next-h.next > messaging.MaxTransferEvents ||
		s.Next-max(c.Oldest, h.next) != uint64(len(s.History)) || s.NowMillis < prior.NowMillis {
		return ErrInvalid
	}
	var prefixes []*cluster.PrefixReceipt
	if appending {
		if len(s.Lanes) != 1 {
			return ErrInvalid
		}
		prefixes = s.Lanes[0].GetPrefixes()
		for _, p := range prefixes {
			if !validLogicalKey(p.GetKey()) || !proto.Equal(t.Route(p.Key), s.Topic) {
				return ErrInvalid
			}
		}
	}
	if messaging.ApplyProgress(prior, s, c.ForgetLanes) != nil {
		return ErrInvalid
	}
	groups, err := h.positions(ctx, v, ks, key)
	if err != nil {
		return err
	}
	if c.EffectAck != nil {
		if s.Next != h.next {
			return ErrInvalid
		}
		if err := m.applyAckEffects(batch, next, v, c, groups); err != nil {
			return err
		}
	}
	r := messageHistory{head: raw}
	if err := h.trim(ctx, v, ks, key, c.Oldest, &r); err != nil {
		return err
	}
	h.revision = c.CommitTs
	if appending {
		if h.progressRevision != 0 {
			r.slots = append(r.slots, progressSlot)
			r.payload += h.progressBytes
		}
		row, err := h.encodeProgress(s)
		if err != nil {
			return err
		}
		batch.Put(keyedTimestamp(producerFamily, ks, key, h.revision), row)
	}
	for i, e := range s.History {
		off := max(h.next, c.Oldest) + uint64(i)
		// Retention may already have removed entire prefixes as well
		// as the beginning of the first surviving prefix.
		for len(prefixes) > 0 && prefixes[0].Offset+uint64(prefixes[0].Count) <= off {
			prefixes = prefixes[1:]
		}
		if len(prefixes) == 0 || off < prefixes[0].Offset || len(e.GetEventId()) != 32 || e.Offset != off ||
			e.CommitTs < prefixes[0].Generation || e.AcceptedUnixMillis != s.NowMillis ||
			e.Publication.GetTopicId() != t.ID || !bytes.Equal(e.Publication.GetKey(), prefixes[0].Key) {
			return ErrInvalid
		}
		row, err := deterministic.MarshalAppend(binary.BigEndian.AppendUint32(nil, h.position), e)
		if err != nil {
			return err
		}
		size := uint32(len(row) - 4)
		h.position += size
		h.eventBytes += size
		batch.Put(keyedTimestamp(topicEventFamily, ks, key, off), row)
	}
	h.next = s.Next
	for _, g := range s.Groups {
		if g == nil || g.Next > s.Next || g.Control == nil && t.Groups[g.Group] == nil {
			return ErrInvalid
		}
		slot := slices.IndexFunc(groups, func(old *cluster.GroupPosition) bool { return old.Group == g.Group })
		if slot < 0 {
			slot = len(groups)
			if slot >= maxGroups {
				return ErrTooLarge
			}
			groups = append(groups, g)
			h.groups = append(h.groups, c.CommitTs)
		} else {
			old := groups[slot]
			cur, prev := g.GetControl().GetAudit().GetRevision(), old.GetControl().GetAudit().GetRevision()
			if h.groups[slot] == c.CommitTs || cur < prev || cur-prev > 1 ||
				cur == prev && (g.Next < old.Next || !proto.Equal(g.Control, old.Control)) {
				return ErrInvalid
			}
			r.slots = append(r.slots, uint32(slot))
			r.payload += uint32(proto.Size(groups[slot]))
			groups[slot] = g
			h.groups[slot] = c.CommitTs
		}
		row, err := deterministic.Marshal(g)
		if err != nil {
			return err
		}
		batch.Put(groupKey(ks, key, uint32(slot), c.CommitTs), row)
	}
	if err := t.CheckPositions(&cluster.TopicPartitionState{Groups: groups, Next: s.Next}, h.first); err != nil {
		return ErrInvalid
	}
	// The command belongs to this evaluation. Discard the event suffix
	// before encoding the head or exposing a notification.
	s.History, s.Groups = nil, nil
	h.data, err = deterministic.Marshal(s)
	if err != nil {
		return err
	}
	s.Groups = groups
	if int(h.eventBytes) > t.RetentionBytes || int(h.progressBytes)+proto.Size(s) > messaging.MaxStateBytes-topicHeaderSize || h.next-h.first > uint64(h.eventBytes)/minEventBytes {
		return ErrTooLarge
	}
	if err := r.replace(batch, ks, key, topicFamily, h); err != nil {
		return err
	}
	n := h.next - h.first
	s.History = emptyHistory[:n:n]
	next.messages.index, next.messages.partition = next.applied, s
	return nil
}
