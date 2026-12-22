package mvcc

import (
	"bytes"
	"context"
	"encoding/binary"

	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	topicEventFamily  byte = 'b'
	outboxEventFamily byte = 'c'
	groupFamily       byte = 'g'
	producerFamily    byte = 'h'
	maxGroups              = messaging.MaxGroupSlots
	queueHintBytes         = 8 + 64
	progressRefBytes       = 8 + 4
	// Every event includes at least its 32-byte ID and its field frame.
	minEventBytes = 34
	headHeader    = 4*8 + 2*4 + 4
)

// A head and its predecessors reference immutable rows. Topic offsets
// never restart. An Outbox can drain and restart at zero, so distinguish
// its generations by the commit that created each nonempty queue.
type messageHead struct {
	revision, first, next, generation uint64
	eventBytes                        uint32   // Topic payload bytes or framed Outbox events for [first,next)
	position                          uint32   // Topic byte position at next, modulo 2^32
	groups                            []uint64 // current revision for each stable slot, in creation order
	progressRevision                  uint64   // immutable lane table, replaced only on append
	progressBytes                     uint32   // encoded table size for admission on Group updates
	data                              []byte   // compact TopicPartitionState or Outbox policy fingerprint
	topicID                           string   // fixed-size scheduling hint in an Outbox head
	sourceMillis                      uint64
}

func (h messageHead) encode() []byte {
	size := headHeader + 8*len(h.groups) + len(h.data)
	if h.generation != 0 {
		size += queueHintBytes
	} else {
		size += progressRefBytes
	}
	buf := make([]byte, 0, size)
	buf = binary.BigEndian.AppendUint64(buf, h.revision)
	buf = binary.BigEndian.AppendUint64(buf, h.first)
	buf = binary.BigEndian.AppendUint64(buf, h.next)
	buf = binary.BigEndian.AppendUint64(buf, h.generation)
	buf = binary.BigEndian.AppendUint32(buf, h.eventBytes)
	buf = binary.BigEndian.AppendUint32(buf, h.position)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(h.groups)))
	for _, stamp := range h.groups {
		buf = binary.BigEndian.AppendUint64(buf, stamp)
	}
	if h.generation != 0 {
		buf = binary.BigEndian.AppendUint64(buf, h.sourceMillis)
		var id [64]byte
		copy(id[:], h.topicID)
		buf = append(buf, id[:]...)
	} else {
		buf = binary.BigEndian.AppendUint64(buf, h.progressRevision)
		buf = binary.BigEndian.AppendUint32(buf, h.progressBytes)
	}
	return append(buf, h.data...)
}

func parseHead(raw []byte, topic bool) (messageHead, error) {
	var h messageHead
	if len(raw) == 0 {
		return h, nil
	}
	if len(raw) < headHeader {
		return h, errCorrupt
	}
	h.revision = binary.BigEndian.Uint64(raw)
	h.first = binary.BigEndian.Uint64(raw[8:])
	h.next = binary.BigEndian.Uint64(raw[16:])
	h.generation = binary.BigEndian.Uint64(raw[24:])
	h.eventBytes = binary.BigEndian.Uint32(raw[32:])
	h.position = binary.BigEndian.Uint32(raw[36:])
	n := int(binary.BigEndian.Uint32(raw[40:]))
	raw = raw[headHeader:]
	if h.revision == 0 || h.generation > h.revision || (h.generation == 0) != topic ||
		h.first > h.next || h.next-h.first > uint64(h.eventBytes)/minEventBytes ||
		h.eventBytes > messaging.MaxRetentionBytes || (h.first == h.next) != (h.eventBytes == 0) ||
		n > maxGroups || len(raw) <= 8*n {
		return h, errCorrupt
	}
	h.groups = make([]uint64, n)
	for i := range n {
		stamp := binary.BigEndian.Uint64(raw)
		if stamp == 0 || stamp > h.revision {
			return h, errCorrupt
		}
		h.groups[i] = stamp
		raw = raw[8:]
	}
	if topic {
		if len(raw) <= progressRefBytes {
			return h, errCorrupt
		}
		h.progressRevision = binary.BigEndian.Uint64(raw)
		h.progressBytes = binary.BigEndian.Uint32(raw[8:])
		if (h.progressRevision == 0) != (h.next == 0) || (h.progressBytes == 0) != (h.next == 0) ||
			h.progressRevision > h.revision || h.progressBytes > messaging.MaxProducerBytes {
			return h, errCorrupt
		}
		raw = raw[progressRefBytes:]
	} else {
		if len(raw) != queueHintBytes+32 {
			return h, errCorrupt
		}
		h.sourceMillis = binary.BigEndian.Uint64(raw)
		h.topicID = string(bytes.TrimRight(raw[8:queueHintBytes], "\x00"))
		if h.topicID == "" {
			return h, errCorrupt
		}
		raw = raw[queueHintBytes:]
	}
	h.data = raw
	if !topic && (n != 0 || h.first == h.next || h.position != 0 || h.queueBytes() > messaging.MaxQueueBytes) {
		return h, errCorrupt
	}
	return h, nil
}

// Each repeated message field used below has a one-byte protobuf tag.
func fieldBytes(n int) int { return 1 + protowire.SizeBytes(n) }

// Reserve both sequence fields at their widest encoding. A prewrite has
// no commit timestamp yet and a partial retirement advances First.
func (h messageHead) queueBytes() int {
	return fieldBytes(len(h.data)) + int(h.eventBytes) + 2*(1+binary.MaxVarintLen64)
}

func (h messageHead) eventPrefix(ks string, key []byte) []byte {
	if h.generation != 0 {
		return keyedTimestamp(outboxEventFamily, ks, key, h.generation)
	}
	return orderedKey(topicEventFamily, ks, key)
}

func groupKey(ks string, key []byte, slot uint32, stamp uint64) []byte {
	return binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint32(orderedKey(groupFamily, ks, key), slot), stamp)
}

// Include every live physical key. Framing charged for each event bounds
// its stored payload as well as the logical queue reconstructed for Relay.
func (h messageHead) charge(ks string, key []byte) int {
	if h.first == h.next {
		return 0
	}
	addressBytes := 1 + len(ks) + 1 + len(key)
	// orderedKey escapes NUL, terminates the logical key, then appends
	// an eight-byte generation and an eight-byte ordinal.
	rowKeyBytes := addressBytes + bytes.Count(key, []byte{0}) + 2 + 16
	return addressBytes + headHeader + queueHintBytes + len(h.data) +
		int(h.eventBytes) + int(h.next-h.first)*rowKeyBytes
}

// The last repeated field of TopicPartitionState is one immutable row.
// Group updates keep its reference, including when a trim removes all events.
func (h *messageHead) encodeProgress(s *cluster.TopicPartitionState) ([]byte, error) {
	raw, err := deterministic.Marshal(&cluster.TopicPartitionState{Lanes: s.Lanes})
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 || len(raw) > messaging.MaxProducerBytes {
		return nil, ErrInvalid
	}
	h.progressRevision, h.progressBytes = h.revision, uint32(len(raw))
	s.Lanes = nil
	return raw, nil
}

func (h messageHead) progress(ctx context.Context, v keyGetter, ks string, key []byte) ([]byte, error) {
	if h.progressRevision == 0 {
		return nil, nil
	}
	raw, err := lookup(ctx, v, keyedTimestamp(producerFamily, ks, key, h.progressRevision))
	if err != nil {
		return nil, err
	}
	if len(raw) != int(h.progressBytes) {
		return nil, errCorrupt
	}
	return raw, nil
}

func (h messageHead) topic(ctx context.Context, v keyGetter, ks string, key []byte, withProgress bool) (*cluster.TopicPartitionState, error) {
	s := new(cluster.TopicPartitionState)
	if h.revision != 0 && (proto.Unmarshal(h.data, s) != nil || len(s.Groups) != 0 || len(s.History) != 0 ||
		len(s.Lanes) != 0 || s.Next != h.next || s.Topic.GetKeyspace() != ks || !bytes.Equal(contract.TopicAnchor(s.Topic), key)) {
		return nil, errCorrupt
	}
	if withProgress && h.next != 0 {
		raw, err := h.progress(ctx, v, ks, key)
		if err != nil {
			return nil, err
		}
		var table cluster.TopicPartitionState
		if proto.Unmarshal(raw, &table) != nil {
			return nil, errCorrupt
		}
		s.Lanes = table.Lanes
		if messaging.ValidateProgress(s) != nil {
			return nil, errCorrupt
		}
	}
	return s, nil
}

func (h messageHead) positions(ctx context.Context, v keyGetter, ks string, key []byte) ([]*cluster.GroupPosition, error) {
	groups := make([]*cluster.GroupPosition, len(h.groups))
	for i, stamp := range h.groups {
		raw, err := lookup(ctx, v, groupKey(ks, key, uint32(i), stamp))
		if err != nil {
			return nil, err
		}
		g := new(cluster.GroupPosition)
		if proto.Unmarshal(raw, g) != nil || g.Group == "" || g.Next > h.next {
			return nil, errCorrupt
		}
		groups[i] = g
	}
	return groups, nil
}

// Immutable rows in a pinned base are a contiguous prefix. Pending frames
// can only add a suffix to that view. A worker write may also be present in
// both, so consult the overlay only for rows beyond the scanned prefix.
func (h messageHead) events(ctx context.Context, v keyGetter, ks string, key []byte, end uint64, visit func([]byte) error) error {
	if end < h.first || end > h.next {
		return errCorrupt
	}
	if end == h.first {
		return nil
	}
	prefix := h.eventPrefix(ks, key)
	cursor := binary.BigEndian.AppendUint64(prefix, h.first)
	next := h.first
	var size uint32
	consume := func(raw []byte) error {
		if h.generation == 0 {
			if len(raw) < 4 || binary.BigEndian.Uint32(raw) != h.position-h.eventBytes+size {
				return errCorrupt
			}
			raw = raw[4:]
		}
		n := len(raw)
		if h.generation != 0 {
			n = fieldBytes(n)
		}
		if n < minEventBytes || n > int(h.eventBytes-size) {
			return errCorrupt
		}
		size += uint32(n)
		next++
		binary.BigEndian.PutUint64(cursor[len(prefix):], next)
		return visit(raw)
	}
	var base *tarp.Snapshot
	switch v := v.(type) {
	case *tarp.Snapshot:
		base = v
	case *batchOverlayView:
		base = v.base
	}
	if base != nil {
		upper := binary.BigEndian.AppendUint64(bytes.Clone(prefix), end)
		for row, err := range base.ScanRange(ctx, bytes.Clone(cursor), upper) {
			if err != nil {
				return err
			}
			if !bytes.Equal(row.Key, cursor) {
				return errCorrupt
			}
			if err := consume(row.Value); err != nil {
				return err
			}
		}
	}
	for next < end {
		if err := ctx.Err(); err != nil {
			return err
		}
		raw, err := lookup(ctx, v, cursor)
		if err != nil {
			return err
		}
		if err := consume(raw); err != nil {
			return err
		}
	}
	if end == h.next && size != h.eventBytes {
		return errCorrupt
	}
	return ctx.Err()
}

func (h messageHead) queue(ctx context.Context, v keyGetter, ks string, key []byte, end uint64) (*cluster.MessageQueue, error) {
	q := &cluster.MessageQueue{PolicyDigest: h.data, Generation: h.generation, First: h.first, Events: make([]*cluster.TopicEvent, 0, end-h.first)}
	err := h.events(ctx, v, ks, key, end, func(raw []byte) error {
		e := new(cluster.TopicEvent)
		if proto.Unmarshal(raw, e) != nil || !bytes.Equal(e.Publication.GetKey(), key) || len(e.EventId) != 32 || e.CommitTs == 0 {
			return errCorrupt
		}
		q.Events = append(q.Events, e)
		return nil
	})
	return q, err
}

// Assemble the existing logical API without unmarshaling event payloads
// on their way to the partition state machine. Keep deterministic field
// order for the logical backup digest, too.
func (h messageHead) logical(ctx context.Context, v keyGetter, ks string, key []byte) ([]byte, error) {
	if h.revision == 0 {
		return nil, nil
	}
	if h.generation != 0 {
		q, err := h.queue(ctx, v, ks, key, h.next)
		if err != nil {
			return nil, err
		}
		return deterministic.Marshal(q)
	}
	// In TopicPartitionState fields 1 and 2 precede History and Groups.
	// The compact header contains those two followed by fields 5–7.
	// The immutable lane table supplies the final repeated field.
	prefix := 0
	for prefix < len(h.data) {
		num, _, n := protowire.ConsumeField(h.data[prefix:])
		if n < 0 {
			return nil, errCorrupt
		}
		if num > 2 {
			break
		}
		prefix += n
	}
	progress, err := h.progress(ctx, v, ks, key)
	if err != nil {
		return nil, err
	}
	size := len(h.data) + len(progress)
	if size > messaging.MaxStateBytes {
		return nil, errCorrupt
	}
	groups := make([][]byte, len(h.groups))
	for i, stamp := range h.groups {
		raw, err := lookup(ctx, v, groupKey(ks, key, uint32(i), stamp))
		if err != nil {
			return nil, err
		}
		size += fieldBytes(len(raw))
		if len(raw) == 0 || size > messaging.MaxStateBytes {
			return nil, errCorrupt
		}
		groups[i] = raw
	}
	data := make([]byte, 0, size+int(h.eventBytes)+5*int(h.next-h.first))
	data = append(data, h.data[:prefix]...)
	if err := h.events(ctx, v, ks, key, h.next, func(raw []byte) error {
		data = protowire.AppendBytes(protowire.AppendTag(data, 3, protowire.BytesType), raw)
		return nil
	}); err != nil {
		return nil, err
	}
	for _, raw := range groups {
		data = protowire.AppendBytes(protowire.AppendTag(data, 4, protowire.BytesType), raw)
	}
	data = append(data, h.data[prefix:]...)
	return append(data, progress...), nil
}
