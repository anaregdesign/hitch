package mvcc

import (
	"bytes"
	"context"
	"encoding/binary"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Zero is not a valid protobuf field tag. A large value is one metadata
// record and contiguous pages of length-prefixed events at the same cut.
const topicHeaderSize = 2 + 8 + 4

func (h messageHead) backupTopic(ctx context.Context, v keyGetter, ks string, key []byte, emit func(*cluster.BackupRecord) error) error {
	send := func(raw []byte) error {
		return emit(&cluster.BackupRecord{PrivateFamily: uint32(topicFamily), CommitTs: h.revision, Keyspace: ks, LogicalKey: key, Value: raw})
	}
	meta, err := h.topic(ctx, v, ks, key, true)
	if err != nil {
		return err
	}
	meta.Groups, err = h.positions(ctx, v, ks, key)
	if err != nil {
		return err
	}
	if proto.Size(meta)+int(h.eventBytes)+5*int(h.next-h.first) <= messaging.MaxStateBytes {
		raw, err := h.logical(ctx, v, ks, key)
		if err != nil {
			return err
		}
		return send(raw)
	}
	header := binary.BigEndian.AppendUint64([]byte{0, 1}, h.first)
	header = binary.BigEndian.AppendUint32(header, h.eventBytes)
	header, err = deterministic.MarshalAppend(header, meta)
	if err != nil || len(header) > messaging.MaxStateBytes || h.first == h.next {
		return errCorrupt
	}
	if err := send(header); err != nil {
		return err
	}
	page := []byte{0, 2}
	err = h.events(ctx, v, ks, key, h.next, func(raw []byte) error {
		size := protowire.SizeBytes(len(raw))
		if size+2 > messaging.MaxQueueBytes {
			return errCorrupt
		}
		if len(page)+size > messaging.MaxQueueBytes {
			if err := send(page); err != nil {
				return err
			}
			page = []byte{0, 2}
		}
		page = protowire.AppendBytes(page, raw)
		return nil
	})
	if err != nil {
		return err
	}
	return send(page)
}

type topicSeries struct {
	key           []byte
	ts, next, end uint64
	total, seen   uint32
	topic         string
}

func (p *topicSeries) pending() bool { return p.next < p.end }

func (p *topicSeries) begin(key []byte, ts uint64, v []byte) ([]byte, error) {
	*p = topicSeries{}
	if len(v) == 0 {
		return nil, errCorrupt
	}
	if v[0] != 0 {
		return v, nil
	}
	if len(v) <= topicHeaderSize || v[1] != 1 {
		return nil, errCorrupt
	}
	raw := v[topicHeaderSize:]
	meta := new(cluster.TopicPartitionState)
	if proto.Unmarshal(raw, meta) != nil || len(meta.History) != 0 {
		return nil, errCorrupt
	}
	p.key, p.ts, p.next, p.end = bytes.Clone(key), ts, binary.BigEndian.Uint64(v[2:]), meta.Next
	p.total = binary.BigEndian.Uint32(v[10:])
	p.topic = meta.Topic.GetTopicId()
	if p.next >= p.end || p.total > messaging.MaxRetentionBytes || (p.end-p.next) > uint64(p.total)/minEventBytes {
		return nil, errCorrupt
	}
	return raw, nil
}

func (p *topicSeries) consume(ctx context.Context, key []byte, ts uint64, v []byte, b *restoreBatch) error {
	if ts != p.ts || !bytes.Equal(p.key, key) || len(v) <= 2 || len(v) > messaging.MaxQueueBytes || v[0] != 0 || v[1] != 2 {
		return errCorrupt
	}
	ks, logical, ok := SplitPhysicalPosition(key)
	if !ok {
		return errCorrupt
	}
	for rest := v[2:]; len(rest) > 0; {
		if err := ctx.Err(); err != nil {
			return err
		}
		data, n := protowire.ConsumeBytes(rest)
		if n < 0 || len(data) < minEventBytes || len(data) > int(p.total-p.seen) || p.next >= p.end {
			return errCorrupt
		}
		var e cluster.TopicEvent
		if proto.Unmarshal(data, &e) != nil || proto.Size(&e) != len(data) || len(e.EventId) != 32 || e.Offset != p.next || e.Publication.GetTopicId() != p.topic {
			return errCorrupt
		}
		if b != nil {
			row := append(binary.BigEndian.AppendUint32(nil, p.seen), data...)
			if err := b.put(keyedTimestamp(topicEventFamily, ks, logical, p.next), row); err != nil {
				return err
			}
		}
		p.seen += uint32(len(data))
		p.next++
		rest = rest[n:]
	}
	if (p.next == p.end) != (p.seen == p.total) {
		return errCorrupt
	}
	return nil
}
