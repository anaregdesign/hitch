package mvcc

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"iter"
	"math"

	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

// Merge current rows, before-images and pending reservations in routing
// order. Memory use is bounded by the number of iterators and one record.
func messageAddresses(ctx context.Context, snap *tarp.Snapshot, bounds *cluster.PhysicalKeyRange, family byte) iter.Seq2[[]byte, error] {
	return func(yield func([]byte, error) bool) {
		families := []byte{topicFamily, priorTopicFamily}
		if family == outboxFamily {
			families = []byte{outboxFamily, priorOutboxFamily, reservedFamily}
		}
		type cursor struct {
			next func() ([]byte, error, bool)
			key  []byte
		}
		var cursors []cursor
		for _, f := range families {
			lo, hi := splitSeedBound(f, f, bounds.Start), splitSeedBound(f, f+1, bounds.End)
			next, stop := iter.Pull2(snap.KeysRange(ctx, lo, hi))
			defer stop()
			cursors = append(cursors, cursor{next: next})
		}
		var last []byte
		for {
			var best []byte
			for i := range cursors {
				c := &cursors[i]
				for c.key == nil || bytes.Equal(c.key, last) {
					key, err, ok := c.next()
					if err != nil {
						yield(nil, err)
						return
					}
					if !ok {
						c.key = nil
						break
					}
					c.key, err = physicalRecordKey(key)
					if err != nil {
						yield(nil, err)
						return
					}
					c.key = bytes.Clone(c.key)
				}
				if c.key != nil && (best == nil || bytes.Compare(c.key, best) < 0) {
					best = c.key
				}
			}
			if best == nil || !yield(best, nil) {
				return
			}
			last = best
		}
	}
}

func privateAt(ctx context.Context, snap *tarp.Snapshot, f byte, ks string, key []byte, cut uint64) ([]byte, error) {
	raw, err := lookup(ctx, snap, addressKey(f, ks, key))
	if err != nil {
		return nil, err
	}
	if len(raw) > 0 {
		if len(raw) < headHeader {
			return nil, errCorrupt
		}
		if binary.BigEndian.Uint64(raw) <= cut {
			return raw, nil
		}
	}
	if cut == math.MaxUint64 {
		return nil, nil
	}
	hist := priorTopicFamily
	if f == outboxFamily {
		hist = priorOutboxFamily
	}
	prefix := orderedKey(hist, ks, key)
	lo := binary.BigEndian.AppendUint64(bytes.Clone(prefix), cut+1)
	for item, err := range snap.ScanRange(ctx, lo, prefixEnd(prefix)) {
		if err != nil {
			return nil, err
		}
		prior, err := parseHistory(item.Value)
		if err != nil {
			return nil, err
		}
		if binary.BigEndian.Uint64(prior.head) <= cut {
			return bytes.Clone(prior.head), nil
		}
		break
	}
	return nil, ctx.Err()
}

func (p *BackupExportPin) projectReservation(ctx context.Context, rec *cluster.BackupRecord) error {
	ks, key := rec.Keyspace, rec.LogicalKey
	reservation, err := lookup(ctx, p.snapshot, addressKey(reservedFamily, ks, key))
	if err != nil || reservation == nil {
		return err
	}
	hold, err := loadIntent(ctx, p.snapshot, ks, key)
	if err != nil {
		return err
	}
	if len(reservation) != 16 || hold == nil || hold.mutation == nil || p.policy == nil {
		return errCorrupt
	}
	if hold.minimum > p.backupTs {
		return nil
	}
	primary, err := readPrimary(ctx, hold.txn)
	if err != nil {
		return err
	}
	if primary.GetRolledBack() != nil {
		return nil
	}
	ts := primary.GetCommitted().GetCommitTs()
	if ts == 0 {
		return &PendingIntentError{Transaction: proto.CloneOf(hold.txn), Key: bytes.Clone(key)}
	}
	if ts > p.backupTs {
		return nil
	}
	prior, err := visibleVersion(ctx, p.snapshot, ks, key, hold.txn.StartTs)
	if err != nil {
		return err
	}
	events, err := p.policy.Project(hold.txn, hold.mutation, nil, prior.timestamp != 0 && !prior.deleted, ts, binary.BigEndian.Uint64(reservation[8:]))
	if err != nil || len(events) == 0 || ts < hold.minimum {
		return errCorrupt
	}
	q := &cluster.MessageQueue{Generation: ts}
	if len(rec.Value) > 0 && (proto.Unmarshal(rec.Value, q) != nil || len(q.Events) == 0) {
		return errCorrupt
	}
	q.PolicyDigest = p.policy.Fingerprint()
	q.Events = append(q.Events, events...)
	rec.CommitTs = ts
	rec.Value, err = deterministic.Marshal(q)
	return err
}

func (p *BackupExportPin) visitMessages(ctx context.Context, visit func(*cluster.BackupRecord) error) error {
	if err := p.visitRegistry(ctx, visit); err != nil {
		return err
	}
	for _, f := range []byte{topicFamily, outboxFamily} {
		for address, err := range messageAddresses(ctx, p.snapshot, p.exportedRange, f) {
			if err != nil {
				return err
			}
			ks, key, ok := SplitPhysicalPosition(address)
			if !ok {
				return errCorrupt
			}
			raw, err := privateAt(ctx, p.snapshot, f, ks, key, p.backupTs)
			if err != nil {
				return err
			}
			h, err := parseHead(raw, f == topicFamily)
			if err != nil {
				return err
			}
			if f == topicFamily && h.revision != 0 {
				if err := h.backupTopic(ctx, p.snapshot, ks, key, visit); err != nil {
					return err
				}
				continue
			}
			value, err := h.logical(ctx, p.snapshot, ks, key)
			if err != nil {
				return err
			}
			rec := &cluster.BackupRecord{Keyspace: ks, LogicalKey: key, Value: value, CommitTs: h.revision, PrivateFamily: uint32(f)}
			if f == outboxFamily && p.hasIntents {
				if err := p.projectReservation(ctx, rec); err != nil {
					return err
				}
			}
			if len(rec.Value) == 0 {
				continue
			}
			if err := visit(rec); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

// A zero first byte falls outside the grammar of public Keyspaces.
func MessageBackupAddress(f uint32, address []byte) []byte {
	if f == 0 {
		return address
	}
	return append([]byte{0, byte(f)}, address...)
}

func WriteBackupEntry(w io.Writer, rec *cluster.BackupRecord) error {
	f := rec.GetPrivateFamily()
	if f != 0 && f != uint32(registryFamily) && f != uint32(topicFamily) && f != uint32(outboxFamily) {
		return ErrInvalid
	}
	if f == 0 {
		f = uint32(indexFamily)
	}
	return writeBackupRow(w, byte(f), PhysicalPosition(rec.GetKeyspace(), rec.GetLogicalKey()), rec.GetCommitTs(), rec.GetValue())
}

func validatePrivateBackup(f byte, address, value []byte, ts uint64) error {
	ks, key, ok := SplitPhysicalPosition(address)
	if !ok {
		return errCorrupt
	}
	if f == topicFamily {
		s := new(cluster.TopicPartitionState)
		if proto.Unmarshal(value, s) != nil || s.Topic.GetKeyspace() != ks || !bytes.Equal(contract.TopicAnchor(s.Topic), key) || uint64(len(s.History)) > s.Next ||
			len(s.Groups) > maxGroups || messaging.ValidateProgress(s) != nil {
			return errCorrupt
		}
		seen := make(map[string]bool, len(s.Groups))
		for _, g := range s.Groups {
			if g.GetGroup() == "" || seen[g.Group] || g.Next > s.Next {
				return errCorrupt
			}
			seen[g.Group] = true
		}
		for i, event := range s.History {
			if len(event.EventId) != 32 || event.Offset != s.Next-uint64(len(s.History)-i) {
				return errCorrupt
			}
		}
		return nil
	}
	q := new(cluster.MessageQueue)
	if proto.Unmarshal(value, q) != nil || len(q.Events) == 0 || len(value) > messaging.MaxQueueBytes ||
		q.Generation == 0 || q.First > math.MaxUint64-uint64(len(q.Events)) ||
		q.First == 0 && q.Events[0].CommitTs != q.Generation {
		return errCorrupt
	}
	h := messageHead{data: q.PolicyDigest}
	lower := q.Generation
	for _, event := range q.Events {
		if !bytes.Equal(event.Publication.GetKey(), key) || len(event.EventId) != 32 || event.CommitTs < lower ||
			event.CommitTs > ts || len(event.Publication.TopicId) == 0 || len(event.Publication.TopicId) > 64 {
			return errCorrupt
		}
		lower = event.CommitTs
		h.eventBytes += uint32(fieldBytes(proto.Size(event)))
	}
	if h.queueBytes() > messaging.MaxQueueBytes {
		return errCorrupt
	}
	return nil
}

// Rebuild only live references. Physical history and GC cursors stay
// behind, but source sequences must still match destination receipts.
func (b *restoreBatch) restoreMessages(ctx context.Context, key []byte, ts uint64, rec proto.Message, pages *topicSeries) error {
	ks, logical, ok := SplitPhysicalPosition(key[1:])
	if !ok {
		return errCorrupt
	}
	h := messageHead{revision: ts}
	var events []*cluster.TopicEvent
	switch data := rec.(type) {
	case *cluster.MessageQueue:
		events = data.Events
		h.generation, h.first = data.Generation, data.First
		h.next = h.first + uint64(len(events))
		h.topicID = events[0].Publication.TopicId
		h.sourceMillis = events[0].SourceUnixMillis
		h.data = data.PolicyDigest
	case *cluster.TopicPartitionState:
		events = data.History
		h.next = data.Next
		h.first = h.next - uint64(len(events))
		if pages.pending() {
			h.first = pages.next
			h.eventBytes = pages.total
			h.position = pages.total
		}
		if h.next != 0 {
			row, err := h.encodeProgress(data)
			if err != nil {
				return err
			}
			if err := b.put(keyedTimestamp(producerFamily, ks, logical, ts), row); err != nil {
				return err
			}
		}
		for slot, g := range data.Groups {
			row, err := deterministic.Marshal(g)
			if err != nil {
				return err
			}
			if err := b.put(groupKey(ks, logical, uint32(slot), ts), row); err != nil {
				return err
			}
			h.groups = append(h.groups, ts)
		}
		data.History, data.Groups = nil, nil
		var err error
		h.data, err = deterministic.Marshal(data)
		if err != nil {
			return err
		}
	default:
		return errCorrupt
	}
	prefix := h.eventPrefix(ks, logical)
	for i, e := range events {
		if err := ctx.Err(); err != nil {
			return err
		}
		var pos []byte
		if h.generation == 0 {
			pos = binary.BigEndian.AppendUint32(nil, h.position)
		}
		row, err := deterministic.MarshalAppend(pos, e)
		if err != nil {
			return err
		}
		if h.generation == 0 {
			h.eventBytes += uint32(len(row) - len(pos))
		} else {
			h.eventBytes += uint32(fieldBytes(len(row)))
		}
		if h.generation == 0 {
			h.position = h.eventBytes
		}
		if err := b.put(binary.BigEndian.AppendUint64(prefix, h.first+uint64(i)), row); err != nil {
			return err
		}
	}
	return b.put(key, h.encode())
}
