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
		if len(raw) < 9 {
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
		if len(item.Value) < 9 {
			return nil, errCorrupt
		}
		if binary.BigEndian.Uint64(item.Value) <= cut {
			return bytes.Clone(item.Value), nil
		}
		break
	}
	return nil, ctx.Err()
}

func (p *BackupExportPin) projectReservation(ctx context.Context, ks string, key, raw []byte) ([]byte, error) {
	reservation, err := lookup(ctx, p.snapshot, addressKey(reservedFamily, ks, key))
	if err != nil || reservation == nil {
		return raw, err
	}
	hold, err := loadIntent(ctx, p.snapshot, ks, key)
	if err != nil {
		return nil, err
	}
	if len(reservation) != 16 || hold == nil || hold.mutation == nil || p.policy == nil {
		return nil, errCorrupt
	}
	if hold.minimum > p.backupTs {
		return raw, nil
	}
	primary, err := readPrimary(ctx, hold.txn)
	if err != nil {
		return nil, err
	}
	if primary.GetRolledBack() != nil {
		return raw, nil
	}
	ts := primary.GetCommitted().GetCommitTs()
	if ts == 0 {
		return nil, &PendingIntentError{Transaction: proto.CloneOf(hold.txn), Key: bytes.Clone(key)}
	}
	if ts > p.backupTs {
		return raw, nil
	}
	prior, err := visibleVersion(ctx, p.snapshot, ks, key, hold.txn.StartTs)
	if err != nil {
		return nil, err
	}
	events, err := p.policy.Project(hold.txn, hold.mutation, nil, prior.timestamp != 0 && !prior.deleted, ts, binary.BigEndian.Uint64(reservation[8:]))
	if err != nil || len(events) == 0 || ts < hold.minimum {
		return nil, errCorrupt
	}
	q, err := decodeQueue(raw)
	if err != nil {
		return nil, err
	}
	q.PolicyDigest = p.policy.Fingerprint()
	q.Events = append(q.Events, events...)
	return deterministic.MarshalAppend(binary.BigEndian.AppendUint64(nil, ts), q)
}

func (p *BackupExportPin) visitMessages(ctx context.Context, visit func(*cluster.BackupRecord) error) error {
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
			if f == outboxFamily && p.hasIntents {
				raw, err = p.projectReservation(ctx, ks, key, raw)
				if err != nil {
					return err
				}
			}
			if len(raw) == 0 {
				continue
			}
			if len(raw) < 9 {
				return errCorrupt
			}
			rec := &cluster.BackupRecord{Keyspace: ks, LogicalKey: key, Value: bytes.Clone(raw[8:]), CommitTs: binary.BigEndian.Uint64(raw), PrivateFamily: uint32(f)}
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
	if f != 0 && f != uint32(topicFamily) && f != uint32(outboxFamily) {
		return ErrInvalid
	}
	if f == 0 {
		f = uint32(indexFamily)
	}
	return writeBackupRow(w, byte(f), PhysicalPosition(rec.GetKeyspace(), rec.GetLogicalKey()), rec.GetCommitTs(), rec.GetValue())
}

func validatePrivateBackup(f byte, address, value []byte) error {
	ks, key, ok := SplitPhysicalPosition(address)
	if !ok {
		return errCorrupt
	}
	if f == topicFamily {
		s := new(cluster.TopicPartitionState)
		if proto.Unmarshal(value, s) != nil || s.Topic.GetKeyspace() != ks || !bytes.Equal(contract.TopicAnchor(s.Topic), key) || uint64(len(s.History)) > s.Next {
			return errCorrupt
		}
		for i, event := range s.History {
			if len(event.EventId) != 32 || event.Offset != s.Next-uint64(len(s.History)-i) {
				return errCorrupt
			}
		}
		return nil
	}
	q := new(cluster.MessageQueue)
	if proto.Unmarshal(value, q) != nil || len(q.Events) == 0 || len(value) > messaging.MaxQueueBytes {
		return errCorrupt
	}
	for _, event := range q.Events {
		if !bytes.Equal(event.Publication.GetKey(), key) || len(event.EventId) != 32 || event.CommitTs == 0 {
			return errCorrupt
		}
	}
	return nil
}
