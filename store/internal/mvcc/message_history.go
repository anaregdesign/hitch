package mvcc

import (
	"context"
	"encoding/binary"

	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/tarp"
)

// A replacement owns exactly the event prefix, Group and producer versions that
// became unreachable at this commit. Their rows live as long as the old
// head can be selected by a backup. GC advances a durable cursor through
// these rows only when the replacing timestamp is below the read floor.
type messageHistory struct {
	cursor, events uint32
	payload        uint32 // upper bound on bytes in the retired rows
	slots          []uint32
	head           []byte
}

const (
	historyHeader = 16
	// The one producer table per Topic uses the first slot outside the
	// Group range. Both kinds of references share a single paged GC cursor.
	progressSlot = maxGroups
)

func (r messageHistory) count() uint32 { return r.events + uint32(len(r.slots)) }

func (r messageHistory) encode() []byte {
	b := make([]byte, 0, historyHeader+4*len(r.slots)+len(r.head))
	b = binary.BigEndian.AppendUint32(b, r.cursor)
	b = binary.BigEndian.AppendUint32(b, r.events)
	b = binary.BigEndian.AppendUint32(b, r.payload)
	b = binary.BigEndian.AppendUint32(b, uint32(len(r.slots)))
	for _, slot := range r.slots {
		b = binary.BigEndian.AppendUint32(b, slot)
	}
	return append(b, r.head...)
}

func parseHistory(raw []byte) (messageHistory, error) {
	var r messageHistory
	if len(raw) < historyHeader {
		return r, errCorrupt
	}
	r.cursor = binary.BigEndian.Uint32(raw)
	r.events = binary.BigEndian.Uint32(raw[4:])
	r.payload = binary.BigEndian.Uint32(raw[8:])
	n := int(binary.BigEndian.Uint32(raw[12:]))
	if n > maxGroups+1 || len(raw) < historyHeader+4*n+headHeader || r.payload > 2*messaging.MaxRetentionBytes ||
		r.events > messaging.MaxRetentionBytes/minEventBytes {
		return r, errCorrupt
	}
	r.slots = make([]uint32, n)
	for i := range r.slots {
		r.slots[i] = binary.BigEndian.Uint32(raw[historyHeader+4*i:])
		if r.slots[i] > progressSlot {
			return r, errCorrupt
		}
	}
	r.head = raw[historyHeader+4*n:]
	if r.cursor > r.count() {
		return r, errCorrupt
	}
	return r, nil
}

func (r messageHistory) replace(batch txnWrites, ks string, key []byte, family byte, h messageHead) error {
	if len(r.head) > 0 {
		if len(r.head) < headHeader || binary.BigEndian.Uint64(r.head) >= h.revision {
			return errCorrupt
		}
		prior := priorTopicFamily
		if family == outboxFamily {
			prior = priorOutboxFamily
		}
		batch.Put(keyedTimestamp(prior, ks, key, h.revision), r.encode())
	}
	addr := addressKey(family, ks, key)
	if family == outboxFamily && h.first == h.next {
		batch.Delete(addr)
	} else {
		batch.Put(addr, h.encode())
	}
	return nil
}

// Allow one head operation and charge the longest possible suffix for
// its dependent rows. A large trim resumes at the same history key.
func (r messageHistory) page(key []byte, rows, keyBytes int) (stop uint32, cost int) {
	rows = min(rows, keyBytes/(len(key)+8)) - 1
	if rows < 0 {
		return r.cursor, 0
	}
	n := min(rows, int(r.count()-r.cursor))
	return r.cursor + uint32(n), (n + 1) * (len(key) + 8)
}

// The proposed end is absolute. Replaying an already applied page, even
// after a partial reclamation, cannot consume another page of work.
func (r messageHistory) prune(ctx context.Context, v *tarp.Snapshot, batch *tarp.WriteBatch, key, address []byte, stop uint32) (uint64, error) {
	if stop > r.count() {
		return 0, ErrInvalid
	}
	if stop <= r.cursor && r.count() != 0 {
		return 0, nil
	}
	ks, logical, ok := SplitPhysicalPosition(address)
	if !ok {
		return 0, errCorrupt
	}
	h, err := parseHead(r.head, key[0] == priorTopicFamily)
	if err != nil || uint64(r.events) > h.next-h.first || h.revision >= binary.BigEndian.Uint64(key[len(key)-8:]) {
		return 0, errCorrupt
	}
	prefix := h.eventPrefix(ks, logical)
	var reclaimed uint64
	for ; r.cursor < stop; r.cursor++ {
		var row []byte
		if r.cursor < r.events {
			row = binary.BigEndian.AppendUint64(prefix, h.first+uint64(r.cursor))
		} else {
			slot := r.slots[r.cursor-r.events]
			switch {
			case slot == progressSlot && h.progressRevision != 0:
				row = keyedTimestamp(producerFamily, ks, logical, h.progressRevision)
			case int(slot) < len(h.groups):
				row = groupKey(ks, logical, slot, h.groups[slot])
			default:
				return 0, errCorrupt
			}
		}
		value, err := lookup(ctx, v, row)
		if err != nil {
			return 0, err
		}
		if value == nil {
			return 0, errCorrupt
		}
		batch.Delete(row)
		reclaimed += uint64(8 + len(row) + len(value))
	}
	if r.cursor < r.count() {
		batch.Put(key, r.encode())
	} else {
		batch.Delete(key)
		reclaimed += uint64(8 + len(key) + historyHeader + 4*len(r.slots) + len(r.head))
	}
	return reclaimed, nil
}
