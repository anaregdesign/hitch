package mvcc

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	maxHistoryPageRows = 1024
	maxHistoryDeletes  = 128
	maxHistoryValues   = 8 << 20 // At most one additional candidate to detect crossing.
	maxHistoryKeyBytes = 256 << 10
)

// ReadFloorCommand carries a timestamp already allocated by the Catalog in
// this incarnation. It is an internal maintenance command, never an RPC input.
func ReadFloorCommand(target *cluster.ShardTarget, timestamp uint64) ([]byte, error) {
	if timestamp == 0 || validateTarget(target) != nil {
		return nil, ErrInvalid
	}
	return command(advanceReadFloor, binary.BigEndian.AppendUint64(nil, timestamp), target)
}

func (m *Machine) applyReadFloor(next *state, payload []byte) error {
	if len(payload) < 8 {
		return errCorrupt
	}
	floor := binary.BigEndian.Uint64(payload)
	target := new(cluster.ShardTarget)
	if err := unmarshalCommand(payload[8:], target); err != nil {
		return err
	}
	if floor == 0 {
		return ErrInvalid
	}
	if err := m.checkActiveTarget(target); err != nil {
		return err
	}
	next.readFloor = max(next.readFloor, floor)
	next.readFence = max(next.readFence, next.readFloor)
	return nil
}

type HistoryPage struct {
	Command []byte
	Before  []byte // Exclusive encoded cursor; nil after one complete pass.
}

func (m *Machine) PlanHistory(ctx context.Context, before []byte) (_ HistoryPage, err error) {
	if err := ctx.Err(); err != nil {
		return HistoryPage{}, err
	}
	m.mu.Lock()
	if m.db == nil {
		m.mu.Unlock()
		return HistoryPage{}, tarp.ErrClosed
	}
	target, bounds, floor, sealed := m.target, m.bounds, m.state.readFloor, m.state.phaseFloor
	view, err := m.persistedSnapshot()
	m.mu.Unlock()
	if err != nil {
		return HistoryPage{}, err
	}
	defer func() { err = errors.Join(err, view.Close()) }()
	if floor == 0 {
		return HistoryPage{}, nil
	}
	family := versionFamily
	if len(before) > 0 && (before[0] == priorTopicFamily || before[0] == priorOutboxFamily) {
		family = before[0]
	}
	lower := splitSeedBound(family, family, bounds.Start)
	upper := splitSeedBound(family, family+1, bounds.End)
	if bytes.Compare(lower, before) < 0 && bytes.Compare(before, upper) < 0 {
		upper = before
	}
	var prefix, last, candidates []byte
	var scanned, deletes, valueBytes, privateKeys int
	var anchor uint64
	var more bool
	for key, err := range view.KeysRange(ctx, lower, upper, tarp.WithReverse()) {
		if err != nil {
			return HistoryPage{}, err
		}
		if scanned == maxHistoryPageRows || deletes == maxHistoryDeletes || valueBytes >= maxHistoryValues || len(candidates)+4+len(key) > maxHistoryKeyBytes {
			more = true
			break
		}
		if len(key) < minTimestampedKeyBytes || len(key) > maxTimestampedKeyBytes {
			return HistoryPage{}, errCorrupt
		}
		scanned++
		last = append(last[:0], key...)
		stamp := binary.BigEndian.Uint64(key[len(key)-8:])
		if stamp == 0 {
			return HistoryPage{}, errCorrupt
		}
		if stamp >= floor {
			continue
		}
		if family != versionFamily {
			value, err := lookup(ctx, view, key)
			if err != nil {
				return HistoryPage{}, err
			}
			retired, err := parseHistory(value)
			if err != nil {
				return HistoryPage{}, err
			}
			stop, cost := retired.page(key, maxHistoryDeletes-deletes, maxHistoryKeyBytes-privateKeys)
			if cost > 0 && (retired.count() == 0 || stop > retired.cursor) {
				valueBytes += len(value) + int(retired.payload)
				candidates = binary.BigEndian.AppendUint32(appendField(candidates, key), stop)
				privateKeys += cost
				deletes += 1 + int(stop-retired.cursor)
			}
			if cost == 0 || stop < retired.count() {
				last = append(last, 0) // Revisit the same before-image.
				more = true
				break
			}
			continue
		}
		if current := key[:len(key)-8]; !bytes.Equal(current, prefix) {
			prefix = append(prefix[:0], current...)
			anchor, err = historyAnchor(ctx, view, prefix, floor)
			if err != nil {
				return HistoryPage{}, err
			}
		}
		retire := stamp < anchor
		if stamp == anchor {
			address, err := physicalRecordKey(key)
			if err != nil {
				return HistoryPage{}, err
			}
			idx, err := lookup(ctx, view, append([]byte{indexFamily}, address...))
			if err != nil {
				return HistoryPage{}, err
			}
			retire = deleteIndexStamp(idx, stamp) || (idx == nil && stamp <= sealed)
		}
		if retire {
			value, err := lookup(ctx, view, key)
			if err != nil {
				return HistoryPage{}, err
			}
			valueBytes += len(value)
			candidates = appendField(candidates, key)
			deletes++
		}
	}
	if err := ctx.Err(); err != nil {
		return HistoryPage{}, err
	}
	var page HistoryPage
	if more {
		page.Before = bytes.Clone(last)
	} else if m.policy != nil {
		switch family {
		case versionFamily:
			page.Before = []byte{priorOutboxFamily}
		case priorOutboxFamily:
			page.Before = []byte{priorTopicFamily}
		}
	}
	if deletes != 0 {
		header, err := deterministic.Marshal(target)
		if err != nil {
			return HistoryPage{}, err
		}
		page.Command = appendField(binary.BigEndian.AppendUint64([]byte{commandVersion, pruneHistory}, floor), header)
		page.Command = append(page.Command, candidates...)
	}
	return page, nil
}

// historyAnchor finds the greatest version (including a tombstone) not
// newer than the floor, without loading its value.
func historyAnchor(ctx context.Context, view *tarp.Snapshot, prefix []byte, floor uint64) (uint64, error) {
	end := prefixEnd(binary.BigEndian.AppendUint64(bytes.Clone(prefix), floor))
	for key, err := range view.KeysRange(ctx, prefix, end, tarp.WithReverse()) {
		if err != nil {
			return 0, err
		}
		if len(key) != len(prefix)+8 || !bytes.HasPrefix(key, prefix) {
			return 0, errCorrupt
		}
		return binary.BigEndian.Uint64(key[len(prefix):]), nil
	}
	return 0, ctx.Err()
}

func PrunedHistoryBytes(result []byte) (uint64, error) {
	decoded, err := decodeOutcome(result, new(wrapperspb.UInt64Value))
	return decoded.GetValue(), err
}

func (m *Machine) applyHistoryPrune(batch *tarp.WriteBatch, next *state, payload []byte) (*wrapperspb.UInt64Value, error) {
	if len(payload) < 8 {
		return nil, errCorrupt
	}
	floor := binary.BigEndian.Uint64(payload)
	header, raw, ok := readField(payload[8:])
	if !ok || len(raw) == 0 || len(raw) > maxHistoryKeyBytes || floor == 0 || floor > next.readFloor {
		return nil, ErrInvalid
	}
	target := new(cluster.ShardTarget)
	if err := unmarshalCommand(header, target); err != nil {
		return nil, err
	}
	if err := m.checkActiveTarget(target); err != nil {
		return nil, err
	}
	view, err := m.persistedSnapshot()
	if err != nil {
		return nil, err
	}
	defer view.Close()
	ctx := context.Background()
	var reclaimed, anchor uint64
	var valueBytes, privateDeletes, privateKeys int
	var previous, prefix []byte
	for count := 0; len(raw) != 0; count++ {
		if valueBytes >= maxHistoryValues {
			break
		}
		key, rest, ok := readField(raw)
		raw = rest
		if !ok || count >= maxHistoryDeletes || len(key) < minTimestampedKeyBytes || len(key) > maxTimestampedKeyBytes ||
			(key[0] != versionFamily && key[0] != priorTopicFamily && key[0] != priorOutboxFamily) || previous != nil && bytes.Compare(previous, key) <= 0 {
			return nil, ErrInvalid
		}
		address, err := physicalRecordKey(key)
		if err != nil || !Contains(m.bounds, address) {
			return nil, ErrWrongShard
		}
		previous = key
		stamp := binary.BigEndian.Uint64(key[len(key)-8:])
		if stamp == 0 || stamp >= floor {
			return nil, ErrInvalid
		}
		if key[0] != versionFamily {
			if len(raw) < 4 {
				return nil, ErrInvalid
			}
			stop := binary.BigEndian.Uint32(raw)
			raw = raw[4:]
			value, err := lookup(ctx, view, key)
			if err != nil {
				return nil, err
			}
			if value == nil {
				continue
			}
			retired, err := parseHistory(value)
			if err != nil {
				return nil, err
			}
			if stop <= retired.cursor && retired.count() != 0 {
				continue
			}
			limit, cost := retired.page(key, maxHistoryDeletes-privateDeletes, maxHistoryKeyBytes-privateKeys)
			if cost == 0 || stop > limit {
				return nil, ErrInvalid
			}
			privateDeletes += 1 + int(stop-retired.cursor)
			privateKeys += (1 + int(stop-retired.cursor)) * (len(key) + 8)
			valueBytes += len(value) + int(retired.payload)
			n, err := retired.prune(ctx, view, batch, key, address, stop)
			if err != nil {
				return nil, err
			}
			reclaimed += n
			continue
		}
		if current := key[:len(key)-8]; !bytes.Equal(current, prefix) {
			prefix = current
			anchor, err = historyAnchor(ctx, view, prefix, floor)
			if err != nil {
				return nil, err
			}
		}
		if stamp >= anchor {
			if stamp == anchor {
				n, err := retireDelete(ctx, view, batch, key, address, stamp, next.phaseFloor)
				if err != nil {
					return nil, err
				}
				reclaimed += n
			}
			continue
		}
		value, err := lookup(ctx, view, key)
		if err != nil {
			return nil, err
		}
		valueBytes += len(value)
		if value == nil {
			continue // An identical committed prune can be retried.
		}
		if len(value) == 0 || value[0] > 1 {
			return nil, errCorrupt
		}
		reclaimed += uint64(8 + len(key) + len(value))
		batch.Delete(key)
	}
	return wrapperspb.UInt64(reclaimed), nil
}

func deleteIndexStamp(idx []byte, stamp uint64) bool {
	return len(idx) == 9 && idx[0] == 0 && binary.BigEndian.Uint64(idx[1:]) == stamp
}

// A history reader below the floor already owns its immutable snapshot.
// Recheck the actual newest version and any intent in applied order. A
// delayed GC proposal cannot hide a recreate or a new provisional value.
func retireDelete(ctx context.Context, view *tarp.Snapshot, b *tarp.WriteBatch, key, address []byte, stamp, sealed uint64) (uint64, error) {
	idxKey := append([]byte{indexFamily}, address...)
	idx, err := lookup(ctx, view, idxKey)
	if err != nil || (idx != nil && !deleteIndexStamp(idx, stamp)) {
		return 0, err
	}
	value, err := lookup(ctx, view, key)
	if err != nil || !bytes.Equal(value, []byte{1}) {
		return 0, err
	}
	intent, err := lookup(ctx, view, append([]byte{intentFamily}, address...))
	if err != nil || intent != nil {
		return 0, err
	}
	prefix := key[:len(key)-8]
	newest, err := historyAnchor(ctx, view, prefix, ^uint64(0))
	if err != nil || newest != stamp {
		return 0, err
	}
	var reclaimed uint64
	if idx != nil {
		b.Delete(idxKey)
		reclaimed = uint64(8 + len(idxKey) + len(idx))
	}
	// Keep the tombstone as an anti-resurrection and transaction conflict
	// fence until old prewrites are sealed and all predecessors are gone.
	if stamp <= sealed {
		for _, err := range view.KeysRange(ctx, prefix, key) {
			return reclaimed, err
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		b.Delete(key)
		reclaimed += uint64(8 + len(key) + len(value))
	}
	return reclaimed, nil
}
