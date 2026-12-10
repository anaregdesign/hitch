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
	maxHistoryDeletes  = 16 // At most 8 MiB of version values read during apply.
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
	if err := checkTarget(target, m.target); err != nil {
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
	target, bounds, floor := m.target, m.bounds, m.state.readFloor
	view, err := m.db.Snapshot()
	m.mu.Unlock()
	if err != nil {
		return HistoryPage{}, err
	}
	defer func() { err = errors.Join(err, view.Close()) }()
	if floor == 0 {
		return HistoryPage{}, nil
	}
	lower := splitSeedBound(versionFamily, versionFamily, bounds.Start)
	upper := splitSeedBound(versionFamily, versionFamily+1, bounds.End)
	if bytes.Compare(lower, before) < 0 && bytes.Compare(before, upper) < 0 {
		upper = before
	}
	var prefix, last, candidates []byte
	var scanned, deletes int
	var anchor uint64
	var more bool
	for key, err := range view.KeysRange(ctx, lower, upper, tarp.WithReverse()) {
		if err != nil {
			return HistoryPage{}, err
		}
		if scanned == maxHistoryPageRows || deletes == maxHistoryDeletes || len(candidates)+4+len(key) > maxHistoryKeyBytes {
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
		if current := key[:len(key)-8]; !bytes.Equal(current, prefix) {
			prefix = append(prefix[:0], current...)
			anchor, err = historyAnchor(ctx, view, prefix, floor)
			if err != nil {
				return HistoryPage{}, err
			}
		}
		if stamp < anchor {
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
	if err := checkTarget(target, m.target); err != nil {
		return nil, err
	}
	view, err := m.db.Snapshot()
	if err != nil {
		return nil, err
	}
	defer view.Close()
	ctx := context.Background()
	var reclaimed, anchor uint64
	var previous, prefix []byte
	for count := 0; len(raw) != 0; count++ {
		key, rest, ok := readField(raw)
		raw = rest
		if !ok || count >= maxHistoryDeletes || len(key) < minTimestampedKeyBytes || len(key) > maxTimestampedKeyBytes ||
			key[0] != versionFamily || previous != nil && bytes.Compare(previous, key) <= 0 {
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
		if current := key[:len(key)-8]; !bytes.Equal(current, prefix) {
			prefix = current
			anchor, err = historyAnchor(ctx, view, prefix, floor)
			if err != nil {
				return nil, err
			}
		}
		if stamp >= anchor {
			continue
		}
		value, err := lookup(ctx, view, key)
		if err != nil {
			return nil, err
		}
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
