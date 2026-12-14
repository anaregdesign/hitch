package mvcc

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	compactPrimaryVersion = 2
	maxTerminalChanges    = 256
)

func PhaseSealCommand(target *cluster.ShardTarget, through uint64) ([]byte, error) {
	if through == 0 || validateTarget(target) != nil {
		return nil, ErrInvalid
	}
	return command(sealPhases, binary.BigEndian.AppendUint64(nil, through), target)
}

func (m *Machine) PhaseFloor() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state.phaseFloor
}

func (m *Machine) applyPhaseSeal(next *state, raw []byte) error {
	if len(raw) < 8 {
		return errCorrupt
	}
	through := binary.BigEndian.Uint64(raw)
	target := new(cluster.ShardTarget)
	if err := unmarshalCommand(raw[8:], target); err != nil {
		return err
	}
	if err := m.checkActiveTarget(target); err != nil {
		return err
	}
	if through == 0 {
		return ErrInvalid
	}
	if through <= next.phaseFloor {
		return nil
	}
	// Conservative drain: do not seal even if the remaining work might all
	// be newer. This check is in the same apply order as prewrites and moves.
	if next.intents != 0 {
		return ErrPending
	}
	view, err := m.persistedSnapshot()
	if err != nil {
		return err
	}
	defer view.Close()
	for _, err := range view.KeysRange(context.Background(),
		workBound(m.bounds.Start, workFamily), workBound(m.bounds.End, workFamily+1)) {
		if err != nil {
			return err
		}
		return ErrPending
	}
	next.phaseFloor = through
	return nil
}

type keyDecision struct {
	commit, minimum, observed uint64
	hash                      [32]byte
}

func decodeKeyDecision(raw []byte) (keyDecision, error) {
	var d keyDecision
	if len(raw) == 49 && raw[0] == 1 {
		d.commit, d.minimum = binary.BigEndian.Uint64(raw[1:]), binary.BigEndian.Uint64(raw[9:])
		copy(d.hash[:], raw[17:])
		return d, nil
	}
	if len(raw) < 11 || raw[0] != 2 {
		return d, errCorrupt
	}
	d.observed = binary.BigEndian.Uint64(raw[1:])
	raw = raw[8:]
	var n, k int
	d.commit, n = binary.Uvarint(raw[1:])
	if n <= 0 {
		return d, errCorrupt
	}
	d.minimum, k = binary.Uvarint(raw[1+n:])
	if k <= 0 || len(raw)-1-n-k != len(d.hash) || d.commit == 0 || d.minimum == 0 {
		return d, errCorrupt
	}
	copy(d.hash[:], raw[1+n+k:])
	return d, nil
}

func primaryDecisionTimestamp(p *primaryRecord) uint64 {
	if commit := p.status.GetCommitted(); commit != nil {
		return commit.CommitTs
	}
	if p.txn.GetStartTs() != 0 {
		return p.txn.StartTs
	}
	return p.minimum
}

func encodeCompactPrimary(p *primaryRecord) ([]byte, error) {
	raw := binary.BigEndian.AppendUint64([]byte{compactPrimaryVersion, p.mode}, p.observedAt)
	if p.mode == onePhaseMode {
		raw = append(raw, p.requestHash[:]...)
	}
	for _, field := range []proto.Message{p.txn, p.status} {
		data, err := deterministic.Marshal(field)
		if err != nil {
			return nil, err
		}
		raw = appendField(raw, data)
	}
	if p.mode == twoPhaseMode && p.status.GetCommitted() != nil {
		// Prepared replays still compare the exact normalized manifest.
		return deterministic.MarshalAppend(raw, p.manifest)
	}
	if p.txn.GetStartTs() == 0 && p.status.GetCommitted() == nil {
		raw = binary.AppendUvarint(raw, p.minimum)
	}
	return raw, nil
}

func decodeCompactPrimary(raw []byte) (*primaryRecord, error) {
	if len(raw) < 10 || raw[1] > twoPhaseMode {
		return nil, errCorrupt
	}
	p := &primaryRecord{mode: raw[1], txn: new(cluster.TxnRef), status: new(cluster.PrimaryStatus)}
	p.observedAt = binary.BigEndian.Uint64(raw[2:])
	raw = raw[10:]
	if p.mode == onePhaseMode {
		if len(raw) < len(p.requestHash) {
			return nil, errCorrupt
		}
		copy(p.requestHash[:], raw)
		raw = raw[len(p.requestHash):]
	}
	for _, field := range []proto.Message{p.txn, p.status} {
		value, tail, ok := readField(raw)
		if !ok || proto.Unmarshal(value, field) != nil {
			return nil, errCorrupt
		}
		raw = tail
	}
	if p.status.GetCommitted() == nil && p.status.GetRolledBack() == nil {
		return nil, errCorrupt
	}
	if p.mode == twoPhaseMode && p.status.GetCommitted() != nil {
		p.manifest = new(cluster.PrimaryPrewrite)
		if err := proto.Unmarshal(raw, p.manifest); err != nil || len(p.manifest.ParticipantKeys) == 0 {
			return nil, errCorrupt
		}
	} else if p.txn.GetStartTs() == 0 && p.status.GetCommitted() == nil {
		minimum, n := binary.Uvarint(raw)
		if n <= 0 || n != len(raw) {
			return nil, errCorrupt
		}
		p.minimum = minimum
	} else if len(raw) != 0 {
		return nil, errCorrupt
	}
	return p, nil
}

type terminalRewrite struct {
	original int
	compact  []byte // nil means the row has no remaining semantic use.
	changed  bool
}

func planTerminalRow(ctx context.Context, view *tarp.Snapshot, key []byte, floor, now uint64) (terminalRewrite, bool, error) {
	raw, err := lookup(ctx, view, key)
	if err != nil || raw == nil {
		return terminalRewrite{}, true, err
	}
	r := terminalRewrite{original: len(raw)}
	switch key[0] {
	case decidedFamily:
		d, err := decodeKeyDecision(raw)
		if err != nil {
			return r, false, err
		}
		if d.commit != 0 {
			if raw[0] == 2 {
				r.changed = d.observed != 0 && now >= d.observed && now-d.observed >= receiptMillis
				return r, true, nil
			}
			header := binary.BigEndian.AppendUint64([]byte{2}, now)
			r.compact = append(binary.AppendUvarint(binary.AppendUvarint(header, d.commit), d.minimum), d.hash[:]...)
			r.changed = true
			return r, true, nil
		}
	case primaryFamily:
		p, err := decodePrimary(raw)
		if err != nil || !bytes.Equal(key, primaryKey(p.txn)) {
			return r, false, errors.Join(err, errCorrupt)
		}
		if primaryDecisionTimestamp(p) > floor {
			return r, false, nil
		}
		if p.status.GetCommitted() == nil && p.status.GetRolledBack() == nil {
			return r, true, nil
		}
		if p.txn.GetStartTs() != 0 {
			work, err := lookup(ctx, view, workKey(p.txn))
			if err != nil || work != nil {
				return r, true, err
			}
		}
		if raw[0] == compactPrimaryVersion {
			// observedAt is recorded by a sweep that already saw a terminal
			// decision. A late commit therefore still gets the entire window.
			expired := p.observedAt != 0 && now >= p.observedAt && now-p.observedAt >= receiptMillis
			fenced := p.txn.StartTs != 0 && p.txn.StartTs <= floor ||
				p.txn.StartTs == 0 && errors.Is(checkAdmission(now, p.txn), ErrOperationExpired)
			r.changed = expired && fenced
			return r, true, nil
		}
		p.observedAt = now
		r.compact, err = encodeCompactPrimary(p)
		// A full-width minimum can cost a few extra bytes. It must not
		// prevent us from recording the first post-decision observation.
		r.changed = true
		return r, true, err
	case resolvedFamily:
		if !bytes.Equal(raw, []byte{1}) {
			return r, false, errCorrupt
		}
	default:
		return r, false, errCorrupt
	}
	r.changed = len(r.compact) < r.original
	return r, true, nil
}

// A real UTC bound is a deployment assumption. A jump relative to this
// process's monotonic baseline is locally detectable, so suspend retirement
// until the clock returns within tolerance. Only the leader samples time.
var processClockBase = time.Now()
var errClockUncertain = errors.New("receipt retirement suspended: uncertain wall clock")

func retirementMillis(wall, expected int64) (uint64, error) {
	if wall <= 0 || expected <= 0 || wall-expected > maxClockErrorMillis || expected-wall > maxClockErrorMillis {
		return 0, errClockUncertain
	}
	return uint64(wall), nil
}

// PlanTerminalHistory scans one bounded page under a pinned view, using a
// certified Catalog floor. Apply rechecks each candidate in its current view.
func (m *Machine) PlanTerminalHistory(ctx context.Context, floor uint64, after []byte) (HistoryPage, error) {
	sample := time.Now()
	now, err := retirementMillis(sample.UnixMilli(), processClockBase.UnixMilli()+sample.Sub(processClockBase).Milliseconds())
	if err != nil {
		return HistoryPage{}, err
	}
	return m.planTerminalHistoryAt(ctx, floor, after, now)
}

func (m *Machine) planTerminalHistoryAt(ctx context.Context, floor uint64, after []byte, now uint64) (_ HistoryPage, err error) {
	m.mu.Lock()
	if m.db == nil || floor == 0 || floor > m.state.phaseFloor {
		m.mu.Unlock()
		return HistoryPage{}, ErrInvalid
	}
	target, bounds := m.target, m.bounds
	view, err := m.persistedSnapshot()
	m.mu.Unlock()
	if err != nil {
		return HistoryPage{}, err
	}
	defer func() { err = errors.Join(err, view.Close()) }()
	var candidates, last []byte
	var scanned, changed, valueBytes int
	var more bool
scan:
	for _, family := range [...]byte{decidedFamily, primaryFamily, resolvedFamily} {
		lower := splitSeedBound(family, family, bounds.Start)
		upper := splitSeedBound(family, family+1, bounds.End)
		if bytes.Compare(after, upper) >= 0 {
			continue
		}
		if bytes.Compare(after, lower) >= 0 {
			lower = append(bytes.Clone(after), 0)
		}
		for key, err := range view.KeysRange(ctx, lower, upper) {
			if err != nil {
				return HistoryPage{}, err
			}
			if scanned == maxHistoryPageRows || changed == maxTerminalChanges || valueBytes >= maxRecordSize ||
				len(candidates)+4+len(key) > maxHistoryKeyBytes {
				more = true
				break scan
			}
			keyTs, onePhaseReceipt, err := terminalKeyInRange(key, bounds)
			if err != nil {
				return HistoryPage{}, err
			}
			scanned++
			last = append(last[:0], key...)
			if !onePhaseReceipt && keyTs > floor {
				continue
			}
			r, belowFloor, err := planTerminalRow(ctx, view, key, floor, now)
			if err != nil {
				return HistoryPage{}, err
			}
			valueBytes += r.original
			if belowFloor && r.changed {
				candidates = appendField(candidates, key)
				changed++
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return HistoryPage{}, err
	}
	var page HistoryPage
	if more {
		page.Before = last
	}
	if changed != 0 {
		header, err := deterministic.Marshal(target)
		if err != nil {
			return HistoryPage{}, err
		}
		page.Command = appendField(binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64([]byte{commandVersion, pruneTerminal}, floor), now), header)
		page.Command = append(page.Command, candidates...)
	}
	return page, nil
}

func terminalKeyInRange(key []byte, bounds *cluster.PhysicalKeyRange) (uint64, bool, error) {
	if len(key) < minTimestampedKeyBytes ||
		(key[0] != primaryFamily && key[0] != decidedFamily && key[0] != resolvedFamily) {
		return 0, false, ErrInvalid
	}
	limit := maxTimestampedKeyBytes
	if key[0] == primaryFamily {
		limit = maxPrimaryKeyBytes
	}
	if len(key) > limit {
		return 0, false, ErrInvalid
	}
	address, suffix, err := splitOrderedRecordKey(key)
	if err != nil {
		return 0, false, ErrInvalid
	}
	var keyTs uint64
	var onePhaseReceipt bool
	switch {
	case len(suffix) == 8:
		keyTs = binary.BigEndian.Uint64(suffix)
		if keyTs == 0 {
			return 0, false, ErrInvalid
		}
	case key[0] == primaryFamily && len(suffix) == onePhasePrimarySuffixBytes && suffix[0] == onePhasePrimarySuffixTag:
		onePhaseReceipt = true
	default:
		return 0, false, ErrInvalid
	}
	if !Contains(bounds, address) {
		return 0, false, ErrWrongShard
	}
	return keyTs, onePhaseReceipt, nil
}

func (m *Machine) applyTerminalPrune(batch *tarp.WriteBatch, next *state, data []byte) (*wrapperspb.UInt64Value, error) {
	if len(data) < 16 {
		return nil, errCorrupt
	}
	floor := binary.BigEndian.Uint64(data)
	now := binary.BigEndian.Uint64(data[8:])
	header, raw, ok := readField(data[16:])
	if !ok || len(raw) == 0 || len(raw) > maxHistoryKeyBytes || floor == 0 || floor > next.phaseFloor {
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
	var previous []byte
	var reclaimed uint64
	var valueBytes int
	for count := 0; len(raw) != 0; count++ {
		key, rest, ok := readField(raw)
		raw = rest
		if !ok || count >= maxTerminalChanges || (previous != nil && bytes.Compare(previous, key) >= 0) {
			return nil, ErrInvalid
		}
		keyTs, onePhaseReceipt, err := terminalKeyInRange(key, m.bounds)
		if err != nil {
			return nil, err
		}
		if !onePhaseReceipt && keyTs > floor {
			return nil, ErrInvalid
		}
		previous = key
		if valueBytes >= maxRecordSize {
			break // An intervening apply grew a candidate; revisit next sweep.
		}
		r, belowFloor, err := planTerminalRow(context.Background(), view, key, floor, now)
		if err != nil {
			return nil, err
		}
		if !belowFloor {
			return nil, ErrInvalid
		}
		valueBytes += r.original
		if !r.changed {
			continue
		}
		reclaimed += uint64(max(0, r.original-len(r.compact)))
		if r.compact == nil {
			next.retiredThrough = max(next.retiredThrough, floor)
			next.replayTime = max(next.replayTime, now)
			batch.Delete(key)
			reclaimed += uint64(8 + len(key))
		} else {
			batch.Put(key, r.compact)
		}
	}
	return wrapperspb.UInt64(reclaimed), nil
}
