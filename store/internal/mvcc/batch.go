package mvcc

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

// BatchEntry is one committed Raft command passed to ApplyBatch.
type BatchEntry struct {
	Index uint64
	Data  []byte
}

type keyGetter interface {
	GetContext(ctx context.Context, key []byte) ([]byte, error)
}

type mvccReader interface {
	keyGetter
	latestVersion(ctx context.Context, keyspace uint32, key []byte, timestamp uint64) (version, error)
}

type snapshotReader struct {
	*tarp.Snapshot
}

func (r snapshotReader) latestVersion(ctx context.Context, keyspace uint32, key []byte, timestamp uint64) (version, error) {
	return visibleVersion(ctx, r.Snapshot, keyspace, key, timestamp)
}

type stagedOp struct {
	key    []byte
	value  []byte
	delete bool
}

type entryStaging struct {
	ops []stagedOp
}

func (s *entryStaging) Put(key, value []byte) {
	s.ops = append(s.ops, stagedOp{key: bytes.Clone(key), value: bytes.Clone(value)})
}

func (s *entryStaging) Delete(key []byte) {
	s.ops = append(s.ops, stagedOp{key: bytes.Clone(key), delete: true})
}

func (s *entryStaging) Reset() {
	s.ops = s.ops[:0]
}

type overlayEntry struct {
	value   []byte
	deleted bool
}

type batchOverlayView struct {
	base     *tarp.Snapshot
	records  map[string]overlayEntry
	versions map[string][]version
}

func newBatchOverlayView(base *tarp.Snapshot) *batchOverlayView {
	return &batchOverlayView{
		base:     base,
		records:  make(map[string]overlayEntry),
		versions: make(map[string][]version),
	}
}

func (v *batchOverlayView) GetContext(ctx context.Context, key []byte) ([]byte, error) {
	if item, ok := v.records[string(key)]; ok {
		if item.deleted {
			return nil, tarp.ErrNotFound
		}
		return bytes.Clone(item.value), nil
	}
	return v.base.GetContext(ctx, key)
}

func (v *batchOverlayView) latestVersion(ctx context.Context, keyspace uint32, key []byte, timestamp uint64) (version, error) {
	prefix := orderedKey(versionFamily, keyspace, key)
	var best version
	for _, candidate := range v.versions[string(prefix)] {
		if candidate.timestamp <= timestamp && candidate.timestamp >= best.timestamp {
			best = candidate
		}
	}
	if best.timestamp == timestamp && timestamp != 0 {
		return best, nil
	}
	fromBase, err := visibleVersion(ctx, v.base, keyspace, key, timestamp)
	if err != nil {
		return version{}, err
	}
	if best.timestamp > fromBase.timestamp {
		return best, nil
	}
	return fromBase, nil
}

func (v *batchOverlayView) applyStaged(ops []stagedOp) {
	for _, op := range ops {
		if op.delete {
			v.records[string(op.key)] = overlayEntry{deleted: true}
			continue
		}
		v.records[string(op.key)] = overlayEntry{value: op.value}
		if len(op.key) > 8 && op.key[0] == versionFamily && len(op.value) > 0 {
			prefix := string(op.key[:len(op.key)-8])
			ts := binary.BigEndian.Uint64(op.key[len(op.key)-8:])
			ver := version{timestamp: ts, value: op.value[1:], deleted: op.value[0] == 1}
			existing := v.versions[prefix]
			replaced := false
			for i := range existing {
				if existing[i].timestamp == ts {
					existing[i] = ver
					replaced = true
					break
				}
			}
			if !replaced {
				v.versions[prefix] = append(existing, ver)
			}
		}
	}
}

func isBatchableKind(raw []byte) bool {
	if len(raw) == 0 {
		return true
	}
	switch raw[1] {
	case onePhase, prewrite, finish, resolve, recoveryComplete, batchResolve, batchRecoveryComplete, advanceReadFloor:
		return true
	default:
		return false
	}
}

// ApplyBatch evaluates a contiguous slice of committed Raft commands in order,
// coalescing normal write/resolution commands into one atomic Tarp WriteBatch.
// Barrier commands (read fences, splits, compaction) flush any accumulated
// batch first and execute through the exact single-entry path.
func (m *Machine) ApplyBatch(entries []BatchEntry) ([][]byte, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return nil, tarp.ErrClosed
	}

	outcomes := make([][]byte, len(entries))
	workState := m.state

	var (
		batch    tarp.WriteBatch
		plan     tarp.WriteBatchSizer
		overlay  *batchOverlayView
		baseSnap *tarp.Snapshot
		dirty    bool
		staging  entryStaging
	)
	closeBase := func() {
		if baseSnap != nil {
			_ = baseSnap.Close()
			baseSnap = nil
			overlay = nil
		}
	}
	defer closeBase()

	flushPending := func() error {
		if !dirty {
			return nil
		}
		encodedState := workState.encode()
		batch.Put(stateKey, encodedState)
		if workState.intents != 0 {
			m.readMu.Lock()
			m.inFlightIntents = true
			m.readMu.Unlock()
		}
		if err := m.dbMetrics.Apply(m.db, &batch); err != nil {
			m.readMu.Lock()
			m.readIntents = m.readIntents || m.inFlightIntents
			m.inFlightIntents = false
			m.readMu.Unlock()
			return fmt.Errorf("publish applied index %d: %w", workState.applied, err)
		}
		m.readMu.Lock()
		m.publishState(workState)
		m.readMu.Unlock()
		batch.Reset()
		dirty = false
		closeBase()
		return nil
	}

	ensureOverlay := func() error {
		if overlay != nil {
			return nil
		}
		snap, err := m.db.Snapshot()
		if err != nil {
			return err
		}
		baseSnap = snap
		overlay = newBatchOverlayView(snap)
		plan = m.db.WriteBatchSizer()
		return nil
	}

	for i, entry := range entries {
		index, raw := entry.Index, entry.Data
		if index <= workState.applied {
			if index == workState.applied {
				outcomes[i] = bytes.Clone(workState.lastOutcome)
			}
			continue
		}
		if len(raw) != 0 && (len(raw) < 2 || len(raw) > MaxCommandBytes || raw[0] != commandVersion) {
			return nil, fmt.Errorf("unsupported state machine command")
		}
		if !isBatchableKind(raw) {
			if err := flushPending(); err != nil {
				return nil, err
			}
			closeBase()
			out, err := m.applyLocked(index, raw)
			if err != nil {
				return nil, err
			}
			outcomes[i] = out
			workState = m.state
			continue
		}
		if err := ensureOverlay(); err != nil {
			return nil, err
		}
		staging.Reset()
		next := workState
		next.applied = index
		var message proto.Message
		var failure error
		if len(raw) != 0 {
			message, failure = m.evaluateBatched(&staging, &next, overlay, raw[1], raw[2:])
		}
		outcome, err := marshalOutcome(message, failure)
		if err != nil {
			return nil, err
		}
		var durable durableFailure
		keepWrites := failure == nil || errors.As(failure, &durable)
		if !keepWrites {
			staging.Reset()
			next = workState
			next.applied = index
		}
		next.lastOutcome = outcome
		encodedState := next.encode()

		testPlan := plan
		var sizeErr error
		if keepWrites {
			for _, op := range staging.ops {
				if op.delete {
					sizeErr = testPlan.Add(uint64(len(op.key)), 0)
				} else {
					sizeErr = testPlan.Add(uint64(len(op.key)), uint64(len(op.value)))
				}
				if sizeErr != nil {
					break
				}
			}
		}
		if sizeErr == nil {
			sizeErr = testPlan.Add(uint64(len(stateKey)), uint64(len(encodedState)))
		}
		if dirty && sizeErr != nil {
			if err := flushPending(); err != nil {
				return nil, err
			}
			if err := ensureOverlay(); err != nil {
				return nil, err
			}
			testPlan = plan
			if keepWrites {
				for _, op := range staging.ops {
					if op.delete {
						_ = testPlan.Add(uint64(len(op.key)), 0)
					} else {
						_ = testPlan.Add(uint64(len(op.key)), uint64(len(op.value)))
					}
				}
			}
		} else {
			// Rebuild plan without stateKey since stateKey is emitted once on flush.
			testPlan = plan
			if keepWrites {
				for _, op := range staging.ops {
					if op.delete {
						_ = testPlan.Add(uint64(len(op.key)), 0)
					} else {
						_ = testPlan.Add(uint64(len(op.key)), uint64(len(op.value)))
					}
				}
			}
		}

		if keepWrites && len(staging.ops) > 0 {
			for _, op := range staging.ops {
				if op.delete {
					batch.Delete(op.key)
				} else {
					batch.Put(op.key, op.value)
				}
			}
			overlay.applyStaged(staging.ops)
		}
		plan = testPlan
		workState = next
		outcomes[i] = bytes.Clone(outcome)
		dirty = true
	}

	if err := flushPending(); err != nil {
		return nil, err
	}
	return outcomes, nil
}

func (m *Machine) evaluateBatched(batch txnWrites, next *state, view mvccReader, kind byte, payload []byte) (proto.Message, error) {
	switch kind {
	case onePhase:
		if len(payload) < 8 {
			return nil, errCorrupt
		}
		commitTs := binary.BigEndian.Uint64(payload[:8])
		request := new(cluster.ApplyRequest)
		if err := unmarshalCommand(payload[8:], request); err != nil {
			return nil, err
		}
		return m.applyOnePhaseWithView(batch, next, view, request, commitTs)
	case prewrite:
		request := new(cluster.PrewriteRequest)
		if err := unmarshalCommand(payload, request); err != nil {
			return nil, err
		}
		return m.applyPrewriteWithView(batch, next, view, request)
	case finish:
		if len(payload) < 1 || payload[0] > 1 {
			return nil, errCorrupt
		}
		request := new(cluster.FinishPrimaryRequest)
		if err := unmarshalCommand(payload[1:], request); err != nil {
			return nil, err
		}
		return m.applyFinishWithView(batch, next, view, request, payload[0] == 1)
	case resolve:
		return &cluster.ResolveLocksResponse{}, m.applyResolveWithView(batch, next, view, payload)
	case recoveryComplete:
		return nil, m.completeRecoveryWithView(batch, next, view, payload)
	case batchResolve, batchRecoveryComplete:
		return nil, m.applyTerminalBatchWithView(batch, next, view, kind, payload)
	case advanceReadFloor:
		return nil, m.applyReadFloor(next, payload)
	default:
		return nil, errCorrupt
	}
}
