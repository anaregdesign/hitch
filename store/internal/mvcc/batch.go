package mvcc

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sort"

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
	latestVersion(ctx context.Context, keyspace string, key []byte, timestamp uint64) (version, error)
}

type snapshotReader struct {
	*tarp.Snapshot
}

func (r snapshotReader) latestVersion(ctx context.Context, keyspace string, key []byte, timestamp uint64) (version, error) {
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
	clear(s.ops)
	s.ops = s.ops[:0]
}

type overlayEntry struct {
	value   []byte
	deleted bool
}

// frameIndex belongs to one batch only. Once published it is immutable and
// shared until the last view closes, without pinning other frames or a DB.
type frameIndex struct {
	records  map[string]overlayEntry
	versions map[string][]version // increasing commit timestamp per key
	work     []string             // recovery and Outbox keys, including deletes, sorted at publication
}

type batchOverlayView struct {
	base    *tarp.Snapshot
	pending []frameIndex
	frameIndex
}

func newBatchOverlayView(base *tarp.Snapshot) *batchOverlayView {
	return &batchOverlayView{
		base: base,
		frameIndex: frameIndex{
			records:  make(map[string]overlayEntry),
			versions: make(map[string][]version),
		},
	}
}

func (v *batchOverlayView) GetContext(ctx context.Context, key []byte) ([]byte, error) {
	item, ok := v.records[string(key)]
	for i := len(v.pending) - 1; !ok && i >= 0; i-- {
		item, ok = v.pending[i].records[string(key)]
	}
	if !ok {
		return v.base.GetContext(ctx, key)
	}
	if item.deleted {
		return nil, tarp.ErrNotFound
	}
	return bytes.Clone(item.value), nil
}

func (f frameIndex) latest(prefix string, timestamp uint64) version {
	versions := f.versions[prefix]
	n := len(versions)
	if n > 0 && versions[n-1].timestamp > timestamp {
		n = sort.Search(n, func(i int) bool { return versions[i].timestamp > timestamp })
	}
	if n == 0 {
		return version{}
	}
	return versions[n-1]
}

func (v *batchOverlayView) latestVersion(ctx context.Context, keyspace string, key []byte, timestamp uint64) (version, error) {
	prefix := string(orderedKey(versionFamily, keyspace, key))
	best := v.latest(prefix, timestamp)
	// A delayed resolution can insert an older version. Compare timestamps
	// across frames and the pinned base, even when a newer frame has a hit.
	for i := len(v.pending) - 1; i >= 0 && best.timestamp < timestamp; i-- {
		if candidate := v.pending[i].latest(prefix, timestamp); candidate.timestamp > best.timestamp {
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
	if best.timestamp >= fromBase.timestamp {
		return best, nil
	}
	return fromBase, nil
}

func (v *batchOverlayView) applyStaged(ops []stagedOp) {
	for _, op := range ops {
		key := string(op.key)
		if len(key) > 0 && (key[0] == workFamily || key[0] == outboxFamily) {
			if _, seen := v.records[key]; !seen {
				v.work = append(v.work, key)
			}
		}
		v.records[key] = overlayEntry{value: op.value, deleted: op.delete}
		if op.delete {
			continue
		}
		if len(op.key) > 8 && op.key[0] == versionFamily && len(op.value) > 0 {
			prefix := string(op.key[:len(op.key)-8])
			ts := binary.BigEndian.Uint64(op.key[len(op.key)-8:])
			ver := version{timestamp: ts, value: op.value[1:], deleted: op.value[0] == 1}
			existing := v.versions[prefix]
			n := len(existing)
			if n == 0 || existing[n-1].timestamp < ts {
				v.versions[prefix] = append(existing, ver)
				continue
			}
			i := sort.Search(n, func(i int) bool { return existing[i].timestamp >= ts })
			if existing[i].timestamp == ts {
				existing[i] = ver
			} else {
				v.versions[prefix] = slices.Insert(existing, i, ver)
			}
		}
	}
}

func isBatchableKind(raw []byte) bool {
	if len(raw) == 0 {
		return true
	}
	switch raw[1] {
	case onePhase, prewrite, finish, resolve, recoveryComplete, batchResolve, batchRecoveryComplete, advanceReadFloor, messageUpdate:
		return true
	default:
		return false
	}
}

// ApplyBatch evaluates a contiguous slice of committed Raft commands in order,
// publishing bounded groups to the replica persistence worker.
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

	if err := m.persist.status(); err != nil {
		return nil, err
	}
	outcomes := make([][]byte, len(entries))
	workState := m.state

	var (
		pending  []stagedOp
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
		index := overlay.frameIndex
		closeBase()
		slices.Sort(index.work)
		if err := m.publishFrame(workState, pending, index); err != nil {
			return err
		}
		pending = nil
		dirty = false
		return nil
	}

	ensureOverlay := func() error {
		if overlay != nil {
			return nil
		}
		view, err := m.appliedView()
		if err != nil {
			return err
		}
		baseSnap = view.base
		overlay = view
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
		// A frame carries one wakeup hint. Give each partition change
		// its own publication boundary, without waiting for persistence.
		// The worker can still group adjacent frames in one Tarp write.
		isMessage := len(raw) != 0 && raw[1] == messageUpdate
		barrier := !isBatchableKind(raw)
		if isMessage || barrier {
			if err := flushPending(); err != nil {
				return nil, err
			}
		}
		if barrier {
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
			next = workState.rejected(next, failure)
		}
		next.lastOutcome = outcome
		encodedState := next.encode()

		// Retain only payload sizes in plan. The last state is emitted once.
		// Validate a fresh frame again after flushing. Oversized entries must
		// stop apply before any volatile ACK escapes.
		frame := stateFrame{ops: staging.ops, state: encodedState}
		if !frame.fits(&plan) {
			if !dirty {
				return nil, fmt.Errorf("Raft index %d cannot fit in a Tarp batch", index)
			}
			if err := flushPending(); err != nil {
				return nil, err
			}
			if err := ensureOverlay(); err != nil {
				return nil, err
			}
			if !frame.fits(&plan) {
				return nil, fmt.Errorf("Raft index %d cannot fit in a Tarp batch", index)
			}
		}

		if keepWrites && len(staging.ops) > 0 {
			pending = append(pending, staging.ops...)
			overlay.applyStaged(staging.ops)
		}
		workState = next
		outcomes[i] = bytes.Clone(outcome)
		dirty = true
		if isMessage {
			if err := flushPending(); err != nil {
				return nil, err
			}
		}
	}

	if err := flushPending(); err != nil {
		return nil, err
	}
	return outcomes, nil
}

func (m *Machine) evaluateBatched(batch txnWrites, next *state, view mvccReader, kind byte, payload []byte) (proto.Message, error) {
	payload, admissionErr := admissionTime(next, kind, payload)
	if admissionErr != nil {
		return nil, admissionErr
	}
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
	case messageUpdate:
		return nil, m.applyMessageWithView(batch, next, view, payload)
	default:
		return nil, errCorrupt
	}
}
