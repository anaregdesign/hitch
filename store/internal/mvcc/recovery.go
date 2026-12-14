package mvcc

import (
	"bytes"
	"container/heap"
	"context"
	"iter"
	"slices"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/tarp"
)

const (
	workFamily     = byte('w')
	resolvedFamily = byte('r')
	maxRecovery    = 128
)

type RecoveryItem struct {
	Transaction *cluster.TxnRef
	Status      *cluster.PrimaryStatus
	// Keys contains the logical secondary keys from the durable manifest.
	Keys [][]byte
}

// SecondaryIntentItem groups secondary intent keys owned by this shard for one
// two-phase transaction so recovery can resolve orphan secondary intents even
// when the primary shard never recorded a manifest.
type SecondaryIntentItem struct {
	Transaction *cluster.TxnRef
	Keys        [][]byte
}

func intentBound(address []byte, unbounded byte) []byte {
	if address == nil {
		return []byte{unbounded}
	}
	return append([]byte{intentFamily}, address...)
}

// SecondaryIntentWork scans up to maxRecovery applied intents inside the
// shard's owned range and groups up to limit distinct secondary transactions.
func (m *Machine) SecondaryIntentWork(ctx context.Context, after []byte, limit int) ([]SecondaryIntentItem, []byte, error) {
	if limit < 1 || limit > maxRecovery ||
		(after != nil && (len(after) < 4 || len(after) > 1+MaxPhysicalKeyBytes || after[0] != intentFamily)) {
		return nil, nil, ErrInvalid
	}
	m.mu.Lock()
	if m.db == nil {
		m.mu.Unlock()
		return nil, nil, tarp.ErrClosed
	}
	if m.state.intents == 0 {
		m.mu.Unlock()
		return nil, nil, nil
	}
	lower := intentBound(m.bounds.GetStart(), intentFamily)
	upper := intentBound(m.bounds.GetEnd(), intentFamily+1)
	snapshot, err := m.persistedSnapshot()
	m.mu.Unlock()
	if err != nil {
		return nil, nil, err
	}
	defer snapshot.Close()
	if after != nil && bytes.Compare(after, lower) >= 0 {
		lower = append(bytes.Clone(after), 0)
	}
	if bytes.Compare(lower, upper) >= 0 {
		return nil, nil, nil
	}
	type txnGroupKey struct {
		keyspace string
		startTs  uint64
		primary  string
	}
	indexByTxn := make(map[txnGroupKey]int, limit)
	items := make([]SecondaryIntentItem, 0, limit)
	var cursor []byte
	scanned := 0
	for rawKey, err := range snapshot.KeysRange(ctx, lower, upper) {
		if err != nil {
			return nil, nil, err
		}
		if len(rawKey) < 4 || rawKey[0] != intentFamily {
			return nil, nil, errCorrupt
		}
		keyspace, logicalKey, ok := SplitPhysicalPosition(rawKey[1:])
		if !ok || len(logicalKey) == 0 {
			return nil, nil, errCorrupt
		}
		rawVal, err := snapshot.GetContext(ctx, rawKey)
		if err != nil {
			return nil, nil, err
		}
		intent, err := decodeIntent(rawVal, keyspace, logicalKey)
		if err != nil {
			return nil, nil, err
		}
		if bytes.Equal(logicalKey, intent.txn.PrimaryKey) {
			cursor = bytes.Clone(rawKey)
			scanned++
			if scanned == maxRecovery {
				return items, cursor, nil
			}
			continue
		}
		groupKey := txnGroupKey{
			keyspace: intent.txn.Keyspace,
			startTs:  intent.txn.StartTs,
			primary:  string(intent.txn.PrimaryKey),
		}
		if idx, exists := indexByTxn[groupKey]; exists {
			if len(items[idx].Keys) == MaxOperations {
				return items, cursor, nil
			}
			items[idx].Keys = append(items[idx].Keys, bytes.Clone(logicalKey))
		} else {
			if len(items) == limit {
				return items, cursor, nil
			}
			indexByTxn[groupKey] = len(items)
			items = append(items, SecondaryIntentItem{
				Transaction: intent.txn,
				Keys:        [][]byte{bytes.Clone(logicalKey)},
			})
		}
		cursor = bytes.Clone(rawKey)
		scanned++
		if scanned == maxRecovery {
			return items, cursor, nil
		}
	}
	return items, nil, nil
}

func workKey(txn *cluster.TxnRef) []byte {
	return keyedTimestamp(workFamily, txn.Keyspace, txn.PrimaryKey, txn.StartTs)
}

func resolutionKey(txn *cluster.TxnRef) []byte {
	return keyedTimestamp(resolvedFamily, txn.Keyspace, txn.PrimaryKey, txn.StartTs)
}

func workBound(address []byte, unbounded byte) []byte {
	if address == nil {
		return []byte{unbounded}
	}
	ks, key, _ := SplitPhysicalPosition(address)
	raw := orderedKey(workFamily, ks, key)
	return raw[:len(raw)-2]
}

// RecoveryWork scans at most limit outstanding primary records inside the
// currently applied range. A nonempty cursor continues strictly after the last
// visited record. Callers resume from the beginning after the last page.
func (m *Machine) RecoveryWork(ctx context.Context, after []byte, limit int) ([]RecoveryItem, []byte, error) {
	if limit < 1 || limit > maxRecovery || (after != nil && (len(after) > maxTimestampedKeyBytes || len(after) < minTimestampedKeyBytes || after[0] != workFamily)) {
		return nil, nil, ErrInvalid
	}
	// Capture the applied range and the matching base and frame indexes.
	// A producer waiting for persistence may hold mu throughout a slow sync.
	m.readMu.Lock()
	if m.db == nil {
		m.readMu.Unlock()
		return nil, nil, tarp.ErrClosed
	}
	lower := workBound(m.bounds.GetStart(), workFamily)
	upper := workBound(m.bounds.GetEnd(), workFamily+1)
	snapshot, err := m.appliedView()
	m.readMu.Unlock()
	if err != nil {
		return nil, nil, err
	}
	defer snapshot.base.Close()
	if after != nil && bytes.Compare(after, lower) >= 0 {
		lower = append(bytes.Clone(after), 0)
	}
	if bytes.Compare(lower, upper) >= 0 {
		return nil, nil, nil
	}
	var cursor []byte
	items := make([]RecoveryItem, 0, limit)
	for key, err := range snapshot.recoveryKeys(ctx, lower, upper) {
		if err != nil {
			return nil, nil, err
		}
		if len(items) == limit {
			return items, cursor, nil
		}
		primary := bytes.Clone(key)
		primary[0] = primaryFamily
		raw, err := snapshot.GetContext(ctx, primary)
		if err != nil {
			return nil, nil, err
		}
		record, err := decodePrimary(raw)
		if err != nil {
			return nil, nil, err
		}
		if record.mode != twoPhaseMode || !bytes.Equal(workKey(record.txn), key) || len(record.manifest.GetParticipantKeys()) == 0 {
			return nil, nil, errCorrupt
		}
		items = append(items, makeRecoveryItem(record))
		cursor = bytes.Clone(key)
	}
	return items, nil, nil
}

// One sorted run per pending frame. Equal keys take the newest frame's
// effect, including a tombstone that suppresses an older put or base row.
type workRun struct {
	keys  []string
	frame int
}

type workRuns []workRun

func (r workRuns) Len() int { return len(r) }
func (r workRuns) Less(i, j int) bool {
	a, b := r[i].keys[0], r[j].keys[0]
	return a < b || a == b && r[i].frame > r[j].frame
}
func (r workRuns) Swap(i, j int) { r[i], r[j] = r[j], r[i] }
func (r *workRuns) Push(x any)   { *r = append(*r, x.(workRun)) }
func (r *workRuns) Pop() any {
	last := len(*r) - 1
	out := (*r)[last]
	*r = (*r)[:last]
	return out
}

func (r *workRuns) take() (string, int) {
	key, frame := (*r)[0].keys[0], (*r)[0].frame
	for len(*r) > 0 && (*r)[0].keys[0] == key {
		head := &(*r)[0]
		if len(head.keys) == 1 {
			heap.Pop(r)
		} else {
			head.keys = head.keys[1:]
			heap.Fix(r, 0)
		}
	}
	return key, frame
}

// Seek each immutable run to the requested interval. A page holds at most
// maxPendingBatches heads and visits only the required prefix plus shadowed
// rows, bounded by maxPendingEntries. The durable iterator remains streaming.
func (v *batchOverlayView) recoveryKeys(ctx context.Context, lower, upper []byte) iter.Seq2[[]byte, error] {
	base := v.base.KeysRange(ctx, lower, upper)
	if len(v.pending) == 0 {
		return base
	}
	return func(yield func([]byte, error) bool) {
		var runs workRuns
		lo, hi := string(lower), string(upper)
		for i, frame := range v.pending {
			if len(frame.work) == 0 {
				continue
			}
			start, _ := slices.BinarySearch(frame.work, lo)
			end, _ := slices.BinarySearch(frame.work, hi)
			if start < end {
				runs = append(runs, workRun{keys: frame.work[start:end], frame: i})
			}
		}
		heap.Init(&runs)
		// Emit pending keys through the next base key, or all remaining
		// keys at EOF. Consume a matching base key even on a deletion.
		emit := func(through []byte) (shadowed, more bool) {
			for len(runs) > 0 && (through == nil || runs[0].keys[0] <= string(through)) {
				if err := ctx.Err(); err != nil {
					yield(nil, err)
					return false, false
				}
				key, frame := runs.take()
				if !v.pending[frame].records[key].deleted && !yield([]byte(key), nil) {
					return false, false
				}
				if key == string(through) {
					return true, true
				}
			}
			return false, true
		}
		for key, err := range base {
			if err != nil {
				yield(nil, err)
				return
			}
			shadowed, more := emit(key)
			if !more || !shadowed && !yield(key, nil) {
				return
			}
		}
		emit(nil)
	}
}

func makeRecoveryItem(record *primaryRecord) RecoveryItem {
	item := RecoveryItem{Transaction: record.txn, Status: record.status}
	for _, participant := range record.manifest.ParticipantKeys {
		if !bytes.Equal(participant, record.txn.PrimaryKey) {
			item.Keys = append(item.Keys, participant)
		}
	}
	return item
}

// FindRecoveryWork reads one currently owned, outstanding manifest from the
// same snapshot as its primary decision. A completed manifest has no work key.
func (m *Machine) FindRecoveryWork(ctx context.Context, target *cluster.ShardTarget, txn *cluster.TxnRef) (*RecoveryItem, error) {
	snapshot, err := m.primaryBatchView(target, []*cluster.TxnRef{txn}, true)
	if err != nil {
		return nil, err
	}
	defer snapshot.base.Close()
	return findRecoveryWork(ctx, snapshot, txn)
}

func findRecoveryWork(ctx context.Context, snapshot keyGetter, txn *cluster.TxnRef) (*RecoveryItem, error) {
	work, err := lookup(ctx, snapshot, workKey(txn))
	if err != nil || work == nil {
		return nil, err
	}
	record, err := loadPrimary(ctx, snapshot, txn)
	if err != nil {
		return nil, err
	}
	if record == nil || record.mode != twoPhaseMode || len(record.manifest.GetParticipantKeys()) == 0 {
		return nil, errCorrupt
	}
	item := makeRecoveryItem(record)
	return &item, nil
}

// TerminalPrimary returns an immutable decision already committed and applied
// for the exact transaction. A pending or absent decision requires the normal
// linearizable status path.
func (m *Machine) TerminalPrimary(ctx context.Context, target *cluster.ShardTarget, txn *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
	snapshot, err := m.primaryBatchView(target, []*cluster.TxnRef{txn}, false)
	if err != nil {
		return nil, err
	}
	defer snapshot.base.Close()
	return terminalPrimary(ctx, snapshot, txn)
}

func terminalPrimary(ctx context.Context, snapshot keyGetter, txn *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
	record, err := loadPrimary(ctx, snapshot, txn)
	if err != nil || record == nil {
		return nil, err
	}
	if record.status.GetCommitted() != nil || record.status.GetRolledBack() != nil {
		return record.status, nil
	}
	return nil, nil
}

func RecoveryCompleteCommand(target *cluster.ShardTarget, txn *cluster.TxnRef) ([]byte, error) {
	if err := validateTxn(target, txn); err != nil {
		return nil, err
	}
	return command(recoveryComplete, nil, &cluster.GetPrimaryStatusRequest{Target: target, Transaction: txn})
}

func (m *Machine) completeRecovery(batch *tarp.WriteBatch, next *state, raw []byte) error {
	snapshot, err := m.persistedSnapshot()
	if err != nil {
		return err
	}
	defer snapshot.Close()
	return m.completeRecoveryWithView(batch, next, snapshotReader{snapshot}, raw)
}

func (m *Machine) completeRecoveryWithView(batch txnWrites, next *state, snapshot mvccReader, raw []byte) error {
	request := new(cluster.GetPrimaryStatusRequest)
	if err := unmarshalCommand(raw, request); err != nil {
		return err
	}
	txn := request.Transaction
	if err := validateTxn(request.Target, txn); err != nil {
		return err
	}
	if err := m.checkActiveTarget(request.Target); err != nil {
		return err
	}
	if err := m.owns(txn.Keyspace, txn.PrimaryKey); err != nil {
		return err
	}
	return completeRecovery(batch, snapshot, txn, next.phaseFloor)
}

func completeRecovery(batch txnWrites, snapshot mvccReader, txn *cluster.TxnRef, phaseFloor uint64) error {
	record, err := loadPrimary(context.Background(), snapshot, txn)
	if err != nil {
		return err
	}
	if record == nil || record.mode != twoPhaseMode ||
		(record.status.GetCommitted() == nil && record.status.GetRolledBack() == nil) {
		return ErrTxnConflict
	}
	if txn.StartTs > phaseFloor {
		batch.Put(resolutionKey(txn), []byte{1})
	}
	batch.Delete(workKey(txn))
	return nil
}
