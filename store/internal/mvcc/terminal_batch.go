package mvcc

import (
	"context"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

const MaxTerminalBatch = 64

type logicalAddress struct {
	keyspace string
	key      string
}

type txnAddress struct {
	logicalAddress
	start uint64
}

func ResolutionEntry(txn *cluster.TxnRef, keys [][]byte, commitTs uint64) *cluster.ResolveLocksEntry {
	status := abortedStatus()
	if commitTs != 0 {
		status = committedStatus(commitTs)
	}
	return &cluster.ResolveLocksEntry{
		Transaction:         txn,
		Keys:                keys,
		PushedPrimaryStatus: status,
	}
}

func TerminalDecisionCommitTs(txn *cluster.TxnRef, status *cluster.PrimaryStatus) (uint64, bool) {
	if status.GetRolledBack() != nil {
		return 0, true
	}
	if ts := status.GetCommitted().GetCommitTs(); ts > txn.GetStartTs() {
		return ts, true
	}
	return 0, false
}

func batchCount(n int) error {
	if n == 0 {
		return ErrInvalid
	}
	if n > MaxTerminalBatch {
		return ErrTooLarge
	}
	return nil
}

func distinctTxn(seen map[txnAddress]bool, txn *cluster.TxnRef) bool {
	id := txnAddress{logicalAddress{txn.GetKeyspace(), string(txn.GetPrimaryKey())}, txn.GetStartTs()}
	if seen[id] {
		return false
	}
	seen[id] = true
	return true
}

func validatePrimaryBatch(target *cluster.ShardTarget, txns []*cluster.TxnRef) error {
	if err := batchCount(len(txns)); err != nil {
		return err
	}
	seen := make(map[txnAddress]bool, len(txns))
	for _, txn := range txns {
		if err := validateTxn(target, txn); err != nil {
			return err
		}
		if !distinctTxn(seen, txn) {
			return ErrInvalid
		}
	}
	return nil
}

func validateResolutionBatch(target *cluster.ShardTarget, entries []*cluster.ResolveLocksEntry, keyLimit int, disjoint bool) error {
	if err := batchCount(len(entries)); err != nil {
		return err
	}
	seen := make(map[txnAddress]bool, len(entries))
	keys := make(map[logicalAddress]bool)
	total := 0
	for _, entry := range entries {
		if err := validateResolveEntry(target, entry); err != nil {
			return err
		}
		txn := entry.GetTransaction()
		if !distinctTxn(seen, txn) {
			return ErrInvalid
		}
		total += len(entry.Keys)
		if total > keyLimit {
			return ErrTooLarge
		}
		if disjoint {
			for _, key := range entry.Keys {
				id := logicalAddress{txn.Keyspace, string(key)}
				if keys[id] {
					return ErrTxnConflict
				}
				keys[id] = true
			}
		}
	}
	return nil
}

func validateApplyResolutions(r *cluster.ResolveLocksRequest) error {
	if err := validateResolutionBatch(r.GetTarget(), r.GetEntries(), MaxOperations, true); err != nil {
		return err
	}
	for _, entry := range r.GetEntries() {
		if _, ok := TerminalDecisionCommitTs(entry.GetTransaction(), entry.GetPushedPrimaryStatus()); !ok {
			return ErrInvalid
		}
	}
	return nil
}

func BatchResolveCommand(r *cluster.ResolveLocksRequest) ([]byte, error) {
	if err := validateApplyResolutions(r); err != nil {
		return nil, err
	}
	return command(batchResolve, nil, r)
}

func BatchRecoveryCompleteCommand(target *cluster.ShardTarget, txns []*cluster.TxnRef) ([]byte, error) {
	if err := validatePrimaryBatch(target, txns); err != nil {
		return nil, err
	}
	return command(batchRecoveryComplete, nil, &cluster.GetTerminalPrimaryStatusRequest{Target: target, Transactions: txns})
}

func (m *Machine) checkPrimaryOwners(target *cluster.ShardTarget, txns []*cluster.TxnRef) error {
	if err := m.checkActiveTarget(target); err != nil {
		return err
	}
	for _, txn := range txns {
		if err := m.owns(txn.Keyspace, txn.PrimaryKey); err != nil {
			return err
		}
	}
	return nil
}

// A decision and its outstanding work marker must come from one applied
// prefix. Pin the base and immutable frame indexes under the ownership lock.
// Project only the requested records after releasing it, before doing I/O.
func (m *Machine) primaryBatchView(target *cluster.ShardTarget, txns []*cluster.TxnRef, withWork bool) (*batchOverlayView, error) {
	if err := validatePrimaryBatch(target, txns); err != nil {
		return nil, err
	}
	m.mu.Lock()
	if m.db == nil {
		m.mu.Unlock()
		return nil, tarp.ErrClosed
	}
	if err := m.checkPrimaryOwners(target, txns); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	view, err := m.appliedView()
	m.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if len(view.pending) > 0 {
		for _, txn := range txns {
			view.projectRecord(primaryKey(txn))
			if withWork {
				view.projectRecord(workKey(txn))
			}
		}
		view.pending = nil
	}
	return view, nil
}

func (m *Machine) FindRecoveryWorkBatch(ctx context.Context, target *cluster.ShardTarget, txns []*cluster.TxnRef) ([]*RecoveryItem, error) {
	snapshot, err := m.primaryBatchView(target, txns, true)
	if err != nil {
		return nil, err
	}
	defer snapshot.base.Close()
	result := make([]*RecoveryItem, len(txns))
	for i, txn := range txns {
		result[i], err = findRecoveryWork(ctx, snapshot, txn)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (m *Machine) TerminalPrimaryBatch(ctx context.Context, target *cluster.ShardTarget, txns []*cluster.TxnRef) ([]*cluster.PrimaryStatus, error) {
	snapshot, err := m.primaryBatchView(target, txns, false)
	if err != nil {
		return nil, err
	}
	defer snapshot.base.Close()
	result := make([]*cluster.PrimaryStatus, len(txns))
	for i, txn := range txns {
		result[i], err = terminalPrimary(ctx, snapshot, txn)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (m *Machine) checkBatchResolution(target *cluster.ShardTarget, entries []*cluster.ResolveLocksEntry, limit int) error {
	if err := validateResolutionBatch(target, entries, limit, false); err != nil {
		return err
	}
	if err := m.checkActiveTarget(target); err != nil {
		return err
	}
	for _, entry := range entries {
		if err := m.checkResolutionEntryKeys(entry); err != nil {
			return err
		}
	}
	return nil
}

func (m *Machine) CheckBatchResolution(r *cluster.ResolveLocksRequest) error {
	if proto.Size(r) > MaxCommandBytes {
		return ErrTooLarge
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return tarp.ErrClosed
	}
	return m.checkBatchResolution(r.GetTarget(), r.GetEntries(), MaxOperations)
}

// The caller supplies previously authenticated exact decisions, not RPC input.
func (m *Machine) AlreadyResolvedBatch(ctx context.Context, target *cluster.ShardTarget, entries []*cluster.ResolveLocksEntry) ([]bool, error) {
	m.mu.Lock()
	if m.db == nil {
		m.mu.Unlock()
		return nil, tarp.ErrClosed
	}
	if err := m.checkBatchResolution(target, entries, MaxOperations*MaxTerminalBatch); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	snapshot, err := m.appliedView()
	m.mu.Unlock()
	if err != nil {
		return nil, err
	}
	defer snapshot.base.Close()
	snapshot.projectResolutions(entries)
	result := make([]bool, len(entries))
	for i, entry := range entries {
		commitTs, ok := TerminalDecisionCommitTs(entry.Transaction, entry.PushedPrimaryStatus)
		if !ok {
			return nil, ErrInvalid
		}
		result[i], err = alreadyResolved(ctx, snapshot, entry.Transaction, entry.Keys, commitTs)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

type sizedTxnWrites struct {
	txnWrites
	plan tarp.WriteBatchSizer
	err  error
}

func (b *sizedTxnWrites) Put(k, v []byte) {
	if b.err == nil {
		b.err = b.plan.Add(uint64(len(k)), uint64(len(v)))
		if b.err == nil {
			b.txnWrites.Put(k, v)
		}
	}
}

func (b *sizedTxnWrites) Delete(k []byte) {
	if b.err == nil {
		b.err = b.plan.Add(uint64(len(k)), 0)
		if b.err == nil {
			b.txnWrites.Delete(k)
		}
	}
}

func (m *Machine) applyTerminalBatch(batch *tarp.WriteBatch, next *state, kind byte, payload []byte) error {
	snapshot, err := m.persistedSnapshot()
	if err != nil {
		return err
	}
	defer snapshot.Close()
	return m.applyTerminalBatchWithView(batch, next, snapshotReader{snapshot}, kind, payload)
}

func (m *Machine) applyTerminalBatchWithView(batch txnWrites, next *state, snapshot mvccReader, kind byte, payload []byte) error {
	var resolve *cluster.ResolveLocksRequest
	var complete *cluster.GetTerminalPrimaryStatusRequest
	if kind == batchResolve {
		resolve = new(cluster.ResolveLocksRequest)
		if err := unmarshalCommand(payload, resolve); err != nil {
			return err
		}
		if err := validateApplyResolutions(resolve); err != nil {
			return err
		}
		if err := m.checkActiveTarget(resolve.Target); err != nil {
			return err
		}
		if err := m.checkResolutionKeys(resolve); err != nil {
			return err
		}
	} else {
		complete = new(cluster.GetTerminalPrimaryStatusRequest)
		if err := unmarshalCommand(payload, complete); err != nil {
			return err
		}
		if err := validatePrimaryBatch(complete.Target, complete.Transactions); err != nil {
			return err
		}
		if err := m.checkPrimaryOwners(complete.Target, complete.Transactions); err != nil {
			return err
		}
	}
	planned := &sizedTxnWrites{txnWrites: batch, plan: m.db.WriteBatchSizer()}
	if resolve != nil {
		for _, entry := range resolve.Entries {
			commitTs, _ := TerminalDecisionCommitTs(entry.Transaction, entry.PushedPrimaryStatus)
			for _, key := range entry.Keys {
				if err := m.resolveKey(planned, next, snapshot, entry.Transaction, key, commitTs); err != nil {
					return err
				}
			}
		}
	} else {
		for _, txn := range complete.Transactions {
			if err := completeRecovery(planned, snapshot, txn, next.phaseFloor); err != nil {
				return err
			}
		}
	}
	next.lastOutcome = []byte{0}
	if planned.err != nil || planned.plan.Add(uint64(len(stateKey)), uint64(len(next.encode()))) != nil {
		return ErrTooLarge
	}
	return nil
}
