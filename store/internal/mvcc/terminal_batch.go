package mvcc

import (
	"context"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/terminalpb"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

const MaxTerminalBatch = 8

type logicalAddress struct {
	keyspace uint32
	key      string
}

type txnAddress struct {
	logicalAddress
	start uint64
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
	id := txnAddress{logicalAddress{txn.GetKeyspaceId(), string(txn.GetPrimaryKey())}, txn.GetStartTs()}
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

func validateResolutionBatch(target *cluster.ShardTarget, n, keyLimit int, item func(int) *terminalpb.SecondaryKeys, disjoint bool) error {
	if err := batchCount(n); err != nil {
		return err
	}
	seen := make(map[txnAddress]bool, n)
	keys := make(map[logicalAddress]bool)
	total := 0
	for i := range n {
		s := item(i)
		txn := s.GetTransaction()
		if err := validateResolve(&cluster.ResolveLocksRequest{Target: target, Transaction: txn, Keys: s.GetKeys()}); err != nil {
			return err
		}
		if !distinctTxn(seen, txn) {
			return ErrInvalid
		}
		total += len(s.Keys)
		if total > keyLimit {
			return ErrTooLarge
		}
		if disjoint {
			for _, key := range s.Keys {
				id := logicalAddress{txn.KeyspaceId, string(key)}
				if keys[id] {
					return ErrTxnConflict
				}
				keys[id] = true
			}
		}
	}
	return nil
}

func validateApplyResolutions(r *terminalpb.ApplyTerminalResolutions) error {
	if err := validateResolutionBatch(r.GetTarget(), len(r.GetItems()), MaxOperations, func(i int) *terminalpb.SecondaryKeys {
		return r.Items[i].GetSecondary()
	}, true); err != nil {
		return err
	}
	for _, item := range r.Items {
		if item.CommitTs != 0 && item.CommitTs <= item.Secondary.Transaction.StartTs {
			return ErrInvalid
		}
	}
	return nil
}

func BatchResolveCommand(r *terminalpb.ApplyTerminalResolutions) ([]byte, error) {
	if err := validateApplyResolutions(r); err != nil {
		return nil, err
	}
	return command(batchResolve, nil, r)
}

func BatchRecoveryCompleteCommand(target *cluster.ShardTarget, txns []*cluster.TxnRef) ([]byte, error) {
	if err := validatePrimaryBatch(target, txns); err != nil {
		return nil, err
	}
	return command(batchRecoveryComplete, nil, &terminalpb.PrimaryTransactions{Target: target, Transactions: txns})
}

func (m *Machine) checkPrimaryOwners(target *cluster.ShardTarget, txns []*cluster.TxnRef) error {
	if err := checkTarget(target, m.target); err != nil {
		return err
	}
	for _, txn := range txns {
		if err := m.owns(txn.KeyspaceId, txn.PrimaryKey); err != nil {
			return err
		}
	}
	return nil
}

func (m *Machine) primaryBatchSnapshot(target *cluster.ShardTarget, txns []*cluster.TxnRef) (*tarp.Snapshot, error) {
	if err := validatePrimaryBatch(target, txns); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return nil, tarp.ErrClosed
	}
	if err := m.checkPrimaryOwners(target, txns); err != nil {
		return nil, err
	}
	return m.db.Snapshot()
}

func (m *Machine) FindRecoveryWorkBatch(ctx context.Context, target *cluster.ShardTarget, txns []*cluster.TxnRef) ([]*RecoveryItem, error) {
	snapshot, err := m.primaryBatchSnapshot(target, txns)
	if err != nil {
		return nil, err
	}
	defer snapshot.Close()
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
	snapshot, err := m.primaryBatchSnapshot(target, txns)
	if err != nil {
		return nil, err
	}
	defer snapshot.Close()
	result := make([]*cluster.PrimaryStatus, len(txns))
	for i, txn := range txns {
		result[i], err = terminalPrimary(ctx, snapshot, txn)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (m *Machine) checkBatchResolution(target *cluster.ShardTarget, keys []*terminalpb.SecondaryKeys, limit int) error {
	if err := validateResolutionBatch(target, len(keys), limit, func(i int) *terminalpb.SecondaryKeys { return keys[i] }, false); err != nil {
		return err
	}
	if err := checkTarget(target, m.target); err != nil {
		return err
	}
	for _, item := range keys {
		if err := m.checkResolutionKeys(&cluster.ResolveLocksRequest{Transaction: item.Transaction, Keys: item.Keys}); err != nil {
			return err
		}
	}
	return nil
}

func (m *Machine) CheckBatchResolution(r *terminalpb.BatchResolveLocksRequest) error {
	if proto.Size(r) > MaxCommandBytes {
		return ErrTooLarge
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return tarp.ErrClosed
	}
	return m.checkBatchResolution(r.GetTarget(), r.GetItems(), MaxOperations)
}

// The caller supplies previously authenticated exact decisions, not RPC input.
func (m *Machine) AlreadyResolvedBatch(ctx context.Context, target *cluster.ShardTarget, items []*terminalpb.TerminalResolution) ([]bool, error) {
	keys := make([]*terminalpb.SecondaryKeys, len(items))
	for i, item := range items {
		keys[i] = item.GetSecondary()
	}
	m.mu.Lock()
	if m.db == nil {
		m.mu.Unlock()
		return nil, tarp.ErrClosed
	}
	if err := m.checkBatchResolution(target, keys, MaxOperations*MaxTerminalBatch); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	snapshot, err := m.db.Snapshot()
	m.mu.Unlock()
	if err != nil {
		return nil, err
	}
	defer snapshot.Close()
	result := make([]bool, len(items))
	for i, item := range items {
		result[i], err = alreadyResolved(ctx, snapshot, item.Secondary.Transaction, item.Secondary.Keys, item.CommitTs)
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
	snapshot, err := m.db.Snapshot()
	if err != nil {
		return err
	}
	defer snapshot.Close()
	return m.applyTerminalBatchWithView(batch, next, snapshotReader{snapshot}, kind, payload)
}

func (m *Machine) applyTerminalBatchWithView(batch txnWrites, next *state, snapshot mvccReader, kind byte, payload []byte) error {
	var resolve *terminalpb.ApplyTerminalResolutions
	var complete *terminalpb.PrimaryTransactions
	if kind == batchResolve {
		resolve = new(terminalpb.ApplyTerminalResolutions)
		if err := unmarshalCommand(payload, resolve); err != nil {
			return err
		}
		if err := validateApplyResolutions(resolve); err != nil {
			return err
		}
		if err := checkTarget(resolve.Target, m.target); err != nil {
			return err
		}
		for _, item := range resolve.Items {
			if err := m.checkResolutionKeys(&cluster.ResolveLocksRequest{Transaction: item.Secondary.Transaction, Keys: item.Secondary.Keys}); err != nil {
				return err
			}
		}
	} else {
		complete = new(terminalpb.PrimaryTransactions)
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
		for _, item := range resolve.Items {
			for _, key := range item.Secondary.Keys {
				if err := resolveKey(planned, next, snapshot, item.Secondary.Transaction, key, item.CommitTs); err != nil {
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
