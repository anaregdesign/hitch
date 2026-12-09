package mvcc

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"maps"
	"math"
	"slices"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/tarp"
)

// durableFailure preserves a staged terminal record while returning a
// no-effect application error to the caller.
type durableFailure struct{ cause error }

func (f durableFailure) Error() string { return f.cause.Error() }
func (f durableFailure) Unwrap() error { return f.cause }

func (m *Machine) applyOnePhase(batch *tarp.WriteBatch, next *state, req *cluster.ApplyRequest, commitTs uint64) (*cluster.ApplyResponse, error) {
	snapshot, err := m.db.Snapshot()
	if err != nil {
		return nil, err
	}
	defer snapshot.Close()
	return m.applyOnePhaseWithView(batch, next, snapshotReader{snapshot}, req, commitTs)
}

func (m *Machine) applyOnePhaseWithView(batch txnWrites, next *state, snapshot mvccReader, req *cluster.ApplyRequest, commitTs uint64) (*cluster.ApplyResponse, error) {
	if commitTs == 0 || commitTs <= req.GetMinAfterTs() {
		return nil, ErrInvalid
	}
	if err := validateApply(req); err != nil {
		return nil, err
	}
	if err := checkTarget(req.Target, m.target); err != nil {
		return nil, err
	}
	txn := req.Transaction
	keys := make(map[string]version, len(req.Request.Checks)+len(req.Request.Mutations))
	for _, check := range req.Request.Checks {
		if err := m.owns(txn.KeyspaceId, check.Key); err != nil {
			return nil, err
		}
		keys[string(check.Key)] = version{}
	}
	for _, mutation := range req.Request.Mutations {
		if err := m.owns(txn.KeyspaceId, mutation.Key); err != nil {
			return nil, err
		}
		keys[string(mutation.Key)] = version{}
	}
	input, err := deterministic.MarshalAppend(binary.BigEndian.AppendUint64(nil, req.GetMinAfterTs()), req.Request)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(input)
	ctx := context.Background()
	terminal, err := loadPrimary(ctx, snapshot, txn)
	if err != nil {
		return nil, err
	}
	if terminal != nil {
		if terminal.mode == unpreparedMode && terminal.status.GetRolledBack() != nil {
			return retryResult(), nil
		}
		if terminal.mode != onePhaseMode || terminal.requestHash != hash {
			return nil, ErrTxnConflict
		}
		if terminal.status.OnePhaseResult != nil {
			return publicResult(terminal.status.OnePhaseResult), nil
		}
		return retryResult(), nil
	}
	if commitTs <= next.phaseFloor {
		return nil, ErrPhaseSealed
	}
	if commitTs <= next.readFence || commitTs <= next.lastCommit {
		return nil, ErrStaleOnePhaseCommitTs
	}
	record := primaryRecord{mode: onePhaseMode, txn: txn, minimum: commitTs, requestHash: hash, status: abortedStatus()}
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		intent, err := loadIntent(ctx, snapshot, txn.KeyspaceId, []byte(key))
		if err != nil {
			return nil, err
		}
		if intent != nil {
			return nil, onePhaseConflict(batch, record)
		}
		current, err := snapshot.latestVersion(ctx, txn.KeyspaceId, []byte(key), math.MaxUint64)
		if err != nil {
			return nil, err
		}
		if current.timestamp >= commitTs {
			return nil, ErrStaleOnePhaseCommitTs
		}
		keys[key] = current
	}
	for index, check := range req.Request.Checks {
		if !matchesCheck(check, keys[string(check.Key)], txn.ClusterIncarnation) {
			record.status.OnePhaseResult = &kv.ApplyResponse{
				Result: &kv.ApplyResponse_ConditionFailed{ConditionFailed: &kv.ConditionFailed{CheckIndex: uint32(index)}},
			}
			return publicResult(record.status.OnePhaseResult), storePrimary(batch, record)
		}
	}
	applied := &kv.Applied{}
	for _, mutation := range req.Request.Mutations {
		applyVersion(batch, next, txn.KeyspaceId, mutation, keys[string(mutation.Key)], commitTs)
		if _, put := mutation.Operation.(*kv.Mutation_PutValue); put {
			applied.Revision = Revision(txn.ClusterIncarnation, commitTs)
		}
	}
	record.status = committedStatus(commitTs)
	record.status.OnePhaseResult = &kv.ApplyResponse{Result: &kv.ApplyResponse_Applied{Applied: applied}}
	return publicResult(record.status.OnePhaseResult), storePrimary(batch, record)
}

func onePhaseConflict(batch txnWrites, record primaryRecord) error {
	if err := storePrimary(batch, record); err != nil {
		return err
	}
	return durableFailure{cause: ErrTxnConflict}
}

func retryResult() *cluster.ApplyResponse {
	return &cluster.ApplyResponse{Result: &cluster.ApplyResponse_Retry{Retry: &cluster.OnePhaseRetry{}}}
}

func publicResult(result *kv.ApplyResponse) *cluster.ApplyResponse {
	return &cluster.ApplyResponse{Result: &cluster.ApplyResponse_Response{Response: result}}
}
