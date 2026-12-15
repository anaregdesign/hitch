package mvcc

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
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
	snapshot, err := m.persistedSnapshot()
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
	if err := m.checkActiveTarget(req.Target); err != nil {
		return nil, err
	}
	txn := req.Transaction
	keys, err := m.onePhaseKeys(req.Request)
	if err != nil {
		return nil, err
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
	if err := checkAdmission(next.replayTime, txn); err != nil {
		return nil, err
	}
	if commitTs <= next.phaseFloor {
		return nil, ErrPhaseSealed
	}
	if commitTs <= next.readFence || commitTs <= next.lastCommit {
		return nil, ErrStaleOnePhaseCommitTs
	}
	record := primaryRecord{mode: onePhaseMode, txn: txn, minimum: commitTs, requestHash: hash, status: abortedStatus()}
	failed, err := checkOnePhase(next, snapshot, req.Target, req.Request, keys, commitTs)
	if errors.Is(err, ErrTxnConflict) {
		return nil, onePhaseConflict(batch, record)
	}
	if err != nil {
		return nil, err
	}
	if failed != nil {
		record.status.OnePhaseResult = &kv.ApplyResponse{Result: &kv.ApplyResponse_ConditionFailed{ConditionFailed: failed}}
	} else {
		applied, err := m.writeOnePhase(batch, next, snapshot, txn, req.Request, keys, commitTs, next.replayTime)
		if err != nil {
			return nil, err
		}
		record.status = committedStatus(commitTs)
		record.status.OnePhaseResult = &kv.ApplyResponse{Result: &kv.ApplyResponse_Applied{Applied: applied}}
	}
	return publicResult(record.status.OnePhaseResult), storePrimary(batch, record)
}

func (m *Machine) onePhaseKeys(req *kv.ApplyRequest) (map[string]version, error) {
	keys := make(map[string]version, len(req.Checks)+len(req.Mutations))
	for _, check := range req.Checks {
		if err := m.owns(req.Keyspace, check.Key); err != nil {
			return nil, err
		}
		keys[string(check.Key)] = version{}
	}
	for _, mutation := range req.Mutations {
		if err := m.owns(req.Keyspace, mutation.Key); err != nil {
			return nil, err
		}
		keys[string(mutation.Key)] = version{}
	}
	return keys, nil
}

// Ordinary Apply and ACK effects share isolation and write semantics.
// Only the caller can decide which receipt, if any, to store on failure.
func checkOnePhase(next *state, snapshot mvccReader, target *cluster.ShardTarget, req *kv.ApplyRequest, keys map[string]version, commitTs uint64) (*kv.ConditionFailed, error) {
	if next.rangeGuard {
		return nil, ErrTxnConflict
	}
	ctx := context.Background()
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		intent, err := loadIntent(ctx, snapshot, req.Keyspace, []byte(key))
		if err != nil {
			return nil, err
		}
		if intent != nil {
			return nil, ErrTxnConflict
		}
		current, err := snapshot.latestVersion(ctx, req.Keyspace, []byte(key), math.MaxUint64)
		if err != nil {
			return nil, err
		}
		if current.timestamp >= commitTs {
			return nil, ErrStaleOnePhaseCommitTs
		}
		keys[key] = current
	}
	for index, check := range req.Checks {
		if len(check.ReadView) != 0 && next.intents != 0 {
			return nil, ErrTxnConflict
		}
		if !guardMatches(check, keys[string(check.Key)], *next, target, req.Keyspace) {
			return &kv.ConditionFailed{CheckIndex: uint32(index)}, nil
		}
	}
	return nil, nil
}

func (m *Machine) writeOnePhase(batch txnWrites, next *state, snapshot mvccReader, txn *cluster.TxnRef, req *kv.ApplyRequest, keys map[string]version, commitTs, admitted uint64) (*kv.Applied, error) {
	applied := &kv.Applied{}
	work := messageWork{admitted: admitted}
	for _, mutation := range req.Mutations {
		if err := m.enqueue(batch, next, snapshot, txn, mutation, req.Publications, keys[string(mutation.Key)], commitTs, nil, &work); err != nil {
			return nil, err
		}
		if mutation.GetPublishOnly() != nil {
			continue
		}
		applyVersion(batch, next, txn.Keyspace, mutation, keys[string(mutation.Key)], commitTs)
		if _, put := mutation.Operation.(*kv.Mutation_PutValue); put {
			applied.Revision = Revision(txn.ClusterIncarnation, commitTs)
		}
	}
	return applied, nil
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

// ApplyPrecheckOutcome classifies a read-only leader pre-check before 1PC proposal.
type ApplyPrecheckOutcome uint8

const (
	ApplyPrecheckPass ApplyPrecheckOutcome = iota
	ApplyPrecheckConditionFailed
	ApplyPrecheckNoopDelete
	ApplyPrecheckFallthroughTerminal
	ApplyPrecheckFallthroughMinAfterTs
	ApplyPrecheckFallthroughIntent
)

func (o ApplyPrecheckOutcome) String() string {
	switch o {
	case ApplyPrecheckPass:
		return "pass"
	case ApplyPrecheckConditionFailed:
		return "condition_failed"
	case ApplyPrecheckNoopDelete:
		return "noop_delete"
	case ApplyPrecheckFallthroughTerminal:
		return "fallthrough_terminal"
	case ApplyPrecheckFallthroughMinAfterTs:
		return "fallthrough_min_after_ts"
	case ApplyPrecheckFallthroughIntent:
		return "fallthrough_intent"
	default:
		return "unknown"
	}
}

// ApplyPrecheckResult carries the outcome of PrecheckApply and any short-circuit response.
type ApplyPrecheckResult struct {
	Outcome  ApplyPrecheckOutcome
	Response *cluster.ApplyResponse
}

// CanPrecheckApply reports whether an ApplyRequest has preconditions or consists
// solely of Delete mutations that may short-circuit on an atomic leader snapshot.
func CanPrecheckApply(request *cluster.ApplyRequest) bool {
	in := request.GetRequest()
	if in == nil || len(in.Publications) > 0 || len(in.OperationId) > 0 {
		return false
	}
	for _, check := range in.Checks {
		if len(check.GetReadView()) != 0 {
			return false
		}
	}
	if len(in.Checks) > 0 {
		return true
	}
	if len(in.Mutations) == 0 {
		return false
	}
	for _, mutation := range in.Mutations {
		if _, ok := mutation.GetOperation().(*kv.Mutation_Delete); !ok {
			return false
		}
	}
	return true
}

// PrecheckApply evaluates 1PC preconditions and absent-only Delete mutations on a
// pinned MVCC snapshot captured after the shard Raft group's quorum read barrier.
// When any terminal receipt/fence exists, causal MinAfterTs is not yet satisfied
// by the shard's applied state, or an active intent overlaps a target key, it
// reports a fallthrough outcome (or ReadIntentOverlap when collectSecondaryIntents
// finds exclusively secondary intents) without mutating state.
func (m *Machine) PrecheckApply(ctx context.Context, request *cluster.ApplyRequest, collectSecondaryIntents bool) (ApplyPrecheckResult, error) {
	if err := validateApply(request); err != nil {
		return ApplyPrecheckResult{}, err
	}
	txn := request.Transaction
	in := request.Request

	m.readMu.Lock()
	if m.db == nil {
		m.readMu.Unlock()
		return ApplyPrecheckResult{}, tarp.ErrClosed
	}
	if err := m.checkActiveTarget(request.Target); err != nil {
		m.readMu.Unlock()
		return ApplyPrecheckResult{}, err
	}
	for _, check := range in.Checks {
		if err := m.owns(txn.Keyspace, check.Key); err != nil {
			m.readMu.Unlock()
			return ApplyPrecheckResult{}, err
		}
	}
	for _, mutation := range in.Mutations {
		if err := m.owns(txn.Keyspace, mutation.Key); err != nil {
			m.readMu.Unlock()
			return ApplyPrecheckResult{}, err
		}
	}
	if minAfter := request.GetMinAfterTs(); minAfter > 0 && (m.state.lastCommit < minAfter || m.state.readFence < minAfter) {
		m.readMu.Unlock()
		return ApplyPrecheckResult{Outcome: ApplyPrecheckFallthroughMinAfterTs}, nil
	}
	if len(m.readPins)+len(m.currentPins) >= maxReadPins {
		m.readMu.Unlock()
		return ApplyPrecheckResult{}, ErrTooLarge
	}
	shardIntents := m.readIntents
	reader, err := m.appliedView()
	if err != nil {
		m.readMu.Unlock()
		return ApplyPrecheckResult{}, err
	}
	pin := &ReadPin{
		m:            m,
		timestamp:    math.MaxUint64,
		snapshot:     reader.base,
		current:      true,
		shardIntents: shardIntents,
	}
	if m.currentPins == nil {
		m.currentPins = make(map[*ReadPin]struct{})
	}
	m.currentPins[pin] = struct{}{}
	m.readMu.Unlock()
	defer pin.Close()

	if len(reader.pending) > 0 {
		reader.projectRecord(primaryKey(txn))
		for _, check := range in.Checks {
			reader.projectPoint(txn.Keyspace, check.Key, shardIntents)
		}
		for _, mutation := range in.Mutations {
			reader.projectPoint(txn.Keyspace, mutation.Key, shardIntents)
		}
		reader.pending = nil
	}
	terminal, err := loadPrimary(ctx, reader, txn)
	if err != nil {
		return ApplyPrecheckResult{}, err
	}
	if terminal != nil {
		return ApplyPrecheckResult{Outcome: ApplyPrecheckFallthroughTerminal}, nil
	}

	if shardIntents {
		if collectSecondaryIntents {
			if err := collectReadIntents(ctx, reader, request); err != nil {
				if errors.Is(err, ErrReadIntentOverlap) {
					var overlap *ReadIntentOverlap
					if errors.As(err, &overlap) {
						return ApplyPrecheckResult{}, err
					}
					return ApplyPrecheckResult{Outcome: ApplyPrecheckFallthroughIntent}, nil
				}
				return ApplyPrecheckResult{}, err
			}
		} else {
			seen := make(map[string]struct{}, len(in.Checks)+len(in.Mutations))
			checkKeyIntent := func(key []byte) (bool, error) {
				if _, ok := seen[string(key)]; ok {
					return false, nil
				}
				seen[string(key)] = struct{}{}
				intent, err := loadIntent(ctx, reader, txn.Keyspace, key)
				return intent != nil, err
			}
			for _, check := range in.Checks {
				overlaps, err := checkKeyIntent(check.Key)
				if err != nil {
					return ApplyPrecheckResult{}, err
				}
				if overlaps {
					return ApplyPrecheckResult{Outcome: ApplyPrecheckFallthroughIntent}, nil
				}
			}
			for _, mutation := range in.Mutations {
				overlaps, err := checkKeyIntent(mutation.Key)
				if err != nil {
					return ApplyPrecheckResult{}, err
				}
				if overlaps {
					return ApplyPrecheckResult{Outcome: ApplyPrecheckFallthroughIntent}, nil
				}
			}
		}
	}

	versions := make(map[string]version, len(in.Checks)+len(in.Mutations))
	getVersion := func(key []byte) (version, error) {
		if cached, ok := versions[string(key)]; ok {
			return cached, nil
		}
		current, err := reader.latestVersion(ctx, txn.Keyspace, key, math.MaxUint64)
		if err != nil {
			return version{}, err
		}
		versions[string(key)] = current
		return current, nil
	}

	for index, check := range in.Checks {
		current, err := getVersion(check.Key)
		if err != nil {
			return ApplyPrecheckResult{}, err
		}
		if !matchesCheck(check, current, txn.ClusterIncarnation) {
			return ApplyPrecheckResult{
				Outcome: ApplyPrecheckConditionFailed,
				Response: publicResult(&kv.ApplyResponse{
					Result: &kv.ApplyResponse_ConditionFailed{
						ConditionFailed: &kv.ConditionFailed{CheckIndex: uint32(index)},
					},
				}),
			}, nil
		}
	}

	if len(in.Mutations) == 0 {
		return ApplyPrecheckResult{Outcome: ApplyPrecheckPass}, nil
	}
	for _, mutation := range in.Mutations {
		if _, ok := mutation.GetOperation().(*kv.Mutation_Delete); !ok {
			return ApplyPrecheckResult{Outcome: ApplyPrecheckPass}, nil
		}
	}
	for _, mutation := range in.Mutations {
		current, err := getVersion(mutation.Key)
		if err != nil {
			return ApplyPrecheckResult{}, err
		}
		if current.timestamp != 0 && !current.deleted {
			return ApplyPrecheckResult{Outcome: ApplyPrecheckPass}, nil
		}
	}
	return ApplyPrecheckResult{
		Outcome: ApplyPrecheckNoopDelete,
		Response: publicResult(&kv.ApplyResponse{
			Result: &kv.ApplyResponse_Applied{Applied: &kv.Applied{}},
		}),
	}, nil
}
