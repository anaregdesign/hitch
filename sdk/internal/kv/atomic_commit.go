package kv

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

// Select a protocol before dispatch. Use the ordinary protocol on a route
// miss, explicit replay, contention, or a request with a broader write set.
func (h *Coordinator) combinedRoute(ref *cluster.TxnRef, primary *cluster.ShardRoute, keys []transactionKey) *cluster.ShardRoute {
	if len(keys) != 2 || len(ref.OperationId) != 0 || h.parallelSecondaryPrewriteLimit < 2 || !h.cachedPrimaryFinishRoute {
		return nil
	}
	for _, k := range keys {
		if _, put := k.mutation.GetOperation().(*pb.Mutation_PutValue); !put || k.check != nil || len(k.mutation.Publications) != 0 {
			return nil
		}
	}
	cached, ok := h.routes.(routeCacheInspector)
	if !ok || !validTransactionRoute(primary, physicalPosition(ref.Keyspace, keys[0].logical), ref) {
		return nil
	}
	pos := physicalPosition(ref.Keyspace, keys[1].logical)
	second, hit := cached.PeekCachedRoute(pos)
	if !hit || !validTransactionRoute(second, pos, ref) || primary.Target.ShardId == second.Target.ShardId || contains(primary.Range, pos) {
		return nil
	}
	return second
}

// Only take a pair for an eligible, already routed attempt. A route
// miss keeps the ordinary concurrent lookup and scalar begin. No participant
// has been contacted if this allocation needs a fresh attempt.
func (h *Coordinator) beginCachedPair(ctx context.Context, keyspace string, keys []transactionKey) (*cluster.TxnRef, *cluster.ShardRoute, *cluster.ShardRoute, error) {
	r, ok := h.routes.(interface {
		routeCacheInspector
		AllocateTimestampPair(context.Context, []byte) (uint64, error)
	})
	if !ok {
		return nil, nil, nil, nil
	}
	primary, hit := r.PeekCachedRoute(physicalPosition(keyspace, keys[0].logical))
	if !hit || len(primary.GetTarget().GetClusterIncarnation()) == 0 {
		return nil, nil, nil, nil
	}
	ref := &cluster.TxnRef{Keyspace: keyspace, PrimaryKey: keys[0].logical, ClusterIncarnation: primary.Target.ClusterIncarnation, CoordinatorId: h.coordinatorID}
	secondary := h.combinedRoute(ref, primary, keys)
	if secondary == nil {
		return nil, nil, nil, nil
	}
	began := time.Now()
	start, err := r.AllocateTimestampPair(ctx, ref.ClusterIncarnation)
	h.recordPhase("begin", began, "", err)
	if err != nil {
		if effectFreeApplyError(err) {
			return nil, nil, nil, err
		}
		return nil, nil, nil, nil
	}
	if start == 0 || start >= math.MaxUint64-1 {
		return nil, nil, nil, status(CodeInternal, "invalid timestamp pair")
	}
	ref.StartTs = start
	return ref, primary, secondary, nil
}

func (h *Coordinator) combinedAttempt(ctx, prepareCtx context.Context, input *pb.ApplyRequest, ref *cluster.TxnRef, keys []transactionKey,
	manifest *cluster.PrimaryPrewrite, primary, secondary *cluster.ShardRoute, retry, electionWait bool, ts uint64) (*pb.ApplyResponse, bool, error) {
	participants := []prewriteBatch{{keys: keys[1:], route: secondary}}
	rollback := func(failure error) (*pb.ApplyResponse, bool, error) {
		if retryableTwoPhaseConflict(failure) {
			h.recentConflicts.mark(input.Keyspace, manifest.ParticipantKeys, time.Now())
		}
		resp, rolled, err := h.requestTwoPhaseRollbackWithBudget(ctx, input, ref, nil, failure, participants, electionWait)
		return resp, rolled && err != nil && !effectFreeApplyError(failure), err
	}

	// Speculation only. Both owners enforce the timestamp bounds again when
	// applying the commands, including any read fence installed meanwhile.
	digest := contract.PutDigest(keys[0].mutation)
	var tsErr error
	var wg sync.WaitGroup
	if ts == 0 {
		wg.Go(func() { ts, tsErr = h.allocateCommitTimestamp(prepareCtx, ref, 0) })
	}
	prepared, err := h.prewriteParticipant(prepareCtx, ref, keys[1:], nil, retry, secondary, digest)
	wg.Wait()
	if err != nil {
		return rollback(err)
	}
	if tsErr != nil {
		return rollback(tsErr)
	}
	if ts < prepared.minCommitTimestamp {
		ts, err = h.allocateCommitTimestamp(prepareCtx, ref, prepared.minCommitTimestamp)
		if err != nil {
			return rollback(err)
		}
	}

	manifest.Combined = &cluster.CombinedDecision{CommitTs: ts, Receipt: prepared.receipt}
	final, err := h.prewriteShard(prepareCtx, ref, keys[:1], manifest, prepared.retried, primary)
	decision := final.decision
	if !terminalPrimaryDecision(decision) {
		// An ambiguous dispatch may have won. Inspect the original slot and
		// fence a still absent result before allowing a new start timestamp.
		decision = h.primaryStatus(ctx, ref)
	}
	if !terminalPrimaryDecision(decision) {
		return rollback(err)
	}
	if decision.GetCommitted().GetCommitTs() == ts {
		h.enqueueCommittedSecondaries(ref, decision, participants)
	} else if decision.GetRolledBack() != nil {
		h.resolveRolledBackSecondaries(ctx, ref, decision, participants)
	} else {
		return nil, false, detail(CodeUnavailable, pb.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT, "combined decision timestamp mismatch")
	}
	resp, err := twoPhaseResult(input, ref, decision, nil, err)
	return resp, decision.GetRolledBack() != nil && err != nil && !effectFreeApplyError(err), err
}

func secondaryReceipt(req *cluster.PrewriteRequest, p *cluster.Prepared) (*cluster.SecondaryReceipt, error) {
	if len(req.PrimaryPutDigest) == 0 {
		return nil, nil
	}
	expected := contract.SecondaryReceipt(req.Transaction, req.PrimaryPutDigest, req.WriteSet.Mutations[0], p.GetMinCommitTs())
	if expected == nil || !proto.Equal(expected, p.GetReceipt()) {
		return nil, status(CodeInternal, "missing or inconsistent secondary receipt")
	}
	return expected, nil
}
