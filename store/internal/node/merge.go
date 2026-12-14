package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const (
	defaultManualMergeQuiesceBudget = 15 * time.Second
	mergeQuiesceRetryDelay          = 250 * time.Millisecond
	mergeWindowBudget               = 10 * time.Second
	mergeAbsorbBudget               = 30 * time.Second
	mergeStreamBatchBytes           = 256 << 10
)

func (n *Node) ExportMergeSource(
	ctx context.Context,
	req *connect.Request[cluster.ExportMergeSourceRequest],
	stream *connect.ServerStream[cluster.ExportMergeSourceResponse],
) error {
	if _, err := permit(ctx, identity.StoreRole); err != nil {
		return err
	}
	sourceTarget := req.Msg.GetSourceTarget()
	if sourceTarget == nil || sourceTarget.ShardId <= catalogGroupID || req.Msg.GetLeftTarget() == nil {
		return rpcError(connect.CodeInvalidArgument, "invalid merge export target")
	}
	if !bytes.Equal(sourceTarget.ClusterIncarnation, n.cfg.Incarnation) ||
		!bytes.Equal(req.Msg.GetLeftTarget().GetClusterIncarnation(), n.cfg.Incarnation) {
		return rpcError(connect.CodeFailedPrecondition, "different cluster incarnation")
	}
	local := n.localReplica(sourceTarget.ShardId)
	if local == nil {
		return routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_WRONG_SHARD, nil)
	}
	if !local.shardState.MergeFenced() || !proto.Equal(sourceTarget, local.shardState.Target()) {
		return routingError(cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET, nil)
	}
	err := local.shardState.ExportMergeSource(ctx, req.Msg, func(frame *cluster.ExportMergeSourceResponse) error {
		return stream.Send(frame)
	})
	return stateError(err, nil)
}

func mergeDecisionKind(step *cluster.TopologyStep, outcome error) cluster.TopologyStepKind {
	switch {
	case errors.Is(outcome, mvcc.ErrMergeQuiesceExpired):
		return cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_EXPIRE_MERGE_QUIESCE
	case outcome == nil:
		return step.Id.Kind
	default:
		return cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_MERGE_QUIESCE
	}
}

func (n *Node) mergeQuiesceKey(change *cluster.TopologyChangeId) string {
	if change == nil {
		return ""
	}
	return string(change.ClusterIncarnation) + ":" + string(change.RequestId)
}

func (n *Node) manualMergeExpired(change *cluster.TopologyChangeId, now time.Time) bool {
	key := n.mergeQuiesceKey(change)
	if key == "" {
		return false
	}
	n.mergeQuiesceMu.Lock()
	defer n.mergeQuiesceMu.Unlock()
	budget := defaultManualMergeQuiesceBudget
	if n.mergeQuiesceBudgetOverride > 0 {
		budget = n.mergeQuiesceBudgetOverride
	}
	if n.mergeQuiesceDeadlines == nil {
		n.mergeQuiesceDeadlines = make(map[string]time.Time)
	}
	deadline, ok := n.mergeQuiesceDeadlines[key]
	if !ok {
		deadline = now.Add(budget)
		n.mergeQuiesceDeadlines[key] = deadline
	}
	return !now.Before(deadline)
}

func (n *Node) clearMergeQuiesceDeadline(change *cluster.TopologyChangeId) {
	key := n.mergeQuiesceKey(change)
	if key == "" {
		return
	}
	n.mergeQuiesceMu.Lock()
	delete(n.mergeQuiesceDeadlines, key)
	n.mergeQuiesceMu.Unlock()
}

func (n *Node) isMergeQuiesceExpired(step *cluster.TopologyStep, now time.Time) (bool, error) {
	ctx, cancel := context.WithTimeout(n.ctx, catalogControlHop)
	check, err := n.readAutomaticFence(ctx, step)
	cancel()
	if err == nil && check.Automatic {
		return now.Unix() >= check.FenceUntil, nil
	}
	return n.manualMergeExpired(step.GetId().GetChange(), now), nil
}

func (n *Node) mergeFence(source *raftReplica, step *cluster.TopologyStep) *cluster.TopologyStepId {
	report := n.admitMergeFence(source, step)
	id := proto.CloneOf(step.Id)
	id.Kind = report
	return id
}

func (n *Node) admitMergeFence(source *raftReplica, step *cluster.TopologyStep) cluster.TopologyStepKind {
	if found, err := source.shardState.MergeOutcome(step); found || err != nil {
		if found {
			n.clearMergeQuiesceDeadline(step.GetId().GetChange())
		}
		return mergeDecisionKind(step, err)
	}
	if n.inspection.Load() {
		return cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_MERGE_QUIESCE
	}
	expired, err := n.isMergeQuiesceExpired(step, time.Now())
	if err != nil {
		return cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_MERGE_QUIESCE
	}

	ctx, cancel := context.WithTimeout(n.ctx, mergeWindowBudget)
	defer cancel()
	report := cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_MERGE_QUIESCE
	_ = source.raft.WithProposalWindow(ctx, func(window *consensus.ProposalWindow) error {
		if found, err := source.shardState.MergeOutcome(step); found || err != nil {
			if found {
				n.clearMergeQuiesceDeadline(step.GetId().GetChange())
			}
			report = mergeDecisionKind(step, err)
			return err
		}
		var cmd []byte
		var buildErr error
		if !expired {
			cmd, buildErr = source.shardState.ProveMergeFence(window.Context(), step)
			if errors.Is(buildErr, mvcc.ErrMergeNotQuiesced) {
				expired, _ = n.isMergeQuiesceExpired(step, time.Now())
				if !expired {
					report = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_MERGE_QUIESCE
					return buildErr
				}
			} else if buildErr != nil {
				return buildErr
			}
		}
		if expired {
			cmd, buildErr = source.shardState.ExpireMergeQuiesce(step)
			if buildErr != nil {
				return buildErr
			}
		}
		outcome, propErr := window.Propose(cmd)
		if propErr != nil {
			return propErr
		}
		appliedErr := mvcc.CheckOutcome(outcome)
		if appliedErr == nil || errors.Is(appliedErr, mvcc.ErrMergeQuiesceExpired) {
			n.clearMergeQuiesceDeadline(step.GetId().GetChange())
			report = mergeDecisionKind(step, appliedErr)
			return nil
		}
		return appliedErr
	})
	return report
}

func (n *Node) absorbMergeSource(ctx context.Context, left *raftReplica, step *cluster.TopologyStep) *cluster.TopologyStepId {
	merge := step.GetMerge()
	if merge == nil || merge.GetRightSource().GetTarget() == nil || merge.GetMergedRoute().GetTarget() == nil {
		return nil
	}
	if found, err := left.shardState.MergeOutcome(step); found && err == nil {
		_ = n.ObserveRoute(merge.MergedRoute)
		return step.Id
	}

	absorbCtx, cancel := context.WithTimeout(ctx, mergeAbsorbBudget)
	defer cancel()

	var header *cluster.MergeSourceHeader
	var stagedHeader bool
	var nextEntry uint64
	var sawComplete bool

	// A frozen split seed can exceed a single Tarp batch. While there is
	// more to clear, replicate only the header. The right source stays
	// fenced and hidden until the complete digest is committed.
	stage := func(cmd []byte) error {
		pending := cmd
		cleaning := false
		for {
			out, err := left.raft.Propose(absorbCtx, pending)
			if err != nil {
				return err
			}
			err = mvcc.CheckOutcome(out)
			if errors.Is(err, mvcc.ErrMergeClearing) {
				if !cleaning {
					pending, err = mvcc.StageMergeChunkCommand(step, header, 0, nil)
					if err != nil {
						return err
					}
					cleaning = true
				}
				continue
			}
			if err != nil || !cleaning {
				return err
			}
			pending, cleaning = cmd, false
		}
	}

	handleFrame := func(frame *cluster.ExportMergeSourceResponse) error {
		switch {
		case frame.GetHeader() != nil:
			if header != nil {
				return errors.New("duplicate merge source header")
			}
			header = frame.GetHeader()
			return nil
		case frame.GetBatch() != nil:
			if header == nil {
				return errors.New("merge source batch arrived before header")
			}
			batch := frame.GetBatch().GetEntries()
			if len(batch) == 0 {
				return nil
			}
			var firstHeader *cluster.MergeSourceHeader
			if !stagedHeader {
				firstHeader = header
			}
			cmd, err := mvcc.StageMergeChunkCommand(step, firstHeader, nextEntry, batch)
			if err != nil {
				return err
			}
			if err := stage(cmd); err != nil {
				return err
			}
			stagedHeader = true
			nextEntry += uint64(len(batch))
			return nil
		case frame.GetComplete() != nil:
			if header == nil {
				return errors.New("merge source complete arrived before header")
			}
			if !stagedHeader {
				cmd, err := mvcc.StageMergeChunkCommand(step, header, 0, nil)
				if err != nil {
					return err
				}
				if err := stage(cmd); err != nil {
					return err
				}
				stagedHeader = true
			}
			commitCmd, err := mvcc.CommitMergeAbsorbCommand(step, frame.GetComplete())
			if err != nil {
				return err
			}
			out, err := left.raft.Propose(absorbCtx, commitCmd)
			if err != nil {
				return err
			}
			if err := mvcc.CheckOutcome(out); err != nil {
				return err
			}
			sawComplete = true
			return nil
		default:
			return errors.New("empty merge source frame")
		}
	}

	req := &cluster.ExportMergeSourceRequest{
		SourceTarget:  merge.RightSource.Target,
		LeftTarget:    step.Source.Target,
		MaxChunkBytes: mergeStreamBatchBytes,
	}
	if err := n.streamMergeSource(absorbCtx, merge.RightSource, req, handleFrame); err != nil || !sawComplete {
		if err != nil && n.ctx.Err() == nil {
			log.Printf("Store %d merge absorb %x into shard %d: %v",
				n.cfg.StoreID, step.Id.Change.RequestId, left.shardState.Target().ShardId, err)
		}
		return nil
	}
	_ = n.ObserveRoute(merge.MergedRoute)
	return step.Id
}

func (n *Node) streamMergeSource(
	ctx context.Context,
	rightSource *cluster.ShardRoute,
	req *cluster.ExportMergeSourceRequest,
	emit func(*cluster.ExportMergeSourceResponse) error,
) error {
	if !n.forceRemoteMergeExport.Load() {
		if localRight := n.localReplica(rightSource.Target.ShardId); localRight != nil &&
			localRight.shardState.MergeFenced() && proto.Equal(localRight.shardState.Target(), rightSource.Target) {
			return localRight.shardState.ExportMergeSource(ctx, req, emit)
		}
	}
	var failures error
	for _, rep := range rightSource.Replicas {
		storeID := rep.GetStore().GetStoreId()
		if storeID == n.cfg.StoreID && !n.forceRemoteMergeExport.Load() {
			continue
		}
		if err := n.registerStorePeer(rep.Store); err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		peer := n.storePeer(storeID)
		if peer == nil {
			failures = errors.Join(failures, fmt.Errorf("Store %d peer unavailable", storeID))
			continue
		}
		stream, err := peer.merge.ExportMergeSource(ctx, connect.NewRequest(req))
		if err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		var streamErr error
		for stream.Receive() {
			if err := emit(stream.Msg()); err != nil {
				streamErr = err
				break
			}
		}
		if err := stream.Close(); streamErr == nil && err != nil {
			streamErr = err
		}
		if streamErr == nil {
			return nil
		}
		failures = errors.Join(failures, streamErr)
	}
	if failures == nil {
		return errors.New("no merge source replica available")
	}
	return failures
}

func (n *Node) retireMergeSource(step *cluster.TopologyStep) *cluster.TopologyStepId {
	assigned := findReplicaAssignment(step.GetSource(), n.cfg.StoreID)
	if assigned == nil {
		return nil
	}
	n.clearMergeQuiesceDeadline(step.GetId().GetChange())
	if err := n.RetireReplica(step.Source.Target.ShardId, assigned.ReplicaId); err != nil {
		return nil
	}
	return step.Id
}
