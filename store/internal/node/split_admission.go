package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const (
	splitCapacityPath  = "/internal/v1/topology/split-capacity"
	splitCapacityLimit = 4096
	splitWindowBudget  = 10 * time.Second
	splitVoterBudget   = 2 * time.Second
	splitRetryDelay    = 3 * time.Second
)

type splitCapacityRequest struct {
	Target    *cluster.ShardTarget
	Term      uint64
	Index     uint64
	SeedBytes uint64
	Automatic bool
	MaxLag    uint64
}

func (n *Node) splitFence(parent *raftReplica, step *cluster.TopologyStep) *cluster.TopologyStepId {
	report, err := n.admitSplit(parent, step, n.prepareAutomaticFence)
	if n.operations != nil {
		n.operations.recordSplitPreflight(report, err)
	}
	if err != nil && n.ctx.Err() == nil &&
		report != cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_REJECT_SPLIT_SEED &&
		report != cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_EXPIRE_AUTOMATIC_SPLIT {
		log.Printf("Store %d split %x pre-fence reconciliation: %v", n.cfg.StoreID, step.Id.Change.RequestId, err)
	}
	id := proto.CloneOf(step.Id)
	id.Kind = report
	return id
}

func splitDecisionKind(step *cluster.TopologyStep, outcome error) cluster.TopologyStepKind {
	switch {
	case errors.Is(outcome, mvcc.ErrSplitSeedTooLarge):
		return cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_REJECT_SPLIT_SEED
	case errors.Is(outcome, mvcc.ErrSplitExpired):
		return cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_EXPIRE_AUTOMATIC_SPLIT
	case outcome == nil:
		return step.Id.Kind
	default:
		return cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_WINDOW
	}
}

func (n *Node) admitSplit(parent *raftReplica, step *cluster.TopologyStep,
	prepare func(context.Context, *raftReplica, *cluster.TopologyStep) (*splitFenceGuard, error),
) (cluster.TopologyStepKind, error) {
	if found, err := parent.shardState.SplitOutcome(step); err != nil || found {
		return splitDecisionKind(step, err), err
	}
	var guard *splitFenceGuard
	if prepare != nil {
		ctx, cancel := context.WithTimeout(n.ctx, splitAssessmentTimeout)
		var err error
		guard, err = prepare(ctx, parent, step)
		cancel()
		if err != nil {
			return cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_WINDOW, err
		}
	}
	check := splitCapacityRequest{Target: step.Source.Target}
	if guard != nil {
		check.Automatic, check.MaxLag = true, guard.lag
	}
	if !guard.expired() {
		if guard != nil && !time.Now().Before(guard.freshTil) {
			return cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_WINDOW, errors.New("automatic split samples or capacity evidence are stale")
		}
		if n.inspection.Load() {
			return cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_WINDOW, errors.New("Store is verifying an isolated restore")
		}
		statusCtx, cancelStatus := context.WithTimeout(n.ctx, splitVoterBudget)
		status, err := parent.raft.Status(statusCtx)
		cancelStatus()
		if err != nil {
			return cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_WINDOW, err
		}
		// Check reachability and the minimum reserve before pausing proposals.
		// Inside the window, check the exact seed cost against the drained index.
		check.Term, check.Index = status.GetTerm(), parent.raft.Applied()
		if err := n.checkSplitVoters(n.ctx, step.Source.Replicas, check); err != nil {
			return cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_CAPACITY, err
		}
		select {
		case n.captureSlots <- struct{}{}:
			defer func() { <-n.captureSlots }()
		default:
			return cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_WINDOW, consensus.ErrCheckpointBusy
		}
	}
	ctx, cancel := context.WithTimeout(n.ctx, splitWindowBudget)
	defer cancel()
	report := cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_WINDOW
	err := parent.raft.WithProposalWindow(ctx, func(window *consensus.ProposalWindow) error {
		ctx := window.Context()
		if found, err := parent.shardState.SplitOutcome(step); found || err != nil {
			report = splitDecisionKind(step, err)
			return err
		}
		var proof mvcc.SplitProof
		if !guard.expired() {
			if guard != nil {
				if current, serving := localSplitEpoch(parent, check.Target); !serving || current != guard.epoch {
					return errors.New("automatic split sample leadership changed")
				}
				if guard.minBytes > 0 {
					size, err := parent.shardState.EstimateRangeBytes(ctx, check.Target, guard.minBytes-1)
					if err != nil {
						return err
					}
					if size < guard.minBytes {
						return errors.New("shard is below the automatic split threshold")
					}
				}
			}
			var err error
			proof, err = parent.shardState.ProveSplit(ctx, step)
			if err != nil {
				return err
			}
		}
		if proof.SeedBytes != 0 {
			if guard != nil && proof.SeedBytes > guard.maxSeed {
				report = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_CAPACITY
				return errors.New("exact child seed exceeds the measured automatic split budget")
			}
			check.Term, check.Index, check.SeedBytes = window.Term(), parent.raft.Applied(), proof.SeedBytes
			if err := n.checkSplitVoters(ctx, step.Source.Replicas, check); err != nil {
				report = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_CAPACITY
				return err
			}
			if guard != nil {
				if err := n.confirmAutomaticFence(ctx, step, guard); err != nil {
					return err
				}
			}
		}
		if guard.expired() {
			command, err := parent.shardState.ExpireSplit(step)
			if err != nil {
				return err
			}
			proof.Command = command
		}
		report = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_AWAIT_SPLIT_FENCE
		outcome, err := window.Propose(proof.Command)
		if err != nil {
			if errors.Is(err, consensus.ErrNotLeader) || errors.Is(err, consensus.ErrProposalWindow) ||
				errors.Is(err, consensus.ErrCheckpointPressure) {
				report = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_WINDOW
			}
			return err
		}
		err = mvcc.CheckOutcome(outcome)
		report = splitDecisionKind(step, err)
		return err
	})
	return report, err
}

func (n *Node) checkSplitVoters(ctx context.Context, voters []*cluster.ShardReplica, check splitCapacityRequest) error {
	ctx, cancel := context.WithTimeout(ctx, splitVoterBudget)
	defer cancel()
	body, err := json.Marshal(check)
	if err != nil {
		return err
	}
	var workers sync.WaitGroup
	failures := make([]error, len(voters))
	for i, voter := range voters {
		workers.Go(func() {
			id := voter.GetStore().GetStoreId()
			var err error
			if id == n.cfg.StoreID {
				err = n.checkSplitVoter(ctx, id, check)
			} else if peer := n.storePeer(id); peer != nil {
				err = peer.checkSplitCapacity(ctx, body)
			} else {
				err = errors.New("voter endpoint is not registered")
			}
			if err != nil {
				failures[i] = fmt.Errorf("split capacity on Store %d: %w", id, err)
			}
		})
	}
	workers.Wait()
	return errors.Join(failures...)
}

func (p *storePeer) checkSplitCapacity(ctx context.Context, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.origin+splitCapacityPath, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		return nil
	}
	detail, err := io.ReadAll(io.LimitReader(resp.Body, splitCapacityLimit))
	if err != nil {
		return err
	}
	return fmt.Errorf("capacity check returned %d: %s", resp.StatusCode, bytes.TrimSpace(detail))
}

func (n *Node) serveSplitCapacity(w http.ResponseWriter, r *http.Request) {
	caller, err := permit(r.Context(), identity.StoreRole)
	if err != nil {
		http.Error(w, "Store role required", http.StatusForbidden)
		return
	}
	id, ok := caller.StoreID()
	if !ok {
		http.Error(w, "valid Store identity required", http.StatusForbidden)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, splitCapacityLimit))
	var check splitCapacityRequest
	if err != nil || json.Unmarshal(body, &check) != nil || check.Target == nil ||
		check.Term == 0 || check.Index == 0 || check.SeedBytes > mvcc.MaxSplitSeedBytes {
		http.Error(w, "invalid split capacity request", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), splitVoterBudget)
	defer cancel()
	if err := n.checkSplitVoter(ctx, id, check); err != nil {
		code := http.StatusServiceUnavailable
		if errors.Is(err, checkpoint.ErrSpace) {
			code = http.StatusInsufficientStorage
		}
		http.Error(w, err.Error(), code)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (n *Node) checkSplitVoter(ctx context.Context, leaderStore uint64, check splitCapacityRequest) error {
	if n.inspection.Load() {
		return errors.New("Store is verifying an isolated restore")
	}
	local := n.localReplica(check.Target.GetShardId())
	if local == nil || local.shardState == nil {
		return errors.New("parent replica is not available")
	}
	if check.Automatic && n.splitMaintenanceActive() {
		return errors.New("Store maintenance conflicts with automatic split admission")
	}
	if local.raft.Applied() < check.Index {
		if err := local.raft.QuorumReadBarrier(ctx); err != nil {
			return err
		}
	}
	status, err := local.raft.Status(ctx)
	if err != nil {
		return err
	}
	if local.raft.Applied() < check.Index || !proto.Equal(local.shardState.Target(), check.Target) ||
		status.GetTerm() != check.Term || status.Lead == 0 || local.storeForReplica(status.Lead) != leaderStore {
		return errors.New("parent target, leadership term or applied index not confirmed")
	}
	if check.Automatic && (local.raft.OperationalState().SnapshotInProgress ||
		!withinSplitLag(status.GetCommit(), local.raft.Applied(), check.MaxLag)) {
		return errors.New("automatic split voter is checkpointing or exceeds its apply lag budget")
	}
	// Available bytes already exclude the live parent, retained journals and
	// in-progress stages. Allow a full seed and a coexisting child generation.
	return n.checkSplitSpace(2 * check.SeedBytes)
}

func (n *Node) checkSplitSpace(required uint64) error {
	if n.forceLowSplitSpace.Load() {
		return fmt.Errorf("Store data filesystem: %w", checkpoint.ErrSpace)
	}
	if err := checkpoint.CheckSpace(n.cfg.DataDir, required); err != nil {
		return fmt.Errorf("Store data filesystem: %w", err)
	}
	if err := checkpoint.CheckSpace(n.snapshotStaging, required); err != nil {
		return fmt.Errorf("checkpoint staging filesystem: %w", err)
	}
	return nil
}
