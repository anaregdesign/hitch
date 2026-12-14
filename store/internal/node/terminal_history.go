package node

import (
	"context"
	"errors"
	"net/http"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const phaseFloorPath = "/internal/v1/transaction/phase-floor"

// Eligibility can change with wall time alone after the first sweep
// records a terminal decision. Re-planning does not shorten the receipt
// window, which is rechecked against the replicated time in the command.
const terminalReviewInterval = time.Minute

type phaseFloorInput struct {
	Target  *cluster.ShardTarget `json:"target,omitempty"`
	Through uint64               `json:"through,omitempty"`
}

func (n *Node) servePhaseFloor(w http.ResponseWriter, r *http.Request) {
	caller, err := permit(r.Context(), identity.StoreRole)
	if err != nil {
		http.Error(w, "Store role required", http.StatusForbidden)
		return
	}
	id, _ := caller.StoreID()
	var input phaseFloorInput
	if !readSplitInspection(w, r, &input) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), catalogControlHop)
	defer cancel()
	result, err := n.phaseFloor(ctx, id, input)
	if err != nil {
		http.Error(w, "Catalog phase floor unavailable", http.StatusServiceUnavailable)
		return
	}
	writeInspection(w, result)
}

func (n *Node) phaseFloor(ctx context.Context, store uint64, input phaseFloorInput) (catalog.PhaseFloor, error) {
	if !n.cfg.ReclaimTransactions || n.inspection.Load() {
		return catalog.PhaseFloor{}, errors.New("transaction retirement is disabled or suspended")
	}
	if err := n.catalogBarrier(ctx); err != nil {
		return catalog.PhaseFloor{}, err
	}
	if n.catalog.MinActiveBackupTs(uint64(time.Now().UnixMilli())) > 0 {
		return catalog.PhaseFloor{}, errors.New("transaction retirement is deferred during active online backup")
	}
	if n.catalog.Store(store) == nil {
		return catalog.PhaseFloor{}, catalog.ErrStoreNotRegistered
	}
	local := n.localReplica(catalogGroupID)
	current := n.catalog.PhaseFloor()
	if input.Target == nil && current.Through != current.Certified {
		return current, nil
	}
	request := catalog.PhaseRequest{Store: store, Target: input.Target, Through: input.Through}
	if input.Target == nil && n.cfg.ClockUncertaintyMicros != 0 {
		cut, err := n.allocateTimestamps(ctx, 1, current.Through)
		if err != nil {
			return catalog.PhaseFloor{}, err
		}
		request.HasMaxThrough, request.MaxThrough = true, cut
	} else if input.Target == nil && n.cfg.CatalogTimestampWindow > 1 {
		term, err := local.raft.QuorumLeaderTerm(ctx)
		if err != nil {
			return catalog.PhaseFloor{}, err
		}
		cut := n.timestamps.fencePhaseCut(term, n.catalog.TimestampHighWater())
		if cut <= current.Through {
			return current, nil
		}
		request.HasMaxThrough = true
		request.MaxThrough = cut
	}
	command, err := catalog.PhaseCommand(request)
	if err != nil {
		return catalog.PhaseFloor{}, err
	}
	result, err := local.raft.Propose(ctx, command)
	if err != nil {
		return catalog.PhaseFloor{}, err
	}
	return catalog.DecodePhaseFloor(result)
}

func (n *Node) requestPhaseFloor(ctx context.Context, input phaseFloorInput) (catalog.PhaseFloor, error) {
	if local := n.localReplica(catalogGroupID); local != nil && local.raft.IsLeader() {
		return n.phaseFloor(ctx, n.cfg.StoreID, input)
	}
	var result catalog.PhaseFloor
	err := n.callCatalogControl(ctx, phaseFloorPath, input, &result)
	return result, err
}

type terminalSweep struct {
	acknowledged uint64
	certified    uint64
	after        []byte
	complete     bool
	waiting      bool
	newer        bool
	reviewAt     time.Time
}

func (s *terminalSweep) begin(certified uint64, now time.Time) {
	if s.certified == 0 || s.complete && (certified > s.certified || !now.Before(s.reviewAt)) {
		s.certified = certified
		s.after, s.complete = nil, false
	}
	s.newer = certified > s.certified
}

func (o *Operations) pruneTerminal(ctx context.Context, replica *raftReplica, target *cluster.ShardTarget,
	sweep *terminalSweep, pressure func() string,
) error {
	if o.node.appliedBackupHoldTs.Load() > 0 {
		return nil
	}
	floor, err := o.node.requestPhaseFloor(ctx, phaseFloorInput{})
	if err != nil {
		return err
	}
	machine := replica.shardState
	if floor.Through > sweep.acknowledged && floor.Through > floor.Certified {
		sealed := true
		if machine.PhaseFloor() < floor.Through {
			command, err := mvcc.PhaseSealCommand(target, floor.Through)
			if err != nil {
				return err
			}
			result, err := replica.raft.Propose(ctx, command)
			if err != nil {
				return err
			}
			if err := mvcc.CheckOutcome(result); err != nil {
				if !errors.Is(err, mvcc.ErrPending) {
					return err
				}
				o.recordDeferral("transaction_drain")
				sealed = false
			}
		}
		if sealed {
			if !replica.raft.IsLeader() || !proto.Equal(target, machine.Target()) {
				return mvcc.ErrStaleTarget
			}
			floor, err = o.node.requestPhaseFloor(ctx, phaseFloorInput{Target: target, Through: floor.Through})
			if err != nil {
				return err
			}
			sweep.acknowledged = floor.Through
		}
	}
	sweep.waiting = floor.Through > floor.Certified
	if floor.Certified == 0 || floor.Certified > machine.PhaseFloor() {
		return nil
	}
	sweep.begin(floor.Certified, time.Now())
	slice := maintenanceSlice{debt: machine.PersistenceDebt}
	for !sweep.complete {
		if reason := pressure(); reason != "" {
			o.recordDeferral(reason)
			return nil
		}
		if ok, err := slice.admit(ctx, o); !ok {
			return err
		}
		page, err := machine.PlanTerminalHistory(ctx, sweep.certified, sweep.after)
		if err != nil {
			return err
		}
		if len(page.Command) != 0 {
			result, err := replica.raft.Propose(ctx, page.Command)
			if err != nil {
				return err
			}
			reclaimed, err := mvcc.PrunedHistoryBytes(result)
			if err != nil {
				return err
			}
			o.mu.Lock()
			o.terminalReclaimed += reclaimed
			o.mu.Unlock()
		}
		sweep.after, sweep.complete = page.Before, page.Before == nil
	}
	if slice.pages != 0 {
		sweep.reviewAt = time.Now().Add(terminalReviewInterval)
	}
	return nil
}
