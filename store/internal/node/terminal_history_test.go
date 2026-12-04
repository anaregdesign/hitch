package node

import (
	"bytes"
	"testing"

	"github.com/anaregdesign/hitch/store/internal/catalog"
)

func TestTerminalHistoryWorkerWaitsForCatalogCertification(t *testing.T) {
	f := openQualificationCluster(t, "off", true)
	owner := f.leader(2)
	target := owner.node.localReplica(2).shardState.Target()
	request := f.onePhase(target, bytes.Repeat([]byte("receipt-"), 16), []byte("durable"))
	revision := f.apply(2, request)
	other := f.leader(3)
	if other == f.leader(catalogGroupID) {
		next := other.ID%3 + 1
		if err := other.node.localReplica(3).raft.TransferLeader(f.ctx, next); err != nil {
			t.Fatal(err)
		}
		f.wait("separate phase acknowledger and Catalog leader", func() bool {
			return f.stores[next].node.localReplica(3).raft.IsLeader()
		})
		other = f.stores[next]
	}
	sweeps := map[uint64]*terminalSweep{2: {}, 3: {}}
	step := func(peer *qualificationStore, group uint64) {
		t.Helper()
		r := peer.node.localReplica(group)
		if err := peer.node.operations.pruneTerminal(f.ctx, r, r.shardState.Target(), sweeps[group], func() string { return "" }); err != nil {
			t.Fatal(err)
		}
	}
	certification := func() catalog.PhaseFloor {
		return f.leader(catalogGroupID).node.catalog.PhaseFloor()
	}
	local := owner.node.localReplica(2).shardState
	step(owner, 2)
	through := request.ProposedCommitTs
	if got := certification(); got != (catalog.PhaseFloor{Through: through}) || local.PhaseFloor() != through {
		t.Fatalf("local apply did not leave the cut uncertified: %+v, local=%d", got, local.PhaseFloor())
	}
	plannable, err := local.PlanTerminalHistory(f.ctx, through, nil)
	if err != nil || len(plannable.Command) == 0 || sweeps[2].certified != 0 {
		t.Fatalf("uncertified sweep changed a reclaimable row or advanced its cursor: %+v, %v", sweeps[2], err)
	}
	step(other, 3) // Real Store-authenticated Catalog RPC from a non-Catalog leader.
	if got := certification(); got != (catalog.PhaseFloor{Through: through, Certified: through}) {
		t.Fatalf("current-shard acknowledgements did not certify the cut: %+v", got)
	}
	step(owner, 2)
	page, err := local.PlanTerminalHistory(f.ctx, through, nil)
	if err != nil || len(page.Command) != 0 || !sweeps[2].complete {
		t.Fatalf("certified worker did not retire the redundant representation: %+v, %v", sweeps[2], err)
	}
	f.stop(owner)
	owner.cfg.ReclaimTransactions = false
	f.start(owner.ID)
	f.wait("reopened shard keeps its durable phase floor while reclamation is off", func() bool {
		return owner.node.localReplica(2).shardState.PhaseFloor() == through
	})
	if got := f.apply(2, request); !bytes.Equal(got, revision) {
		t.Fatalf("exact 1PC replay after retirement and reopen changed revision: %x != %x", got, revision)
	}
}
