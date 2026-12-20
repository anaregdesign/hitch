package node

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func snapshotExpired() error {
	err := connect.NewError(connect.CodeFailedPrecondition, errors.New("snapshot expired or no longer available"))
	detail, e := connect.NewErrorDetail(&cluster.SnapshotExpired{})
	if e == nil {
		err.AddDetail(detail)
	}
	return err
}

func (n *Node) OpenSnapshot(ctx context.Context, req *connect.Request[cluster.OpenSnapshotRequest]) (*connect.Response[cluster.OpenSnapshotResponse], error) {
	caller, err := n.permitSpace(ctx, req.Msg.GetKeyspace(), identity.CoordinatorRole)
	if err != nil {
		return nil, err
	}
	local := n.localReplica(catalogGroupID)
	if n.isShuttingDown() || local == nil || !local.raft.IsLeader() {
		return nil, rpcError(connect.CodeUnavailable, "catalog leader required")
	}
	q := req.Msg
	if !bytes.Equal(n.cfg.Incarnation, q.ClusterIncarnation) || len(q.SnapshotId) != 16 || !mvcc.ValidKeyspace(q.Keyspace) || q.TtlMs == 0 || q.TtlMs > catalog.MaxSnapshotTTLMillis {
		return nil, rpcError(connect.CodeInvalidArgument, "invalid snapshot scope or lease duration")
	}
	term, err := local.raft.QuorumLeaderTerm(ctx)
	if err != nil {
		return nil, proposalError(err)
	}
	cmd, err := catalog.OpenSnapshotCommand(q, caller.ID, uint64(time.Now().UnixMilli()))
	if err != nil {
		return nil, topologyError(err)
	}
	// Use the same ordering as a backup cut. Allocation cannot hand out
	// unused slots below this cut once the open has returned.
	var applied []byte
	if n.cfg.ClockUncertaintyMicros != 0 {
		applied, err = n.proposeTimeCut(ctx, local, term, cmd)
		if err != nil {
			return nil, err
		}
	} else {
		n.timestamps.drainForBackup(term)
		applied, err = local.raft.ProposeIfTerm(ctx, term, cmd)
		if err != nil {
			return nil, proposalError(err)
		}
	}
	opened, err := catalog.DecodeOpenSnapshot(applied)
	if err != nil {
		return nil, topologyError(err)
	}
	n.timestamps.advancePastBackup(opened.GetLease().GetReadTs())
	now := uint64(time.Now().UnixMilli())
	n.appliedBackupHoldTs.Store(n.catalog.MinActiveBackupTs(now))
	opened.RemainingMs, err = n.publishReadCut(ctx, snapshotCheck{Owner: caller.ID, Lease: opened.Lease})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(opened), nil
}

func (n *Node) CloseSnapshot(ctx context.Context, req *connect.Request[cluster.CloseSnapshotRequest]) (*connect.Response[cluster.CloseSnapshotResponse], error) {
	caller, err := n.permitSpace(ctx, req.Msg.GetLease().GetKeyspace(), identity.CoordinatorRole)
	if err != nil {
		return nil, err
	}
	local := n.localReplica(catalogGroupID)
	if n.isShuttingDown() || local == nil || !local.raft.IsLeader() {
		return nil, rpcError(connect.CodeUnavailable, "catalog leader required")
	}
	cmd, err := catalog.CloseSnapshotCommand(req.Msg.Lease, caller.ID, uint64(time.Now().UnixMilli()))
	if err != nil {
		return nil, topologyError(err)
	}
	applied, err := local.raft.Propose(ctx, cmd)
	if err != nil {
		return nil, proposalError(err)
	}
	closed, err := catalog.DecodeCloseSnapshot(applied)
	if err != nil {
		return nil, topologyError(err)
	}
	n.appliedBackupHoldTs.Store(n.catalog.MinActiveBackupTs(uint64(time.Now().UnixMilli())))
	return connect.NewResponse(closed), nil
}

// Only authenticated Stores can forward a pin check. Reader and operator
// pins share a quorum barrier but have distinct authorities and namespaces.
const snapshotCheckPath = "/internal/v1/snapshot/check"

type snapshotCheck struct {
	Owner  string                 `json:"owner,omitempty"`
	Lease  *cluster.SnapshotLease `json:"lease,omitempty"`
	Backup *backupPinCheck        `json:"backup,omitempty"`
}

// Called only after a Catalog quorum barrier, for both local and remote reads.
func (n *Node) pinRemaining(input snapshotCheck) uint64 {
	now := uint64(time.Now().UnixMilli())
	if input.Backup != nil {
		if input.Owner != "" || input.Lease != nil {
			return 0
		}
		return input.Backup.remaining(n.catalog, now)
	}
	if input.Lease == nil || input.Owner == "" {
		return 0
	}
	return n.catalog.SnapshotRemaining(input.Owner, input.Lease, now)
}

func (n *Node) serveSnapshotCheck(w http.ResponseWriter, r *http.Request) {
	caller, err := permit(r.Context(), identity.StoreRole)
	if err != nil {
		http.Error(w, "Store role required", http.StatusForbidden)
		return
	}
	var input snapshotCheck
	if !readSplitInspection(w, r, &input) {
		return
	}
	id, _ := caller.StoreID()
	ctx, cancel := context.WithTimeout(r.Context(), catalogControlHop)
	defer cancel()
	if err := n.catalogBarrier(ctx); err != nil || n.catalog.Store(id) == nil {
		http.Error(w, "Catalog unavailable", http.StatusServiceUnavailable)
		return
	}
	writeInspection(w, n.pinRemaining(input))
}

func (n *Node) pinDeadline(ctx context.Context, input snapshotCheck) (time.Time, error) {
	start := time.Now()
	var remaining uint64
	if local := n.localReplica(catalogGroupID); local != nil && local.raft.IsLeader() {
		if err := n.catalogBarrier(ctx); err != nil {
			return time.Time{}, err
		}
		remaining = n.pinRemaining(input)
	} else if err := n.callCatalogControl(ctx, snapshotCheckPath, input, &remaining); err != nil {
		return time.Time{}, proposalError(err)
	}
	maxTTL := catalog.MaxSnapshotTTLMillis
	if input.Backup != nil {
		maxTTL = catalog.MaxBackupTTLMs
	}
	deadline := start.Add(time.Duration(remaining) * time.Millisecond)
	if remaining == 0 || remaining > maxTTL || !time.Now().Before(deadline) {
		if input.Backup != nil {
			return time.Time{}, topologyError(catalog.ErrBackupPinExpired)
		}
		return time.Time{}, snapshotExpired()
	}
	return deadline, nil
}

func snapshotOperation(input *cluster.ReadSnapshotRequest) (proto.Message, *cluster.ShardTarget, error) {
	var op proto.Message
	var target *cluster.ShardTarget
	var keyspace string
	switch {
	case input.GetGet() != nil:
		q := input.GetGet()
		op, target, keyspace = q, q.Target, q.Request.GetKeyspace()
		if proto.Size(q.Request) > maxPublic {
			return nil, nil, rpcError(connect.CodeResourceExhausted, "request exceeds public limit")
		}
	case input.GetBatchGet() != nil:
		q := input.GetBatchGet()
		op, target, keyspace = q, q.Target, q.Request.GetKeyspace()
		if proto.Size(q.Request) > maxPublic {
			return nil, nil, rpcError(connect.CodeResourceExhausted, "request exceeds public limit")
		}
	case input.GetScan() != nil:
		q := input.GetScan()
		op, target, keyspace = q, q.Target, q.Keyspace
	default:
		return nil, nil, rpcError(connect.CodeInvalidArgument, "missing snapshot read")
	}
	l := input.Lease
	if !mvcc.ValidKeyspace(keyspace) || l.GetKeyspace() != keyspace || len(l.GetSnapshotId()) != 16 || l.ReadTs == 0 ||
		!bytes.Equal(target.GetClusterIncarnation(), l.ClusterIncarnation) || mvcc.HasReadViewToken(op) {
		return nil, nil, rpcError(connect.CodeInvalidArgument, "invalid snapshot request scope")
	}
	return op, target, nil
}

// A historical read never falls back to a new timestamp. Revalidate the
// Catalog after reading so expiry or a concurrent close discards the result.
func (n *Node) ReadSnapshot(ctx context.Context, req *connect.Request[cluster.ReadSnapshotRequest]) (*connect.Response[cluster.ReadSnapshotResponse], error) {
	caller, err := n.permitSpace(ctx, req.Msg.GetLease().GetKeyspace(), identity.CoordinatorRole)
	if err != nil {
		return nil, err
	}
	op, target, err := snapshotOperation(req.Msg)
	if err != nil {
		return nil, err
	}
	current, err := n.routeTarget(target)
	if err != nil {
		return nil, err
	}
	check := snapshotCheck{Owner: caller.ID, Lease: req.Msg.Lease}
	deadline, err := n.pinDeadline(ctx, check)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	ts := check.Lease.ReadTs
	if current.shardState.SnapshotFenced(ts) {
		// Subsequent pages reuse the already replicated fence. Require a fresh
		// quorum barrier and verify target, bounds and read floor at pin time.
		if err := current.raft.QuorumReadBarrier(ctx); err != nil {
			return nil, proposalError(err)
		}
	} else {
		command, err := mvcc.ReadFenceCommand(ts, op)
		if err != nil {
			return nil, stateError(err, current)
		}
		result, err := current.raft.Propose(ctx, command)
		if err != nil {
			return nil, proposalError(err)
		}
		if err := mvcc.CheckOutcome(result); err != nil {
			if errors.Is(err, mvcc.ErrReadTooOld) {
				return nil, snapshotExpired()
			}
			return nil, stateError(err, current)
		}
	}
	pin, err := current.shardState.PinSnapshotRead(ts, op)
	if err != nil {
		if errors.Is(err, mvcc.ErrReadTooOld) {
			return nil, snapshotExpired()
		}
		return nil, stateError(err, current)
	}
	defer pin.Close()
	reply := new(cluster.ReadSnapshotResponse)
	resolve := mvcc.WithPrimaryResolver(ctx, n.resolveBackupPrimary)
	switch q := op.(type) {
	case *cluster.GetRequest:
		r, e := pin.Get(resolve, q)
		if e != nil {
			return nil, backupExportError(e, current)
		}
		r.Response.ReadView = nil
		reply.Result = &cluster.ReadSnapshotResponse_Get{Get: r}
	case *cluster.BatchGetRequest:
		r, e := pin.BatchGet(resolve, q)
		if e != nil {
			return nil, backupExportError(e, current)
		}
		r.Response.ReadView = nil
		reply.Result = &cluster.ReadSnapshotResponse_BatchGet{BatchGet: r}
	case *cluster.ScanRequest:
		r, e := pin.Scan(resolve, q)
		if e != nil {
			return nil, backupExportError(e, current)
		}
		r.ReadView = nil
		reply.Result = &cluster.ReadSnapshotResponse_Scan{Scan: r}
	default:
		return nil, rpcError(connect.CodeInvalidArgument, "invalid snapshot read")
	}
	if _, err := n.pinDeadline(ctx, check); err != nil {
		return nil, err
	}
	if err := n.validateExactReadReplica(current, target); err != nil {
		return nil, err
	}
	if !time.Now().Before(deadline) {
		return nil, snapshotExpired()
	}
	if ctx.Err() != nil {
		return nil, proposalError(ctx.Err())
	}
	return connect.NewResponse(reply), nil
}
