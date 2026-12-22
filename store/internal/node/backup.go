package node

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

// Stage every application generation before opening any Raft replica. INITIALIZED
// is written only after the catalog, assignments and journals are also durable.
func (n *Node) stageRestore(ctx context.Context, cut *backup.Verified, routes []*cluster.ShardRoute) error {
	for i, route := range routes {
		id := route.Target.ShardId
		if err := n.stageRestoreShard(ctx, cut, i, route); err != nil {
			return fmt.Errorf("stage restored shard %d: %w", id, err)
		}
	}
	return ctx.Err()
}

func (n *Node) stageRestoreShard(ctx context.Context, cut *backup.Verified, index int, route *cluster.ShardRoute) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	id := route.Target.ShardId
	dir := filepath.Join(n.cfg.DataDir, fmt.Sprintf("state-%d", id))
	record, err := n.loadAssignment(id)
	if err != nil {
		return err
	}
	if record != nil {
		if len(record.Seed) != 0 {
			return nil
		}
		if _, err := os.Stat(filepath.Join(dir, "CURRENT")); err != nil {
			return err
		}
	}
	data, err := mvcc.Open(dir, route.Target, route.Range, n.tarpMetrics.Database("data", "state"))
	if err != nil {
		return err
	}
	if err := data.ConfigureMessaging(n.cfg.Messaging); err != nil {
		return errors.Join(err, data.Close())
	}
	return errors.Join(cut.RestoreShard(ctx, index, data, route), data.Close())
}

func (n *Node) BeginOnlineBackup(ctx context.Context, req *connect.Request[cluster.BeginOnlineBackupRequest]) (*connect.Response[cluster.BeginOnlineBackupResponse], error) {
	if _, err := permit(ctx, identity.OperatorRole); err != nil {
		return nil, err
	}
	local := n.localReplica(catalogGroupID)
	if n.isShuttingDown() || local == nil || !local.raft.IsLeader() {
		return nil, rpcError(connect.CodeUnavailable, "catalog leader required")
	}
	nowUnixMs := uint64(time.Now().UnixMilli())
	command, err := catalog.BeginOnlineBackupCommand(req.Msg, nowUnixMs)
	if err != nil {
		return nil, topologyError(err)
	}
	var applied []byte
	if n.cfg.ClockUncertaintyMicros != 0 {
		term, err := local.raft.QuorumLeaderTerm(ctx)
		if err != nil {
			return nil, proposalError(err)
		}
		applied, err = n.proposeTimeCut(ctx, local, term, command)
		if err != nil {
			return nil, err
		}
	} else if n.cfg.CatalogTimestampWindow > 1 {
		term, err := local.raft.QuorumLeaderTerm(ctx)
		if err != nil {
			return nil, proposalError(err)
		}
		existing, statusErr := n.catalog.OnlineBackupStatus(req.Msg.GetClusterIncarnation(), req.Msg.GetBackupId(), nowUnixMs)
		if statusErr == nil && len(existing.GetActivePins()) == 0 {
			n.timestamps.drainForBackup(term)
		}
		applied, err = local.raft.ProposeIfTerm(ctx, term, command)
		if err != nil {
			return nil, proposalError(err)
		}
	} else {
		applied, err = local.raft.Propose(ctx, command)
		if err != nil {
			return nil, proposalError(err)
		}
	}
	resp, err := catalog.DecodeBeginOnlineBackup(applied)
	if errors.Is(err, catalog.ErrExhausted) {
		// A higher timestamp cannot restore capacity. Stop leader retries.
		return nil, connect.NewError(connect.CodeOutOfRange, err)
	}
	if err != nil {
		return nil, topologyError(err)
	}
	if n.cfg.CatalogTimestampWindow > 1 {
		n.timestamps.advancePastBackup(resp.GetPin().GetBackupTs())
	}
	n.appliedBackupHoldTs.Store(n.catalog.MinActiveBackupTs(nowUnixMs))
	pin := resp.GetPin()
	remaining, err := n.publishReadCut(ctx, snapshotCheck{Backup: &backupPinCheck{Incarnation: pin.GetClusterIncarnation(), ID: pin.GetBackupId(), Cut: pin.GetBackupTs()}})
	if err != nil {
		return nil, err
	}
	pin.LeaseRemainingMs = remaining
	return connect.NewResponse(resp), nil
}

func (n *Node) RenewOnlineBackup(ctx context.Context, req *connect.Request[cluster.RenewOnlineBackupRequest]) (*connect.Response[cluster.RenewOnlineBackupResponse], error) {
	if _, err := permit(ctx, identity.OperatorRole); err != nil {
		return nil, err
	}
	local := n.localReplica(catalogGroupID)
	if n.isShuttingDown() || local == nil || !local.raft.IsLeader() {
		return nil, rpcError(connect.CodeUnavailable, "catalog leader required")
	}
	nowUnixMs := uint64(time.Now().UnixMilli())
	command, err := catalog.RenewOnlineBackupCommand(req.Msg, nowUnixMs)
	if err != nil {
		return nil, topologyError(err)
	}
	applied, err := local.raft.Propose(ctx, command)
	if err != nil {
		return nil, proposalError(err)
	}
	resp, err := catalog.DecodeRenewOnlineBackup(applied)
	if err != nil {
		return nil, topologyError(err)
	}
	n.appliedBackupHoldTs.Store(n.catalog.MinActiveBackupTs(nowUnixMs))
	return connect.NewResponse(resp), nil
}

func (n *Node) ReleaseOnlineBackup(ctx context.Context, req *connect.Request[cluster.ReleaseOnlineBackupRequest]) (*connect.Response[cluster.ReleaseOnlineBackupResponse], error) {
	if _, err := permit(ctx, identity.OperatorRole); err != nil {
		return nil, err
	}
	local := n.localReplica(catalogGroupID)
	if n.isShuttingDown() || local == nil || !local.raft.IsLeader() {
		return nil, rpcError(connect.CodeUnavailable, "catalog leader required")
	}
	nowUnixMs := uint64(time.Now().UnixMilli())
	command, err := catalog.ReleaseOnlineBackupCommand(req.Msg, nowUnixMs)
	if err != nil {
		return nil, topologyError(err)
	}
	applied, err := local.raft.Propose(ctx, command)
	if err != nil {
		return nil, proposalError(err)
	}
	resp, err := catalog.DecodeReleaseOnlineBackup(applied)
	if err != nil {
		return nil, topologyError(err)
	}
	n.appliedBackupHoldTs.Store(n.catalog.MinActiveBackupTs(nowUnixMs))
	return connect.NewResponse(resp), nil
}

func (n *Node) GetOnlineBackup(ctx context.Context, req *connect.Request[cluster.GetOnlineBackupRequest]) (*connect.Response[cluster.GetOnlineBackupResponse], error) {
	if _, err := permit(ctx, identity.OperatorRole); err != nil {
		return nil, err
	}
	if err := n.catalogBarrier(ctx); err != nil {
		return nil, err
	}
	nowUnixMs := uint64(time.Now().UnixMilli())
	if n.catalog.HasExpiredBackupPins(nowUnixMs) {
		if local := n.localReplica(catalogGroupID); local != nil && local.raft.IsLeader() {
			if reclaimCmd, cmdErr := catalog.ReclaimExpiredBackupsCommand(n.cfg.Incarnation, nowUnixMs); cmdErr == nil {
				if applied, propErr := local.raft.Propose(ctx, reclaimCmd); propErr == nil {
					_ = catalog.DecodeReclaimExpiredBackups(applied)
				}
			}
		}
	}
	resp, err := n.catalog.OnlineBackupStatus(req.Msg.GetClusterIncarnation(), req.Msg.GetBackupId(), nowUnixMs)
	if err != nil {
		return nil, topologyError(err)
	}
	n.appliedBackupHoldTs.Store(resp.GetMinActiveBackupTs())
	return connect.NewResponse(resp), nil
}

type backupPinCheck struct {
	Incarnation []byte `json:"incarnation"`
	ID          []byte `json:"backup_id"`
	Cut         uint64 `json:"backup_ts"`
}

func (b *backupPinCheck) remaining(c *catalog.Machine, now uint64) uint64 {
	// The status API allows unfiltered requests. Export authorization never does.
	if len(b.Incarnation) == 0 || len(b.ID) != catalog.BackupIDBytes || b.Cut == 0 {
		return 0
	}
	status, err := c.OnlineBackupStatus(b.Incarnation, b.ID, now)
	if err != nil || len(status.ActivePins) != 1 || status.ActivePins[0].BackupTs != b.Cut {
		return 0
	}
	return status.ActivePins[0].LeaseRemainingMs
}

func (n *Node) ExportBackupRange(
	ctx context.Context,
	req *connect.Request[cluster.ExportBackupRangeRequest],
	stream *connect.ServerStream[cluster.ExportBackupRangeResponse],
) error {
	if _, err := permit(ctx, identity.OperatorRole); err != nil {
		return err
	}
	current, err := n.routeTarget(req.Msg.GetTarget())
	if err != nil {
		return err
	}
	cmd, err := mvcc.BackupReadFenceCommand(req.Msg)
	if err != nil {
		return stateError(err, current)
	}
	// Never advance a durable shard fence from an unverified operator timestamp.
	check := snapshotCheck{Backup: &backupPinCheck{
		Incarnation: req.Msg.Target.ClusterIncarnation, ID: req.Msg.BackupId, Cut: req.Msg.BackupTs,
	}}
	deadline, err := n.pinDeadline(ctx, check)
	if err != nil {
		return err
	}
	fenceCtx, cancel := context.WithDeadline(ctx, deadline)
	result, err := current.raft.Propose(fenceCtx, cmd)
	cancel()
	if err != nil {
		return proposalError(err)
	}
	if err := mvcc.CheckOutcome(result); err != nil {
		return backupExportError(err, current)
	}
	if err := n.validateCurrentReadReplica(current, req.Msg.GetTarget()); err != nil {
		return err
	}
	pin, err := current.shardState.OpenBackupExport(req.Msg)
	if err != nil {
		return backupExportError(err, current)
	}
	defer pin.Close()

	headerRoute := routeFor(current)
	exportedRange := pin.Route().GetRange()
	headerRoute.Range = exportedRange
	if err := stream.Send(&cluster.ExportBackupRangeResponse{
		Frame: &cluster.ExportBackupRangeResponse_Header{
			Header: &cluster.BackupRangeHeader{
				Route:         headerRoute,
				ExportedRange: proto.CloneOf(exportedRange),
				AppliedIndex:  pin.AppliedIndex(),
			},
		},
	}); err != nil {
		return err
	}

	resolveCtx := mvcc.WithPrimaryResolver(ctx, n.resolveBackupPrimary)
	complete, err := pin.Export(resolveCtx, req.Msg.GetMaxChunkBytes(), func(batch *cluster.BackupRecordBatch) error {
		return stream.Send(&cluster.ExportBackupRangeResponse{
			Frame: &cluster.ExportBackupRangeResponse_Batch{
				Batch: batch,
			},
		})
	})
	if err != nil {
		return backupExportError(err, current)
	}
	// Export may outlive the initial TTL because the operator renews the
	// lease. Require the same cut before certifying any streamed prefix.
	if _, err := n.pinDeadline(ctx, check); err != nil {
		return err
	}
	return stream.Send(&cluster.ExportBackupRangeResponse{
		Frame: &cluster.ExportBackupRangeResponse_Complete{
			Complete: complete,
		},
	})
}

func backupExportError(err error, current *raftReplica) error {
	if errors.Is(err, mvcc.ErrReadTooOld) {
		return connect.NewError(connect.CodeFailedPrecondition, err)
	}
	var pending *mvcc.PendingIntentError
	if errors.As(err, &pending) {
		if pending.Cause != nil {
			return pending.Cause
		}
		return connect.NewError(connect.CodeUnavailable, err)
	}
	return stateError(err, current)
}

func (n *Node) resolveBackupPrimary(ctx context.Context, txn *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
	delay := 25 * time.Millisecond
	for ctx.Err() == nil {
		status, err := n.lookupPrimary(ctx, txn)
		if err != nil {
			return nil, err
		}
		if status.GetCommitted() != nil || status.GetRolledBack() != nil {
			return status, nil
		}
		expired, expErr := n.expireRemotePrimary(ctx, txn)
		if expErr == nil && (expired.GetCommitted() != nil || expired.GetRolledBack() != nil) {
			return expired, nil
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, proposalError(ctx.Err())
		case <-timer.C:
		}
		if delay < 150*time.Millisecond {
			delay *= 2
		}
	}
	return nil, proposalError(ctx.Err())
}
