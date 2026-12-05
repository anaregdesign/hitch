package node

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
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
			// A legacy restore using the same Store format may already have staged a seed.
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
	return errors.Join(cut.RestoreShard(ctx, index, data, route), data.Close())
}

func (n *Node) sealBackup() error {
	if !n.backupReady || n.cfg.BackupCutID == "" {
		return nil
	}
	seal := backup.Seal{
		CutID: n.cfg.BackupCutID, StoreID: n.cfg.StoreID,
		Incarnation: n.cfg.Incarnation, Catalog: n.catalog != nil,
	}
	for item, err := range n.assignments.ScanPrefix(context.Background(), replicaAssignmentPrefix) {
		if err != nil {
			return err
		}
		record, err := decodeAssignment(item.Value)
		if err != nil {
			return err
		}
		if record.Retired || !record.Ready {
			continue
		}
		id := record.Initial.Target.ShardId
		name := fmt.Sprint(id)
		if !record.Bootstrap {
			name = fmt.Sprintf("%d-replica-%d", id, record.ReplicaID)
		}
		seal.Replicas = append(seal.Replicas, backup.LocalReplica{ShardID: id, ReplicaID: record.ReplicaID, Name: name})
	}
	return backup.WriteSeal(n.cfg.DataDir, seal)
}

func (n *Node) blocksBackupRPC(role identity.Role, procedure string) bool {
	if n.cfg.BackupCutID == "" {
		return false
	}
	switch procedure {
	case clusterv1connect.TopologyAdminServiceSubmitTopologyChangeProcedure:
		return true
	case clusterv1connect.StoreKVServiceGetProcedure, clusterv1connect.StoreKVServiceBatchGetProcedure,
		clusterv1connect.StoreKVServiceScanProcedure, clusterv1connect.StoreKVServiceApplyProcedure,
		clusterv1connect.TransactionServicePrewriteProcedure, clusterv1connect.TransactionServiceFinishPrimaryProcedure,
		clusterv1connect.TransactionServiceGetPrimaryStatusProcedure,
		clusterv1connect.PlacementServiceAllocateTimestampProcedure, clusterv1connect.PlacementServiceAllocateOnePhaseTimestampsProcedure:
		return role == identity.CoordinatorRole
	default:
		return false
	}
}
