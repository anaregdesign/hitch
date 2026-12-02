package node

import (
	"context"
	"crypto/sha256"
	"fmt"

	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func (n *Node) stageRestoreSeed(index int, record *replicaAssignment) error {
	if n.restoring == nil {
		return nil
	}
	seed, err := mvcc.RestoreSeed(n.restoring.Images[index], record.Initial, n.restoring.Manifest.Timestamp)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(seed)
	record.Seed = digest[:]
	return stageFile(n.seedPath(record), seed)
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
		clusterv1connect.TransactionServicePrewriteProcedure:
		return role == identity.GatewayRole
	case clusterv1connect.TransactionServiceFinishPrimaryProcedure, clusterv1connect.TransactionServiceGetPrimaryStatusProcedure,
		clusterv1connect.PlacementServiceAllocateTimestampProcedure, clusterv1connect.PlacementServiceAllocateOnePhaseTimestampsProcedure:
		return role == identity.GatewayRole
	default:
		return false
	}
}
