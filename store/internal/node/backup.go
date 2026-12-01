package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

const restoreLayoutName = "RESTORED-LAYOUT.json"

type restoredLayout struct {
	Format      int
	Requested   []byte
	Incarnation []byte
	Backup      [sha256.Size]byte
	Splits      [][]byte
}

func prepareRestore(cfg *config.Config) (*backup.Verified, error) {
	path := filepath.Join(cfg.DataDir, restoreLayoutName)
	raw, err := os.ReadFile(path)
	resuming := err == nil
	if !resuming && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	var prior restoredLayout
	if resuming {
		if err := json.Unmarshal(raw, &prior); err != nil {
			return nil, fmt.Errorf("read restored layout: %w", err)
		}
		if !cfg.Bootstrap || prior.Format != 1 || !bytes.Equal(prior.Requested, cfg.Incarnation) ||
			!bytes.Equal(prior.Incarnation, restoreIncarnation(prior.Requested, prior.Backup)) {
			return nil, errors.New("restored layout belongs to another Store startup incarnation")
		}
		cfg.InitialSplits = prior.Splits
	}
	if cfg.RestoreBackupDir == "" {
		if resuming {
			if _, err := os.Stat(filepath.Join(cfg.DataDir, "INITIALIZED")); err != nil {
				return nil, errors.New("unfinished restore requires the original HITCH_STORE_RESTORE_BACKUP_DIR")
			}
			cfg.Incarnation = prior.Incarnation
		}
		return nil, nil
	}
	if !cfg.Bootstrap {
		return nil, errors.New("a restored Store must provision fresh catalog voters")
	}
	verified, err := backup.Load(cfg.RestoreBackupDir)
	if err != nil {
		return nil, fmt.Errorf("verify restore backup: %w", err)
	}
	if bytes.Equal(cfg.Incarnation, verified.Manifest.Incarnation) {
		return nil, errors.New("restore requires a fresh cluster incarnation")
	}
	body, err := json.Marshal(verified.Manifest)
	if err != nil {
		return nil, err
	}
	next := restoredLayout{Format: 1, Requested: cfg.Incarnation, Backup: sha256.Sum256(body)}
	next.Incarnation = restoreIncarnation(next.Requested, next.Backup)
	for _, shard := range verified.Manifest.Shards[1:] {
		next.Splits = append(next.Splits, shard.Route.Range.Start)
	}
	if resuming {
		if next.Backup != prior.Backup {
			return nil, errors.New("new backup does not match the Store's restored layout")
		}
		cfg.Incarnation = prior.Incarnation
		return verified, nil
	}
	items, err := os.ReadDir(cfg.DataDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if len(items) != 0 {
		return nil, errors.New("restore requires a fresh Store directory")
	}
	if err := os.MkdirAll(cfg.DataDir, 0700); err != nil {
		return nil, err
	}
	raw, err = json.Marshal(next)
	if err != nil {
		return nil, err
	}
	if err := stageFile(path, raw); err != nil {
		return nil, err
	}
	cfg.InitialSplits = next.Splits
	cfg.Incarnation = next.Incarnation
	return verified, nil
}

func restoreIncarnation(requested []byte, backupDigest [sha256.Size]byte) []byte {
	identity := sha256.New()
	_, _ = identity.Write([]byte("hitch-restore-incarnation-v1\x00"))
	_, _ = identity.Write(requested)
	_, _ = identity.Write(backupDigest[:])
	return identity.Sum(nil)[:16]
}

func (n *Node) seedRestoredReplica(index int, record *replicaAssignment) error {
	if n.restoring == nil {
		return nil
	}
	seed, err := mvcc.BackupSeed(n.restoring.Images[index], record.Initial, n.restoring.Manifest.Timestamp)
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
		Incarnation: n.cfg.Incarnation, Catalog: n.clock != nil,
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
		clusterv1connect.PlacementServiceAllocateTimestampProcedure:
		return role == identity.GatewayRole
	default:
		return false
	}
}
