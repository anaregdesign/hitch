package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/identity"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("Online cluster backup failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	if len(os.Args) != 1 {
		return errors.New("cluster backup configuration uses environment variables and rejects command-line arguments")
	}
	destination := os.Getenv("HITCH_BACKUP_DEST_DIR")
	cut := os.Getenv("HITCH_BACKUP_CUT_ID")
	seedsRaw := os.Getenv("HITCH_STORE_SEEDS")
	operatorID := os.Getenv("HITCH_BACKUP_OPERATOR_ID")
	if strings.TrimSpace(destination) == "" || strings.TrimSpace(cut) == "" ||
		strings.TrimSpace(seedsRaw) == "" || strings.TrimSpace(operatorID) == "" {
		return errors.New("HITCH_BACKUP_DEST_DIR, HITCH_BACKUP_CUT_ID, HITCH_STORE_SEEDS, and HITCH_BACKUP_OPERATOR_ID are required")
	}
	seeds, err := config.ParseSeedStores(seedsRaw)
	if err != nil {
		return fmt.Errorf("HITCH_STORE_SEEDS: %w", err)
	}
	var incarnation []byte
	if incRaw := strings.TrimSpace(os.Getenv("HITCH_CLUSTER_INCARNATION")); incRaw != "" {
		incarnation, err = config.ParseIncarnation(incRaw)
		if err != nil {
			return fmt.Errorf("HITCH_CLUSTER_INCARNATION: %w", err)
		}
	}
	var backupID []byte
	if idRaw := strings.TrimSpace(os.Getenv("HITCH_BACKUP_ID")); idRaw != "" {
		backupID, err = hex.DecodeString(idRaw)
		if err != nil || len(backupID) != 16 {
			return errors.New("HITCH_BACKUP_ID must be 32 hexadecimal characters")
		}
	}
	var leaseTTL time.Duration
	if ttlRaw := strings.TrimSpace(os.Getenv("HITCH_BACKUP_LEASE_TTL")); ttlRaw != "" {
		leaseTTL, err = time.ParseDuration(ttlRaw)
		if err != nil || leaseTTL <= 0 {
			return errors.New("HITCH_BACKUP_LEASE_TTL must be a positive duration")
		}
	}
	credentials, err := identity.Load(identity.Files{
		CAFile:   os.Getenv("HITCH_TLS_CA_FILE"),
		CertFile: os.Getenv("HITCH_TLS_CERT_FILE"),
		KeyFile:  os.Getenv("HITCH_TLS_KEY_FILE"),
	}, identity.Identity{Role: identity.OperatorRole, ID: operatorID})
	if err != nil {
		return fmt.Errorf("load operator credentials: %w", err)
	}
	manifest, err := backup.CaptureOnline(ctx, backup.OnlineConfig{
		Seeds:       seeds,
		Incarnation: incarnation,
		Credentials: credentials,
		Destination: destination,
		CutID:       cut,
		BackupID:    backupID,
		LeaseTTL:    leaseTTL,
	})
	if err != nil {
		return err
	}
	_, err = fmt.Printf("Captured online backup cut %s with %d shards and timestamp %d; logical_sha256=%x\n",
		manifest.CutID, len(manifest.Shards), manifest.Timestamp, manifest.LogicalHash)
	return err
}
