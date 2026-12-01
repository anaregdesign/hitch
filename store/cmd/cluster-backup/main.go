package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/anaregdesign/hitch/store/internal/backup"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("Cluster backup failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	if len(os.Args) != 1 {
		return errors.New("cluster backup configuration uses environment variables and rejects command-line arguments")
	}
	source := os.Getenv("HITCH_BACKUP_SOURCE_DIRS")
	destination := os.Getenv("HITCH_BACKUP_DEST_DIR")
	cut := os.Getenv("HITCH_BACKUP_CUT_ID")
	if strings.TrimSpace(source) == "" || strings.TrimSpace(destination) == "" || cut == "" {
		return errors.New("HITCH_BACKUP_SOURCE_DIRS, HITCH_BACKUP_DEST_DIR and HITCH_BACKUP_CUT_ID are required")
	}
	manifest, err := backup.Capture(ctx, strings.Split(source, ","), destination, cut)
	if err != nil {
		return err
	}
	_, err = fmt.Printf("Captured backup cut %s with %d shards and timestamp %d; logical_sha256=%x\n", manifest.CutID, len(manifest.Shards), manifest.Timestamp, manifest.LogicalHash)
	return err
}
