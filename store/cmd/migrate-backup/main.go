package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/config"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.LookupEnv, os.Stdout); err != nil {
		slog.Error("Backup cut migration failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, lookup func(string) (string, bool), stdout io.Writer) error {
	cfg, err := config.ParseMigrateBackup(args, lookup)
	if err != nil {
		return err
	}
	manifest, err := backup.Migrate(ctx, cfg.Options)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(
		stdout,
		"Migrated backup cut %s to format %d with %d shards and timestamp %d; logical_sha256=%x\n",
		manifest.CutID, manifest.Format, len(manifest.Shards), manifest.Timestamp, manifest.LogicalHash,
	)
	return err
}
