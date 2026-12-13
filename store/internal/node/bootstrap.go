package node

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/config"
)

func supportsStorageFormat(cfg *config.Config, format int) bool {
	if format <= 0 || uint64(format) > uint64(^uint32(0)) {
		return false
	}
	var minCfg, maxCfg uint32
	if cfg != nil {
		minCfg, maxCfg = cfg.MinStorageFormat, cfg.MaxStorageFormat
	}
	minFmt := cmp.Or(minCfg, uint32(storeCompatibility))
	maxFmt := cmp.Or(maxCfg, uint32(storeCompatibility))
	return minFmt <= maxFmt && uint32(format) >= minFmt && uint32(format) <= maxFmt
}

func writeStorageFormat(cfg *config.Config) int {
	var minCfg, maxCfg uint32
	if cfg != nil {
		minCfg, maxCfg = cfg.MinStorageFormat, cfg.MaxStorageFormat
	}
	minFmt := cmp.Or(minCfg, uint32(storeCompatibility))
	maxFmt := cmp.Or(maxCfg, uint32(storeCompatibility))
	if uint32(storeCompatibility) >= minFmt && uint32(storeCompatibility) <= maxFmt {
		return storeCompatibility
	}
	return int(maxFmt)
}

const (
	storeCompatibility    = 7
	bootstrapLayoutName   = "BOOTSTRAP-LAYOUT.json"
	bootstrapLayoutFormat = storeCompatibility
	replicaFormatName     = "REPLICA-FORMAT"
	initializedName       = "INITIALIZED"
)

var errBootstrapLayout = errors.New("Store bootstrap layout disagrees with the data directory")

type bootstrapLayout struct {
	Format  int
	StoreID uint64
	Digest  [sha256.Size]byte
	Restore *restoreLayout `json:",omitempty"`
}

type restoreLayout = backup.RestoreLayout

// prepareBootstrap checks the local startup contract before any Tarp database
// is opened or a stopped Store's backup seal is cleared.
func prepareBootstrap(ctx context.Context, cfg *config.Config) (*backup.Verified, error) {
	if minFmt, maxFmt := cmp.Or(cfg.MinStorageFormat, uint32(storeCompatibility)), cmp.Or(cfg.MaxStorageFormat, uint32(storeCompatibility)); minFmt == 0 || minFmt > maxFmt {
		return nil, errors.New("invalid Store storage format window")
	}
	if minProto, maxProto := cmp.Or(cfg.MinProtocolVersion, defaultMinProtocolVersion), cmp.Or(cfg.MaxProtocolVersion, defaultMaxProtocolVersion); minProto == 0 || minProto > maxProto {
		return nil, errors.New("invalid Store protocol version window")
	}
	path := filepath.Join(cfg.DataDir, bootstrapLayoutName)
	prior, err := readBootstrapLayout(cfg, path)
	if err != nil {
		return nil, err
	}
	if prior == nil {
		if err := checkUnmarkedDirectory(cfg); err != nil {
			// A competing process may have pinned the plan just before opening data.
			var readErr error
			prior, readErr = readBootstrapLayout(cfg, path)
			if readErr != nil {
				return nil, readErr
			}
			if prior == nil {
				return nil, err
			}
		}
	}
	if prior != nil && (!cfg.Bootstrap || prior.StoreID != cfg.StoreID) {
		return nil, errBootstrapLayout
	}
	if !cfg.Bootstrap {
		return nil, prepareReplicaFormat(cfg, cfg.DataDir)
	}

	restored, verified, err := restoreBootstrap(ctx, cfg, prior)
	if err != nil {
		return nil, err
	}
	splits := cfg.InitialSplits
	var cutDigest []byte
	if restored != nil {
		splits, cutDigest = restored.Splits, restored.Digest[:]
	}
	digest := backup.BootstrapDigest(cfg.Incarnation, cfg.SeedStores, splits, cutDigest)
	if verified != nil && bytes.Equal(digest[:16], verified.Manifest.Incarnation) {
		return nil, errors.New("restore requires a fresh cluster incarnation")
	}
	if prior == nil {
		prior, err = pinBootstrapLayout(cfg, path, bootstrapLayout{
			Format: writeStorageFormat(cfg), StoreID: cfg.StoreID, Digest: digest, Restore: restored,
		})
		if err != nil {
			return nil, err
		}
	}
	if prior.StoreID != cfg.StoreID || prior.Digest != digest {
		return nil, errBootstrapLayout
	}
	// The winning process may have published the link just before our read.
	if err := syncDir(cfg.DataDir); err != nil {
		return nil, fmt.Errorf("sync bootstrap layout: %w", err)
	}
	cfg.Incarnation = digest[:16]
	cfg.InitialSplits = splits
	return verified, nil
}

func prepareReplicaFormat(cfg *config.Config, dir string) error {
	path := filepath.Join(dir, replicaFormatName)
	expected := fmt.Sprintf("hitch-store/%d\n", writeStorageFormat(cfg))
	check := func(body []byte) error {
		text := string(body)
		const prefix = "hitch-store/"
		if !strings.HasPrefix(text, prefix) || !strings.HasSuffix(text, "\n") {
			return errors.New("unsupported non-bootstrap Store directory format")
		}
		fmtVer, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(text, prefix), "\n"))
		if err != nil || !supportsStorageFormat(cfg, fmtVer) {
			return errors.New("unsupported non-bootstrap Store directory format")
		}
		return syncDir(dir)
	}
	body, err := os.ReadFile(path)
	if !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return err
		}
		return check(body)
	}
	if _, err := os.Stat(filepath.Join(dir, "assignments")); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			return errors.New("legacy non-bootstrap Store directory requires a fresh replica after quiesced restore")
		}
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if err := publishFile(path, []byte(expected), os.Link); !errors.Is(err, os.ErrExist) {
		return err
	}
	body, err = os.ReadFile(path)
	if err != nil {
		return err
	}
	return check(body)
}

func checkUnmarkedDirectory(cfg *config.Config) error {
	entries, err := os.ReadDir(cfg.DataDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if name == initializedName || name == "catalog" || name == "RESTORED-LAYOUT.json" ||
			cfg.Bootstrap && (name == "assignments" || name == "BACKUP-CUT.json" ||
				strings.HasPrefix(name, "raft-") || strings.HasPrefix(name, "state-") || strings.HasPrefix(name, "seed-")) {
			return errors.New("legacy bootstrap Store directory requires a quiesced backup and restore into a fresh directory")
		}
		if cfg.RestoreBackupDir != "" && name != bootstrapLayoutName &&
			!(entry.IsDir() && name == "lost+found") && !strings.HasPrefix(name, "."+bootstrapLayoutName+".pending-") {
			return errors.New("restore requires a fresh Store directory")
		}
	}
	return nil
}

func readBootstrapLayout(cfg *config.Config, path string) (*bootstrapLayout, error) {
	body, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read bootstrap layout: %w", err)
	}
	var layout bootstrapLayout
	if err := json.Unmarshal(body, &layout); err != nil {
		return nil, fmt.Errorf("read bootstrap layout: %w", err)
	}
	if !supportsStorageFormat(cfg, layout.Format) {
		return nil, errors.New("unsupported Store bootstrap layout format")
	}
	return &layout, nil
}

func pinBootstrapLayout(cfg *config.Config, path string, layout bootstrapLayout) (*bootstrapLayout, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	body, err := json.Marshal(layout)
	if err != nil {
		return nil, err
	}
	if err := publishFile(path, body, os.Link); err != nil {
		if errors.Is(err, os.ErrExist) {
			prior, readErr := readBootstrapLayout(cfg, path)
			if readErr != nil || prior != nil {
				return prior, readErr
			}
		}
		return nil, fmt.Errorf("write bootstrap layout: %w", err)
	}
	return &layout, nil
}

func restoreBootstrap(ctx context.Context, cfg *config.Config, prior *bootstrapLayout) (*restoreLayout, *backup.Verified, error) {
	if cfg.RestoreBackupDir == "" {
		if prior == nil || prior.Restore == nil {
			return nil, nil, nil
		}
		if cfg.InitialSplitsExplicit {
			return nil, nil, errBootstrapLayout
		}
		if _, err := os.Stat(filepath.Join(cfg.DataDir, initializedName)); errors.Is(err, os.ErrNotExist) {
			return nil, nil, errors.New("unfinished restore requires the original HITCH_STORE_RESTORE_BACKUP_DIR")
		} else if err != nil {
			return nil, nil, err
		}
		return prior.Restore, nil, nil
	}
	if prior != nil && prior.Restore == nil {
		return nil, nil, errBootstrapLayout
	}
	verified, err := backup.Load(ctx, cfg.RestoreBackupDir)
	if err != nil {
		return nil, nil, fmt.Errorf("verify restore backup: %w", err)
	}
	if bytes.Equal(cfg.Incarnation, verified.Manifest.Incarnation) {
		return nil, nil, errors.New("restore requires a fresh cluster incarnation")
	}
	restored, err := backup.LayoutForRestore(verified.Manifest)
	if err != nil {
		return nil, nil, err
	}
	if prior != nil && (prior.Restore.Digest != restored.Digest || !slices.EqualFunc(prior.Restore.Splits, restored.Splits, bytes.Equal)) {
		return nil, nil, errBootstrapLayout
	}
	return &restored, verified, nil
}
