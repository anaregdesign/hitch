package node

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/config"
)

const (
	bootstrapLayoutName   = "BOOTSTRAP-LAYOUT.json"
	bootstrapLayoutFormat = 1
	initializedName       = "INITIALIZED"
)

var errBootstrapLayout = errors.New("Store bootstrap layout disagrees with the data directory")

type bootstrapLayout struct {
	Format  int
	StoreID uint64
	Digest  [sha256.Size]byte
	Restore *restoreLayout `json:",omitempty"`
}

type restoreLayout struct {
	Digest [sha256.Size]byte
	Splits [][]byte
}

// prepareBootstrap checks the local startup contract before any Tarp database
// is opened or a stopped Store's backup seal is cleared.
func prepareBootstrap(cfg *config.Config) (*backup.Verified, error) {
	path := filepath.Join(cfg.DataDir, bootstrapLayoutName)
	prior, err := readBootstrapLayout(path)
	if err != nil {
		return nil, err
	}
	if prior == nil {
		if err := checkUnmarkedDirectory(cfg); err != nil {
			// A competing process may have pinned the plan just before opening data.
			var readErr error
			prior, readErr = readBootstrapLayout(path)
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
		return nil, nil
	}

	restored, verified, err := restoreBootstrap(cfg, prior)
	if err != nil {
		return nil, err
	}
	splits := cfg.InitialSplits
	var cutDigest []byte
	if restored != nil {
		splits, cutDigest = restored.Splits, restored.Digest[:]
	}
	digest := bootstrapDigest(cfg.Incarnation, cfg.SeedStores, splits, cutDigest)
	if prior == nil {
		prior, err = pinBootstrapLayout(path, bootstrapLayout{
			Format: bootstrapLayoutFormat, StoreID: cfg.StoreID, Digest: digest, Restore: restored,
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
			return errors.New("legacy bootstrap Store directory requires a v0.1 backup and restore into a fresh directory")
		}
		if cfg.RestoreBackupDir != "" && name != bootstrapLayoutName &&
			!(entry.IsDir() && name == "lost+found") && !strings.HasPrefix(name, "."+bootstrapLayoutName+".pending-") {
			return errors.New("restore requires a fresh Store directory")
		}
	}
	return nil
}

func readBootstrapLayout(path string) (*bootstrapLayout, error) {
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
	if layout.Format != bootstrapLayoutFormat {
		return nil, errors.New("unsupported Store bootstrap layout format")
	}
	return &layout, nil
}

func pinBootstrapLayout(path string, layout bootstrapLayout) (*bootstrapLayout, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	body, err := json.Marshal(layout)
	if err != nil {
		return nil, err
	}
	if err := publishFile(path, body, os.Link); err != nil {
		if errors.Is(err, os.ErrExist) {
			prior, readErr := readBootstrapLayout(path)
			if readErr != nil || prior != nil {
				return prior, readErr
			}
		}
		return nil, fmt.Errorf("write bootstrap layout: %w", err)
	}
	return &layout, nil
}

func restoreBootstrap(cfg *config.Config, prior *bootstrapLayout) (*restoreLayout, *backup.Verified, error) {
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
	verified, err := backup.Load(cfg.RestoreBackupDir)
	if err != nil {
		return nil, nil, fmt.Errorf("verify restore backup: %w", err)
	}
	if bytes.Equal(cfg.Incarnation, verified.Manifest.Incarnation) {
		return nil, nil, errors.New("restore requires a fresh cluster incarnation")
	}
	body, err := json.Marshal(verified.Manifest)
	if err != nil {
		return nil, nil, err
	}
	restored := &restoreLayout{Digest: sha256.Sum256(body)}
	for _, shard := range verified.Manifest.Shards[1:] {
		restored.Splits = append(restored.Splits, shard.Route.Range.Start)
	}
	if prior != nil && (prior.Restore.Digest != restored.Digest || !slices.EqualFunc(prior.Restore.Splits, restored.Splits, bytes.Equal)) {
		return nil, nil, errBootstrapLayout
	}
	return restored, verified, nil
}

// Seed origins have already been canonicalized by the configuration parser.
func bootstrapDigest(requested []byte, seeds map[uint64]string, splits [][]byte, cutDigest []byte) [sha256.Size]byte {
	plan := append([]byte("hitch-bootstrap-layout-v1\x00"), requested...)
	plan = binary.BigEndian.AppendUint32(plan, uint32(len(seeds)))
	for _, id := range sortedIDs(seeds) {
		origin := seeds[id]
		plan = binary.BigEndian.AppendUint64(plan, id)
		plan = binary.BigEndian.AppendUint32(plan, uint32(len(origin)))
		plan = append(plan, origin...)
	}
	plan = binary.BigEndian.AppendUint32(plan, uint32(len(splits)))
	for _, boundary := range splits {
		plan = binary.BigEndian.AppendUint32(plan, uint32(len(boundary)))
		plan = append(plan, boundary...)
	}
	plan = binary.BigEndian.AppendUint32(plan, uint32(len(cutDigest)))
	return sha256.Sum256(append(plan, cutDigest...))
}
