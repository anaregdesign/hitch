// Package backup handles offline cluster backup and restore images.
package backup

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/tarp"
)

const (
	formatVersion    = 1
	sealName         = "BACKUP-CUT.json"
	manifestName     = "manifest.json"
	catalogName      = "catalog.bin"
	maxMetadataBytes = 128 << 20
)

type LocalReplica struct {
	ShardID   uint64
	ReplicaID uint64
	Name      string
}

type Seal struct {
	CutID       string
	StoreID     uint64
	Incarnation []byte
	Catalog     bool
	Replicas    []LocalReplica
}

type Artifact struct {
	Index  uint64
	Term   uint64
	Voters []uint64
	File   string
	Bytes  uint64
	SHA256 [32]byte
}

type Shard struct {
	Route *cluster.ShardRoute
	Image Artifact
	mvcc.ImageDigest
}

type Manifest struct {
	Format      int
	CutID       string
	Incarnation []byte
	Timestamp   uint64
	LogicalHash [32]byte
	CreatedAt   time.Time
	Catalog     Artifact
	Shards      []Shard
}

func validCutID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for _, b := range []byte(id) {
		if !(b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || b == '.' || b == '-' || b == '_') {
			return false
		}
	}
	return true
}

func ValidateCutID(id string) error {
	if !validCutID(id) {
		return errors.New("backup cut ID requires 1 to 128 ASCII letters, digits, dots, dashes or underscores")
	}
	return nil
}

func WriteSeal(directory string, seal Seal) error {
	if err := validateSeal(seal); err != nil {
		return err
	}
	body, err := json.Marshal(seal)
	if err != nil {
		return err
	}
	return writeAtomic(filepath.Join(directory, sealName), body)
}

func ClearSeal(directory string) error {
	err := os.Remove(filepath.Join(directory, sealName))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return syncDirectory(directory)
}

func validateSeal(seal Seal) error {
	if err := ValidateCutID(seal.CutID); err != nil {
		return err
	}
	if seal.StoreID == 0 || len(seal.Incarnation) != 16 {
		return errors.New("invalid Store identity in backup seal")
	}
	groups := make(map[uint64]bool, len(seal.Replicas))
	for _, replica := range seal.Replicas {
		initial := fmt.Sprint(replica.ShardID)
		dynamic := fmt.Sprintf("%d-replica-%d", replica.ShardID, replica.ReplicaID)
		if replica.ShardID <= 1 || replica.ReplicaID == 0 || groups[replica.ShardID] ||
			(replica.Name != initial && replica.Name != dynamic) {
			return errors.New("invalid or duplicate shard replica in backup seal")
		}
		groups[replica.ShardID] = true
	}
	return nil
}

func readJSON(path string, value any) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	input := &io.LimitedReader{R: file, N: maxMetadataBytes + 1}
	decoder := json.NewDecoder(input)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("backup metadata contains trailing data")
	}
	if input.N == 0 {
		return errors.New("backup metadata exceeds its size limit")
	}
	return nil
}

func writeAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	file, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err := file.Write(data); err != nil {
		return errors.Join(err, file.Close())
	}
	if err := errors.Join(file.Sync(), file.Close()); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return err
	}
	return syncDirectory(dir)
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

type source struct {
	dir  string
	seal Seal
	lock *tarp.DB
}

func openSources(ctx context.Context, directories []string, cutID string) (_ map[uint64]source, err error) {
	if err := ValidateCutID(cutID); err != nil {
		return nil, err
	}
	if len(directories) < 2 {
		return nil, errors.New("at least two stopped Store directories are required")
	}
	stores := make(map[uint64]source, len(directories))
	defer func() {
		if err != nil {
			err = errors.Join(err, closeSources(stores))
		}
	}()
	var incarnation string
	paths := slices.Clone(directories)
	slices.Sort(paths)
	for _, dir := range paths {
		if strings.TrimSpace(dir) == "" {
			return nil, errors.New("empty Store backup source path")
		}
		lock, err := tarp.OpenExisting(ctx, filepath.Join(dir, "assignments"), tarp.Options{})
		if err != nil {
			return nil, fmt.Errorf("acquire stopped Store directory %q: %w", dir, err)
		}
		var seal Seal
		if err := readJSON(filepath.Join(dir, sealName), &seal); err != nil {
			return nil, errors.Join(fmt.Errorf("read backup cut in %q: %w", dir, err), lock.Close())
		}
		if err := validateSeal(seal); err != nil {
			return nil, errors.Join(err, lock.Close())
		}
		if _, repeated := stores[seal.StoreID]; repeated || seal.CutID != cutID {
			return nil, errors.Join(errors.New("duplicate Store or mismatched backup cut ID"), lock.Close())
		}
		if len(stores) == 0 {
			incarnation = hex.EncodeToString(seal.Incarnation)
		} else if incarnation != hex.EncodeToString(seal.Incarnation) {
			return nil, errors.Join(errors.New("backup sources belong to different cluster incarnations"), lock.Close())
		}
		stores[seal.StoreID] = source{dir: dir, seal: seal, lock: lock}
	}
	return stores, nil
}

func closeSources(stores map[uint64]source) error {
	var combined error
	for _, store := range stores {
		combined = errors.Join(combined, store.lock.Close())
	}
	return combined
}
