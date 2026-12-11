// Package backup handles online cluster backup capture and verified restore images.
package backup

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

const (
	formatVersion    = 2
	manifestName     = "manifest.json"
	maxMetadataBytes = 128 << 20
)

type Artifact struct {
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
	BackupID    []byte `json:",omitempty"`
	Incarnation []byte
	Timestamp   uint64
	LogicalHash [32]byte
	CreatedAt   time.Time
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
