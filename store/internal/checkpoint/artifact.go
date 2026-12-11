// Package checkpoint manages bounded, immutable, local checkpoint artifacts.
package checkpoint

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

const (
	MaxBytes        = 64 << 30
	version         = 1
	MinFreeBytes    = 256 << 20
	spaceCheckBytes = 16 << 20
)

var ErrSize = errors.New("checkpoint exceeds its encoded size limit")
var ErrSpace = errors.New("insufficient free disk space for checkpoint staging")

type Descriptor struct {
	Size uint64
	Sum  [sha256.Size]byte
}

func (d Descriptor) Encode() []byte {
	raw := binary.BigEndian.AppendUint64([]byte{version}, d.Size)
	return append(raw, d.Sum[:]...)
}

func Decode(raw []byte) (Descriptor, error) {
	if len(raw) != 9+sha256.Size || raw[0] != version {
		return Descriptor{}, errors.New("unsupported checkpoint descriptor")
	}
	d := Descriptor{Size: binary.BigEndian.Uint64(raw[1:]), Sum: [sha256.Size]byte(raw[9:])}
	if d.Size == 0 || d.Size > MaxBytes {
		return Descriptor{}, ErrSize
	}
	return d, nil
}

// Artifact owns a temporary file until it is committed or closed. The
// descriptor is independent of its path and is the only value Raft sees.
type Artifact struct {
	Descriptor
	path string
}

func Stage(ctx context.Context, dir string, limit uint64, produce func(io.Writer) error) (_ *Artifact, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit == 0 || limit > MaxBytes {
		return nil, ErrSize
	}
	if err := CheckSpace(dir, 0); err != nil {
		return nil, err
	}
	file, err := os.CreateTemp(dir, ".staging-")
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, os.Remove(file.Name()))
		}
	}()
	sink := &writer{ctx: ctx, file: file, hash: sha256.New(), limit: limit, nextCheck: spaceCheckBytes}
	buffer := bufio.NewWriterSize(sink, 64<<10)
	err = produce(buffer)
	if err == nil {
		err = buffer.Flush()
	}
	if err == nil {
		err = ctx.Err()
	}
	if err == nil && sink.size == 0 {
		err = errors.New("empty checkpoint")
	}
	if err == nil {
		err = file.Sync()
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return nil, err
	}
	return &Artifact{
		Descriptor: Descriptor{Size: sink.size, Sum: [sha256.Size]byte(sink.hash.Sum(nil))},
		path:       file.Name(),
	}, nil
}

type writer struct {
	ctx       context.Context
	file      *os.File
	hash      hash.Hash
	limit     uint64
	size      uint64
	nextCheck uint64
}

func (w *writer) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if uint64(len(p)) > w.limit-w.size {
		return 0, ErrSize
	}
	if size := w.size + uint64(len(p)); size >= w.nextCheck {
		if err := CheckSpace(w.file.Name(), uint64(len(p))); err != nil {
			return 0, err
		}
		w.nextCheck = size + spaceCheckBytes
	}
	n, err := w.file.Write(p)
	w.size += uint64(n)
	_, _ = w.hash.Write(p[:n])
	return n, err
}

func CheckSpace(path string, required uint64) error {
	var disk syscall.Statfs_t
	if err := syscall.Statfs(path, &disk); err != nil {
		return err
	}
	free := uint64(disk.Bavail) * uint64(disk.Bsize)
	if free < MinFreeBytes || required > free-MinFreeBytes {
		return fmt.Errorf("%w: %d bytes available, need %d plus %d reserve", ErrSpace, free, required, MinFreeBytes)
	}
	return nil
}

func (a *Artifact) Open() (*os.File, error) {
	return Open(a.path, a.Size)
}

func (a *Artifact) Commit(path string) error {
	if err := os.Rename(a.path, path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func (a *Artifact) Close() error {
	if err := os.Remove(a.path); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func Open(path string, size uint64) (*os.File, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err == nil && (!info.Mode().IsRegular() || uint64(info.Size()) != size) {
		err = fmt.Errorf("checkpoint length changed: got %d, want %d", info.Size(), size)
	}
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return file, nil
}
