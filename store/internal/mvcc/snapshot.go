package mvcc

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/anaregdesign/tarp"
)

const snapshotMagic = "hitch-shard\x01"

func (m *Machine) Snapshot(index uint64) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return nil, tarp.ErrClosed
	}
	if index < m.state.applied {
		return nil, fmt.Errorf("cannot snapshot current shard at index %d", index)
	}
	snapshot, err := m.db.Snapshot()
	if err != nil {
		return nil, err
	}
	defer snapshot.Close()
	raw := binary.BigEndian.AppendUint64([]byte(snapshotMagic), index)
	for entry, err := range snapshot.ScanRange(context.Background(), nil, nil) {
		if err != nil {
			return nil, err
		}
		raw = appendField(appendField(raw, entry.Key), entry.Value)
	}
	return raw, nil
}

// Restore verifies and stages the snapshot in a fresh Tarp directory. The
// active-generation selector is atomically switched after Tarp closes and
// reopens the complete staged image.
func (m *Machine) Restore(index uint64, raw []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return tarp.ErrClosed
	}
	if index <= m.state.applied {
		return nil // Already installed, including replay after durable publication.
	}
	if len(raw) < len(snapshotMagic)+8 || !bytes.HasPrefix(raw, []byte(snapshotMagic)) ||
		binary.BigEndian.Uint64(raw[len(snapshotMagic):]) != index {
		return fmt.Errorf("%w: invalid snapshot header", errCorrupt)
	}
	dir, err := os.MkdirTemp(m.dir, "state-")
	if err != nil {
		return err
	}
	newName := filepath.Base(dir)
	staged, err := openTarp(dir)
	if err != nil {
		return errors.Join(err, os.RemoveAll(dir))
	}
	next, err := loadSnapshot(staged, index, raw[len(snapshotMagic)+8:])
	if err == nil {
		err = checkDatabaseConfig(staged, m.target, m.bounds)
	}
	if err = errors.Join(err, staged.Close()); err != nil {
		return errors.Join(err, os.RemoveAll(dir))
	}
	staged, err = openTarp(dir)
	if err != nil {
		return errors.Join(err, os.RemoveAll(dir))
	}
	if err := publishGeneration(m.dir, newName); err != nil {
		// The rename may already be durable. Keep both images for reopen.
		return errors.Join(err, staged.Close())
	}
	old, oldName := m.db, m.generation
	m.db, m.generation, m.state = staged, newName, next
	if err := old.Close(); err != nil {
		return err
	}
	return os.RemoveAll(filepath.Join(m.dir, oldName))
}

func loadSnapshot(db *tarp.DB, index uint64, raw []byte) (state, error) {
	var batch tarp.WriteBatch
	var previous []byte
	batchBytes := 0
	for len(raw) > 0 {
		key, tail, ok := readField(raw)
		if !ok || len(key) == 0 || bytes.Compare(previous, key) >= 0 {
			return state{}, fmt.Errorf("%w: invalid snapshot key order", errCorrupt)
		}
		value, remaining, ok := readField(tail)
		if !ok || len(key)+len(value) > maxRecordSize-48 {
			return state{}, fmt.Errorf("%w: invalid snapshot record", errCorrupt)
		}
		batch.Put(key, value)
		batchBytes += len(key) + len(value) + 48
		if batch.Len() >= 256 || batchBytes >= maxRecordSize {
			if err := db.Apply(&batch); err != nil {
				return state{}, err
			}
			batch.Reset()
			batchBytes = 0
		}
		previous, raw = key, remaining
	}
	if err := db.Apply(&batch); err != nil {
		return state{}, err
	}
	metadata, err := db.Get(stateKey)
	if err != nil {
		return state{}, err
	}
	next, err := decodeState(metadata)
	if err != nil {
		return state{}, err
	}
	if next.applied > index {
		return state{}, fmt.Errorf("%w: snapshot state is ahead of its index", errCorrupt)
	}
	if next.applied < index {
		next.applied, next.lastOutcome = index, nil
		if err := db.Put(stateKey, next.encode()); err != nil {
			return state{}, err
		}
	}
	return next, nil
}

func appendField(dst, field []byte) []byte {
	return append(binary.BigEndian.AppendUint32(dst, uint32(len(field))), field...)
}

func readField(raw []byte) (field, tail []byte, ok bool) {
	if len(raw) < 4 {
		return nil, nil, false
	}
	size := int(binary.BigEndian.Uint32(raw))
	if size > len(raw)-4 {
		return nil, nil, false
	}
	return raw[4 : 4+size], raw[4+size:], true
}

func validGeneration(name string) bool {
	return strings.HasPrefix(name, "state-") && len(name) > len("state-") && filepath.Base(name) == name
}

func publishGeneration(dir, name string) error {
	file, err := os.CreateTemp(dir, ".current-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err := file.WriteString(name); err != nil {
		return errors.Join(err, file.Close())
	}
	if err := errors.Join(file.Sync(), file.Close()); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), filepath.Join(dir, "CURRENT")); err != nil {
		return err
	}
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}
