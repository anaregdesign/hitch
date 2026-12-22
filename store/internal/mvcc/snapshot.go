package mvcc

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

const snapshotMagic = "hitch-shard\x02"

var (
	restoreStageSeq        atomic.Uint64
	errCreateSortedStopped = errors.New("tarp CreateSorted stopped early")
)

func (m *Machine) Snapshot(index uint64) ([]byte, error) {
	pin, err := m.PinCheckpoint(index)
	if err != nil {
		return nil, err
	}
	var data bytes.Buffer
	err = errors.Join(pin.Write(context.Background(), &data), pin.Close())
	return data.Bytes(), err
}

type CheckpointPin struct {
	index      uint64
	view       *tarp.Snapshot
	machine    *Machine
	generation string
}

func (m *Machine) PinCheckpoint(index uint64) (*CheckpointPin, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pinCheckpoint(index)
}

func (m *Machine) pinCheckpoint(index uint64) (*CheckpointPin, error) {
	if m.db == nil {
		return nil, tarp.ErrClosed
	}
	if index != m.state.applied {
		return nil, fmt.Errorf("cannot snapshot shard applied at %d as index %d", m.state.applied, index)
	}
	snapshot, err := m.persistedSnapshot()
	if err != nil {
		return nil, err
	}
	return &CheckpointPin{index: index, view: snapshot, machine: m, generation: m.generation}, nil
}

// CheckpointFits inspects the current encoded image without publishing a
// checkpoint or keeping a second copy of the input.
func (m *Machine) CheckpointFits(ctx context.Context) error {
	m.mu.Lock()
	pin, err := m.pinCheckpoint(m.state.applied)
	m.mu.Unlock()
	if err != nil {
		return err
	}
	return errors.Join(pin.Write(ctx, &seedSink{remaining: checkpoint.MaxBytes}), pin.Close())
}

func (p *CheckpointPin) Close() error { return p.view.Close() }

func (p *CheckpointPin) Write(ctx context.Context, w io.Writer) error {
	if _, err := w.Write(binary.BigEndian.AppendUint64([]byte(snapshotMagic), p.index)); err != nil {
		return err
	}
	sample := FamilySample{Applied: p.index}
	for entry, err := range p.view.ScanRange(ctx, nil, nil) {
		if err != nil {
			return err
		}
		if len(entry.Key) == 0 {
			return errCorrupt
		}
		if err := writeSnapshotRecord(w, entry.Key, entry.Value); err != nil {
			return err
		}
		sample.add(entry.Key, entry.Value)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m := p.machine
	m.mu.Lock()
	if m.db != nil && m.generation == p.generation && m.familySample.Applied <= p.index {
		m.familySample = sample
	}
	m.mu.Unlock()
	return nil
}

func writeSnapshotRecord(w io.Writer, key, value []byte) error {
	if err := writeSizedField(w, key); err != nil {
		return err
	}
	return writeSizedField(w, value)
}

func writeSizedField(w io.Writer, value []byte) error {
	var length [4]byte
	binary.BigEndian.PutUint32(length[:], uint32(len(value)))
	if _, err := w.Write(length[:]); err != nil {
		return err
	}
	_, err := w.Write(value)
	return err
}

// Restore verifies and stages the snapshot in a fresh Tarp directory. The
// active-generation selector is atomically switched after Tarp closes and
// reopens the complete staged image.
func (m *Machine) Restore(index uint64, raw []byte) error {
	return m.RestoreFrom(context.Background(), index, bytes.NewReader(raw), sha256.Sum256(raw))
}

func (m *Machine) RestoreFrom(ctx context.Context, index uint64, input io.Reader, digest [32]byte) error {
	if index != 0 && index <= m.Applied() {
		return nil
	}
	staged, err := m.PrepareRestore(ctx, index, input, digest)
	if err != nil {
		return err
	}
	return errors.Join(staged.Publish(), staged.Close())
}

type PreparedRestore struct {
	machine *Machine
	db      *tarp.DB
	route   *cluster.ShardRoute
	index   uint64
	digest  [32]byte
	name    string
	next    state
	keep    bool
}

func (m *Machine) PrepareRestore(ctx context.Context, index uint64, input io.Reader, digest [32]byte) (*PreparedRestore, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	hash := sha256.New()
	reader := bufio.NewReaderSize(io.TeeReader(input, hash), 64<<10)
	route, entries, actual, err := readSnapshotRoute(reader)
	if err != nil {
		return nil, err
	}
	if actual != index {
		return nil, fmt.Errorf("%w: snapshot index disagrees with Raft", errCorrupt)
	}
	staged := &PreparedRestore{machine: m, route: route, index: index, digest: digest}
	m.mu.Lock()
	already, err := staged.checkLocked()
	m.mu.Unlock()
	if err != nil || already {
		return staged, err
	}
	err = staged.stageSorted(ctx, storageOptions(), func(emit func(key, value []byte) error) (state, bool, error) {
		return loadSnapshotSorted(ctx, index, reader, entries, hash, digest, emit)
	})
	if err != nil {
		return nil, err
	}
	return staged, nil
}

func nextRestoreStageDir(parent string) (dir, name string, err error) {
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return "", "", err
	}
	for range 16 {
		var entropy [8]byte
		if _, err := rand.Read(entropy[:]); err != nil {
			return "", "", err
		}
		candidate := fmt.Sprintf("state-restore-%x-%d", entropy, restoreStageSeq.Add(1))
		full := filepath.Join(parent, candidate)
		if _, statErr := os.Stat(full); errors.Is(statErr, os.ErrNotExist) {
			return full, candidate, nil
		} else if statErr != nil {
			return "", "", statErr
		}
	}
	return "", "", errors.New("failed to allocate unique restore stage directory")
}

func (s *PreparedRestore) stageSorted(
	ctx context.Context,
	options tarp.Options,
	stream func(emit func(key, value []byte) error) (state, bool, error),
) (err error) {
	dir, name, err := nextRestoreStageDir(s.machine.dir)
	if err != nil {
		return err
	}
	s.name = name
	defer func() {
		if err != nil {
			err = errors.Join(err, s.Close())
		}
	}()
	var (
		next         state
		seedEmitted  bool
		pendingBytes int
		previous     []byte
	)
	db, err := tarp.CreateSorted(ctx, dir, s.machine.dbMetrics.Options(options), func(yield func(tarp.Entry, error) bool) {
		var stopped bool
		emit := func(key, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if bytes.Compare(previous, key) >= 0 {
				return fmt.Errorf("%w: invalid snapshot key order", errCorrupt)
			}
			charge := len(key) + len(value) + 48
			if pendingBytes+charge > maxRecordSize {
				if err := checkpoint.CheckSpace(s.machine.dir, uint64(pendingBytes+charge)); err != nil {
					return err
				}
				pendingBytes = 0
			} else {
				pendingBytes += charge
			}
			previous = append(previous[:0], key...)
			if !yield(tarp.Entry{Key: key, Value: value}, nil) {
				stopped = true
				return errCreateSortedStopped
			}
			return nil
		}
		var streamErr error
		next, seedEmitted, streamErr = stream(emit)
		if streamErr == nil && pendingBytes > 0 {
			streamErr = checkpoint.CheckSpace(s.machine.dir, uint64(pendingBytes))
		}
		if streamErr != nil && !stopped {
			yield(tarp.Entry{}, streamErr)
		}
	})
	if err != nil {
		return err
	}
	s.db = db
	s.next = next
	if s.index == 0 && !seedEmitted {
		if err := s.db.Put(seedKey, s.digest[:]); err != nil {
			return err
		}
	}
	return nil
}

func (s *PreparedRestore) checkLocked() (bool, error) {
	m, route, index := s.machine, s.route, s.index
	if m.db == nil {
		return false, tarp.ErrClosed
	}
	if err := m.persist.status(); err != nil {
		return false, err
	}
	if index != 0 && index <= m.state.applied {
		return true, nil
	}
	if !sameGroup(route.Target, m.target) || (m.state.applied > 0 &&
		(route.Target.RangeEpoch < m.target.RangeEpoch || route.Target.MembershipVersion < m.target.MembershipVersion) && index != 0) {
		return false, fmt.Errorf("%w: snapshot route is stale or belongs to another shard", errCorrupt)
	}
	if index == 0 {
		previous, err := m.db.Get(seedKey)
		switch {
		case err == nil && bytes.Equal(previous, s.digest[:]):
			return true, nil
		case err == nil:
			return false, fmt.Errorf("%w: child was initialized from another split state", errCorrupt)
		case !errors.Is(err, tarp.ErrNotFound):
			return false, err
		}
		if m.state.applied != 0 || !proto.Equal(route.Target, m.target) || !proto.Equal(route.Range, m.bounds) {
			return false, fmt.Errorf("%w: child initialization requires fresh assigned state", errCorrupt)
		}
	}
	return false, nil
}

func (s *PreparedRestore) Check() error {
	m := s.machine
	m.mu.Lock()
	defer m.mu.Unlock()
	already, err := s.checkLocked()
	if err == nil && (already || s.db == nil) {
		err = ErrStaleTarget
	}
	return err
}

func (s *PreparedRestore) Publish() error {
	return s.publish(syncGenerationDir)
}

func (s *PreparedRestore) publish(syncDir func(string) error) error {
	m := s.machine
	m.mu.Lock()
	defer m.mu.Unlock()
	if already, err := s.checkLocked(); err != nil || already {
		return err
	}
	if s.db == nil {
		return ErrStaleTarget
	}
	if s.next.phaseFloor < m.state.phaseFloor || s.next.replayTime < m.state.replayTime || s.next.retiredThrough < m.state.retiredThrough {
		return fmt.Errorf("%w: snapshot regressed transaction admission", errCorrupt)
	}
	if err := m.persist.wait(); err != nil {
		return err
	}
	reg, err := readRegistry(s.db)
	if err != nil {
		return err
	}
	if reg != nil {
		if err := m.policy.Fork().Install(reg); err != nil {
			return err
		}
	}
	// A failed directory sync after rename leaves an uncertain pointer.
	// Block new pins until publication has succeeded or latched the failure.
	m.readMu.Lock()
	s.keep = true
	if err := publishGeneration(m.dir, s.name, syncDir); err != nil {
		err = m.persist.failBarrier(err)
		m.readMu.Unlock()
		return err
	}
	old, oldName := m.db, m.generation
	m.dbMetrics.Track(s.db)
	var detached []*tarp.Snapshot
	for _, pin := range m.readPins {
		if snapshot := pin.detachSnapshot(); snapshot != nil {
			detached = append(detached, snapshot)
		}
	}
	for pin := range m.currentPins {
		if snapshot := pin.detachSnapshot(); snapshot != nil {
			detached = append(detached, snapshot)
		}
	}
	clear(m.readPins)
	clear(m.currentPins)
	m.db, m.generation, s.db = s.db, s.name, nil
	m.target, m.bounds = s.route.Target, s.route.Range
	m.familySample = FamilySample{}
	m.registry = reg
	_ = m.policy.Install(reg)
	m.publishState(s.next)
	m.readMu.Unlock()
	var closeErr error
	for _, snapshot := range detached {
		closeErr = errors.Join(closeErr, snapshot.Close())
	}
	if err := errors.Join(closeErr, m.dbMetrics.Close(old)); err != nil {
		return err
	}
	return os.RemoveAll(filepath.Join(m.dir, oldName))
}

func (s *PreparedRestore) Close() error {
	var err error
	if s.db != nil {
		err = s.db.Close()
		s.db = nil
	}
	if !s.keep && s.name != "" {
		err = errors.Join(err, os.RemoveAll(filepath.Join(s.machine.dir, s.name)))
	}
	return err
}

// SnapshotRoute reads the durable descriptor from Raft snapshots, split seeds,
// and restore seeds. Their shared format begins with the shard route.
func SnapshotRoute(raw []byte) (*cluster.ShardRoute, error) {
	return SnapshotRouteFrom(bytes.NewReader(raw))
}

func SnapshotRouteFrom(r io.Reader) (*cluster.ShardRoute, error) {
	route, _, _, err := readSnapshotRoute(r)
	return route, err
}

type snapshotRow struct{ key, value []byte }

func readSnapshotRoute(r io.Reader) (*cluster.ShardRoute, []snapshotRow, uint64, error) {
	var header [len(snapshotMagic) + 8]byte
	if _, err := io.ReadFull(r, header[:]); err != nil || string(header[:len(snapshotMagic)]) != snapshotMagic {
		return nil, nil, 0, fmt.Errorf("%w: invalid snapshot header", errCorrupt)
	}
	route := &cluster.ShardRoute{Target: new(cluster.ShardTarget), Range: new(cluster.PhysicalKeyRange)}
	var entries []snapshotRow
	for _, metadata := range []struct {
		key []byte
		msg proto.Message
	}{{targetKey, route.Target}, {rangeKey, route.Range}} {
		row, err := readSnapshotRow(r)
		if err != nil || !bytes.Equal(row.key, metadata.key) || proto.Unmarshal(row.value, metadata.msg) != nil {
			return nil, nil, 0, fmt.Errorf("%w: invalid snapshot route", errCorrupt)
		}
		entries = append(entries, row)
	}
	if validateTarget(route.Target) != nil || validateRange(route.Range) != nil {
		return nil, nil, 0, fmt.Errorf("%w: invalid snapshot target or range", errCorrupt)
	}
	return route, entries, binary.BigEndian.Uint64(header[len(snapshotMagic):]), nil
}

func readSnapshotRow(r io.Reader) (row snapshotRow, err error) {
	read := func(limit int) ([]byte, error) {
		var length [4]byte
		if _, err := io.ReadFull(r, length[:]); err != nil {
			return nil, err
		}
		size := binary.BigEndian.Uint32(length[:])
		if uint64(size) > uint64(limit) {
			return nil, fmt.Errorf("%w: invalid snapshot field length", errCorrupt)
		}
		value := make([]byte, int(size))
		_, err := io.ReadFull(r, value)
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return value, err
	}
	row.key, err = read(maxRecordSize - 48)
	if err != nil {
		return row, err
	}
	if len(row.key) == 0 {
		return row, fmt.Errorf("%w: empty snapshot key", errCorrupt)
	}
	row.value, err = read(maxRecordSize - 48 - len(row.key))
	if err == io.EOF { // A complete key must be followed by a value field.
		err = io.ErrUnexpectedEOF
	}
	return row, err
}

func loadSnapshotSorted(
	ctx context.Context,
	index uint64,
	r io.Reader,
	metadata []snapshotRow,
	hash hash.Hash,
	digest [32]byte,
	emit func(key, value []byte) error,
) (state, bool, error) {
	for _, row := range metadata {
		if err := emit(row.key, row.value); err != nil {
			return state{}, false, err
		}
	}
	var (
		next        state
		sawState    bool
		seedEmitted bool
	)
	for {
		if err := ctx.Err(); err != nil {
			return state{}, false, err
		}
		row, err := readSnapshotRow(r)
		if err == io.EOF {
			break
		}
		if err != nil {
			return state{}, false, err
		}
		if index == 0 && !seedEmitted && bytes.Compare(row.key, seedKey) >= 0 {
			if bytes.Equal(row.key, seedKey) {
				row.value = digest[:]
				seedEmitted = true
			} else {
				if err := emit(seedKey, digest[:]); err != nil {
					return state{}, false, err
				}
				seedEmitted = true
			}
		}
		if bytes.Equal(row.key, stateKey) {
			next, err = decodeState(row.value)
			if err != nil {
				return state{}, false, err
			}
			if next.applied > index {
				return state{}, false, fmt.Errorf("%w: snapshot state is ahead of its index", errCorrupt)
			}
			if next.applied < index {
				next.applied, next.lastOutcome = index, nil
				row.value = next.encode()
			}
			sawState = true
		}
		if err := emit(row.key, row.value); err != nil {
			return state{}, false, err
		}
	}
	if !sawState {
		return state{}, false, fmt.Errorf("%w: missing snapshot state", errCorrupt)
	}
	if index == 0 && !seedEmitted {
		if err := emit(seedKey, digest[:]); err != nil {
			return state{}, false, err
		}
		seedEmitted = true
	}
	if [32]byte(hash.Sum(nil)) != digest {
		return state{}, false, fmt.Errorf("%w: snapshot checksum changed", errCorrupt)
	}
	return next, seedEmitted, nil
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

func pruneRestoreStages(dir, active string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() && entry.Name() != active && strings.HasPrefix(entry.Name(), "state-restore-") {
			if err := os.RemoveAll(filepath.Join(dir, entry.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

func publishGeneration(dir, name string, syncDir func(string) error) error {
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
	return syncDir(dir)
}

func syncGenerationDir(dir string) error {
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}
