package mvcc

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

const snapshotMagic = "hitch-shard\x01"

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
	snapshot, err := m.db.Snapshot()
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
	err = staged.stage(ctx, storageOptions(), func(db *tarp.DB, dir string) (state, error) {
		next, err := loadSnapshot(ctx, db, dir, index, reader, entries)
		if err == nil && [32]byte(hash.Sum(nil)) != digest {
			err = fmt.Errorf("%w: snapshot checksum changed", errCorrupt)
		}
		return next, err
	})
	if err != nil {
		return nil, err
	}
	return staged, nil
}

func (s *PreparedRestore) stage(ctx context.Context, options tarp.Options, load func(*tarp.DB, string) (state, error)) (err error) {
	dir, err := os.MkdirTemp(s.machine.dir, "state-restore-")
	if err != nil {
		return err
	}
	s.name = filepath.Base(dir)
	defer func() {
		if err != nil {
			err = errors.Join(err, s.Close())
		}
	}()
	db, err := tarp.Open(dir, options)
	if err != nil {
		return err
	}
	s.next, err = load(db, dir)
	if err == nil && s.index == 0 {
		err = db.Put(seedKey, s.digest[:])
	}
	if err = errors.Join(err, db.Close()); err != nil {
		return err
	}
	s.db, err = tarp.OpenExisting(ctx, dir, s.machine.dbMetrics.Options(options))
	return err
}

func (s *PreparedRestore) checkLocked() (bool, error) {
	m, route, index := s.machine, s.route, s.index
	if m.db == nil {
		return false, tarp.ErrClosed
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
	m := s.machine
	m.mu.Lock()
	defer m.mu.Unlock()
	if already, err := s.checkLocked(); err != nil || already {
		return err
	}
	if s.db == nil {
		return ErrStaleTarget
	}
	if s.next.phaseFloor < m.state.phaseFloor {
		return fmt.Errorf("%w: snapshot regressed transaction admission", errCorrupt)
	}
	// A failed directory sync after rename leaves an uncertain pointer.
	s.keep = true
	if err := publishGeneration(m.dir, s.name); err != nil {
		return err
	}
	old, oldName := m.db, m.generation
	m.dbMetrics.Track(s.db)
	m.readMu.Lock()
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

type restoreBatch struct {
	db    *tarp.DB
	dir   string
	rows  tarp.WriteBatch
	bytes int
}

func (b *restoreBatch) flush() error {
	if err := checkpoint.CheckSpace(b.dir, uint64(b.bytes)); err != nil {
		return err
	}
	if err := b.db.Apply(&b.rows); err != nil {
		return err
	}
	b.rows.Reset()
	b.bytes = 0
	return nil
}

func (b *restoreBatch) put(key, value []byte) error {
	charge := len(key) + len(value) + 48
	if b.rows.Len() >= 256 || b.bytes+charge > maxRecordSize {
		if err := b.flush(); err != nil {
			return err
		}
	}
	b.rows.Put(key, value)
	b.bytes += charge
	return nil
}

func loadSnapshot(ctx context.Context, db *tarp.DB, dir string, index uint64, r io.Reader, metadata []snapshotRow) (state, error) {
	batch := restoreBatch{db: db, dir: dir}
	var previous []byte
	appendRow := func(row snapshotRow) error {
		previous = row.key
		return batch.put(row.key, row.value)
	}
	for _, row := range metadata {
		if err := appendRow(row); err != nil {
			return state{}, err
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			return state{}, err
		}
		row, err := readSnapshotRow(r)
		if err == io.EOF {
			break
		}
		if err != nil {
			return state{}, err
		}
		if bytes.Compare(previous, row.key) >= 0 {
			return state{}, fmt.Errorf("%w: invalid snapshot key order", errCorrupt)
		}
		if err := appendRow(row); err != nil {
			return state{}, err
		}
	}
	if err := batch.flush(); err != nil {
		return state{}, err
	}
	stateBytes, err := db.Get(stateKey)
	if err != nil {
		return state{}, err
	}
	next, err := decodeState(stateBytes)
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
