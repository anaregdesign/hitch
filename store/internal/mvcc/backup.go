package mvcc

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
	"io"
	"math"
	"os"
	"path/filepath"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

const backupMagic = "hitch-logical-shard\x03"

type ImageDigest struct {
	Records      uint64
	LogicalHash  [sha256.Size]byte
	Decisions    uint64
	DecisionHash [sha256.Size]byte
}

type BackupState struct {
	ImageDigest
	Index        uint64
	MaxTimestamp uint64
}

func backupStorageOptions() tarp.Options {
	return tarp.Options{
		MaxRecordBytes: maxRecordSize, BTreeMemoryBudgetBytes: 16 << 20, ValueCacheBudgetBytes: 16 << 20,
	}
}

// WriteBackup exports visible records from an initialized stopped replica.
// The source retains its full local MVCC and transaction history.
func WriteBackup(ctx context.Context, dir string, route *cluster.ShardRoute, w io.Writer) (_ BackupState, err error) {
	current, err := os.ReadFile(filepath.Join(dir, "CURRENT"))
	if err != nil {
		return BackupState{}, err
	}
	if !validGeneration(string(current)) {
		return BackupState{}, errors.New("invalid MVCC generation at backup cut")
	}
	db, err := tarp.OpenExisting(ctx, filepath.Join(dir, string(current)), backupStorageOptions())
	if err != nil {
		return BackupState{}, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	snapshot, err := db.Snapshot()
	if err != nil {
		return BackupState{}, err
	}
	defer func() { err = errors.Join(err, snapshot.Close()) }()
	for _, expected := range []struct {
		key   []byte
		value proto.Message
	}{{targetKey, route.Target}, {rangeKey, route.Range}} {
		actual, err := snapshot.Get(expected.key)
		if err != nil {
			return BackupState{}, err
		}
		descriptor := expected.value.ProtoReflect().New().Interface()
		if err := proto.Unmarshal(actual, descriptor); err != nil || !proto.Equal(expected.value, descriptor) {
			return BackupState{}, errors.New("applied shard route differs from the catalog backup cut")
		}
	}
	raw, err := snapshot.Get(stateKey)
	if err != nil {
		return BackupState{}, err
	}
	applied, err := decodeState(raw)
	if err != nil {
		return BackupState{}, err
	}
	if applied.intents != 0 || applied.applied == 0 {
		return BackupState{}, errors.New("shard still has intents or has no applied backup cut")
	}
	if err := settledSnapshot(ctx, snapshot, route.Range); err != nil {
		return BackupState{}, err
	}
	if _, err := io.WriteString(w, backupMagic); err != nil {
		return BackupState{}, err
	}
	result := BackupState{Index: applied.applied, MaxTimestamp: max(applied.readFence, applied.lastCommit, applied.phaseFloor)}
	sum := sha256.New()
	if err := visitBackupRecords(ctx, snapshot, route.Range, func(address []byte, version version) error {
		result.MaxTimestamp = max(result.MaxTimestamp, version.timestamp)
		if version.timestamp == 0 || version.deleted {
			return nil
		}
		result.Records++
		digestRecord(sum, address, version.value)
		var header [5]byte
		header[0] = indexFamily
		binary.BigEndian.PutUint32(header[1:], uint32(len(address)))
		if _, err := w.Write(header[:]); err != nil {
			return err
		}
		if _, err := w.Write(address); err != nil {
			return err
		}
		var timestamp [8]byte
		binary.BigEndian.PutUint64(timestamp[:], version.timestamp)
		if _, err := w.Write(timestamp[:]); err != nil {
			return err
		}
		return writeSizedField(w, version.value)
	}); err != nil {
		return BackupState{}, err
	}
	copy(result.LogicalHash[:], sum.Sum(nil))
	sum.Reset()
	for entry, err := range snapshot.ScanRange(ctx, decisionBound(route.Range.Start, primaryFamily), decisionBound(route.Range.End, primaryFamily+1)) {
		if err != nil {
			return BackupState{}, err
		}
		timestamp, err := validateDecision(entry.Key, entry.Value, route.Range)
		if err != nil {
			return BackupState{}, err
		}
		result.MaxTimestamp = max(result.MaxTimestamp, timestamp)
		result.Decisions++
		digestField(sum, entry.Key)
		digestField(sum, entry.Value)
		if _, err := w.Write([]byte{primaryFamily}); err != nil {
			return BackupState{}, err
		}
		if err := writeSnapshotRecord(w, entry.Key, entry.Value); err != nil {
			return BackupState{}, err
		}
	}
	copy(result.DecisionHash[:], sum.Sum(nil))
	return result, ctx.Err()
}

func visitBackupRecords(ctx context.Context, snapshot *tarp.Snapshot, bounds *cluster.PhysicalKeyRange, visit func([]byte, version) error) error {
	lower, upper := []byte{indexFamily}, []byte{indexFamily + 1}
	if len(bounds.Start) != 0 {
		lower = append(lower, bounds.Start...)
	}
	if len(bounds.End) != 0 {
		upper = append([]byte{indexFamily}, bounds.End...)
	}
	for record, err := range snapshot.KeysRange(ctx, lower, upper) {
		if err != nil {
			return err
		}
		if len(record) < 4 {
			return errors.New("invalid index address in shard digest")
		}
		address := record[1:]
		ks, logicalKey, ok := SplitPhysicalPosition(address)
		if !ok || len(logicalKey) == 0 || !Contains(bounds, address) {
			return errors.New("invalid index address in shard digest")
		}
		version, err := visibleVersion(ctx, snapshot, ks, logicalKey, math.MaxUint64)
		if err != nil {
			return err
		}
		if err := visit(address, version); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func settledSnapshot(ctx context.Context, snapshot *tarp.Snapshot, bounds *cluster.PhysicalKeyRange) error {
	for _, err := range snapshot.KeysRange(ctx, workBound(bounds.Start, workFamily), workBound(bounds.End, workFamily+1)) {
		if err != nil {
			return err
		}
		return errors.New("shard still has outstanding transaction recovery work")
	}
	return ctx.Err()
}

type LogicalDigest struct {
	Records uint64
	SHA256  [sha256.Size]byte
}

// InspectDigest pins the full owned interval after the caller's quorum barrier.
// The applied index must be rechecked before reporting a successful result.
func (m *Machine) InspectDigest(ctx context.Context, target *cluster.ShardTarget, bounds *cluster.PhysicalKeyRange) (digest LogicalDigest, index uint64, err error) {
	m.mu.Lock()
	if m.db == nil || !proto.Equal(m.target, target) || !proto.Equal(m.bounds, bounds) {
		m.mu.Unlock()
		return digest, 0, ErrStaleTarget
	}
	if m.state.intents != 0 || m.state.applied == 0 {
		m.mu.Unlock()
		return digest, 0, errors.New("shard has pending intents or is not initialized")
	}
	index = m.state.applied
	snapshot, err := m.db.Snapshot()
	m.mu.Unlock()
	if err != nil {
		return digest, 0, err
	}
	defer func() { err = errors.Join(err, snapshot.Close()) }()
	if err := settledSnapshot(ctx, snapshot, bounds); err != nil {
		return digest, 0, err
	}
	sum := sha256.New()
	err = visitBackupRecords(ctx, snapshot, bounds, func(address []byte, version version) error {
		if version.timestamp != 0 && !version.deleted {
			digest.Records++
			digestRecord(sum, address, version.value)
		}
		return nil
	})
	copy(digest.SHA256[:], sum.Sum(nil))
	return digest, index, err
}

func (m *Machine) ConfirmDigest(target *cluster.ShardTarget, bounds *cluster.PhysicalKeyRange, index uint64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.db != nil && m.state.applied == index && proto.Equal(m.target, target) && proto.Equal(m.bounds, bounds)
}

func decisionBound(address []byte, unbounded byte) []byte {
	if len(address) == 0 {
		return []byte{unbounded}
	}
	ks, key, _ := SplitPhysicalPosition(address)
	raw := orderedKey(primaryFamily, ks, key)
	return raw[:len(raw)-2]
}

func digestField(digest io.Writer, value []byte) {
	var size [4]byte
	binary.BigEndian.PutUint32(size[:], uint32(len(value)))
	_, _ = digest.Write(size[:])
	_, _ = digest.Write(value)
}

func digestRecord(digest io.Writer, address, value []byte) {
	digestField(digest, address)
	digestField(digest, value)
}

// BackupDigest verifies the ordered logical content and range of an image.
func BackupDigest(ctx context.Context, input io.Reader, bounds *cluster.PhysicalKeyRange, floor uint64, clusterRecords hash.Hash) (ImageDigest, error) {
	return walkBackup(ctx, input, bounds, floor, clusterRecords, nil, nil)
}

// PrepareBackup builds a fresh database directly from logical rows. The caller
// must verify the image's byte length and SHA-256 before publishing it.
func (m *Machine) PrepareBackup(ctx context.Context, input io.Reader, route *cluster.ShardRoute, floor uint64, digest [32]byte, expected ImageDigest) (*PreparedRestore, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if validateTarget(route.GetTarget()) != nil || validateRange(route.GetRange()) != nil {
		return nil, ErrInvalid
	}
	staged := &PreparedRestore{machine: m, route: route, digest: digest}
	m.mu.Lock()
	already, err := staged.checkLocked()
	m.mu.Unlock()
	if err != nil || already {
		return staged, err
	}
	if err := checkpoint.CheckSpace(m.dir, 0); err != nil {
		return nil, err
	}
	err = staged.stage(ctx, backupStorageOptions(), func(db *tarp.DB, dir string) (state, error) {
		return loadBackup(ctx, db, dir, input, route, floor, expected)
	})
	if err != nil {
		return nil, err
	}
	return staged, nil
}

func loadBackup(ctx context.Context, db *tarp.DB, dir string, input io.Reader, route *cluster.ShardRoute, floor uint64, expected ImageDigest) (state, error) {
	target, err := deterministic.Marshal(route.Target)
	if err != nil {
		return state{}, err
	}
	bounds, err := deterministic.Marshal(route.Range)
	if err != nil {
		return state{}, err
	}
	batch := restoreBatch{db: db, dir: dir}
	if err := batch.put(targetKey, target); err != nil {
		return state{}, err
	}
	if err := batch.put(rangeKey, bounds); err != nil {
		return state{}, err
	}
	// Logical cuts contain latest values, not the predecessor's history.
	next := state{readFence: floor, readFloor: floor, phaseFloor: floor}
	versionValue := []byte{0}
	actual, err := walkBackup(ctx, input, route.Range, floor, nil, func(address []byte, timestamp uint64, value []byte) error {
		next.mutations++
		next.lastCommit = max(next.lastCommit, timestamp)
		ks, logicalKey, _ := SplitPhysicalPosition(address)
		if err := batch.put(addressKey(indexFamily, ks, logicalKey), []byte{1}); err != nil {
			return err
		}
		versionValue = append(versionValue[:1], value...)
		return batch.put(keyedTimestamp(versionFamily, ks, logicalKey, timestamp), versionValue)
	}, func(key, value []byte) error {
		// Preserve the exact terminal record and original transaction
		// incarnation. Fresh timestamps fence its key from future RPCs.
		return batch.put(key, value)
	})
	if err != nil {
		return state{}, err
	}
	if actual != expected {
		return state{}, errors.New("logical backup has unexpected record or decision content")
	}
	if err := batch.put(stateKey, next.encode()); err != nil {
		return state{}, err
	}
	return next, batch.flush()
}

func walkBackup(ctx context.Context, input io.Reader, bounds *cluster.PhysicalKeyRange, floor uint64, clusterRecords hash.Hash, visit func([]byte, uint64, []byte) error, decision func([]byte, []byte) error) (ImageDigest, error) {
	var result ImageDigest
	reader := bufio.NewReaderSize(input, 64<<10)
	var header [len(backupMagic)]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil || string(header[:]) != backupMagic {
		return result, errors.Join(errors.New("unsupported logical shard backup format"), err)
	}
	records, decisions := sha256.New(), sha256.New()
	var key, value, previous []byte
	var decided bool
	for {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		family, err := reader.ReadByte()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return result, err
		}
		if family == primaryFamily {
			if !decided {
				previous, decided = previous[:0], true
			}
			key, err = readBackupField(reader, key, maxPrimaryKeyBytes)
			if err != nil || bytes.Compare(previous, key) >= 0 {
				return result, errors.Join(errors.New("invalid or unordered terminal decision in logical backup"), err)
			}
			value, err = readBackupField(reader, value, maxRecordSize-48-len(key))
			if err != nil {
				return result, err
			}
			timestamp, err := validateDecision(key, value, bounds)
			if err != nil || timestamp > floor {
				return result, errors.Join(errors.New("terminal decision is outside the backup cut"), err)
			}
			result.Decisions++
			digestRecord(decisions, key, value)
			if decision != nil {
				if err := decision(key, value); err != nil {
					return result, err
				}
			}
			previous = append(previous[:0], key...)
			continue
		}
		if family != indexFamily || decided {
			return result, errors.New("invalid logical backup record family")
		}
		key, err = readBackupField(reader, key, MaxPhysicalKeyBytes)
		_, logicalKey, validPos := SplitPhysicalPosition(key)
		if err != nil || !validPos || len(logicalKey) == 0 ||
			!Contains(bounds, key) || bytes.Compare(previous, key) >= 0 {
			return result, errors.Join(errors.New("logical backup key is invalid, unordered, or outside its range"), err)
		}
		var rawTimestamp [8]byte
		if err := readBackupBytes(reader, rawTimestamp[:]); err != nil {
			return result, err
		}
		timestamp := binary.BigEndian.Uint64(rawTimestamp[:])
		if timestamp == 0 || timestamp > floor {
			return result, errors.New("logical backup record has invalid commit timestamp")
		}
		value, err = readBackupField(reader, value, MaxValueBytes)
		if err != nil {
			return result, err
		}
		result.Records++
		digestRecord(records, key, value)
		if clusterRecords != nil {
			digestRecord(clusterRecords, key, value)
		}
		if visit != nil {
			if err := visit(key, timestamp, value); err != nil {
				return result, err
			}
		}
		previous = append(previous[:0], key...)
	}
	copy(result.LogicalHash[:], records.Sum(nil))
	copy(result.DecisionHash[:], decisions.Sum(nil))
	return result, ctx.Err()
}

func readBackupField(r io.Reader, buffer []byte, limit int) ([]byte, error) {
	var length [4]byte
	if err := readBackupBytes(r, length[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(length[:])
	if uint64(size) > uint64(limit) {
		return nil, errors.New("invalid logical backup field length")
	}
	if int(size) > cap(buffer) {
		buffer = make([]byte, int(size))
	}
	buffer = buffer[:int(size)]
	return buffer, readBackupBytes(r, buffer)
}

func readBackupBytes(r io.Reader, buffer []byte) error {
	_, err := io.ReadFull(r, buffer)
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

func validateDecision(key, value []byte, bounds *cluster.PhysicalKeyRange) (uint64, error) {
	record, err := decodePrimary(value)
	if err != nil {
		return 0, err
	}
	txn := record.txn
	if !ValidKeyspace(txn.Keyspace) || !validAnyTxnIdentity(txn) || !validLogicalKey(txn.PrimaryKey) ||
		!bytes.Equal(key, primaryKey(txn)) || !Contains(bounds, PhysicalPosition(txn.Keyspace, txn.PrimaryKey)) {
		return 0, errors.New("invalid primary decision identity in backup image")
	}
	if commit := record.status.GetCommitted(); commit != nil {
		if commit.CommitTs == 0 || commit.CommitTs <= txn.StartTs {
			return 0, errors.New("invalid terminal commit timestamp")
		}
		return commit.CommitTs, nil
	}
	if record.status.GetRolledBack() != nil {
		if txn.StartTs != 0 {
			return txn.StartTs, nil
		}
		return record.minimum, nil
	}
	return 0, errors.New("shard still has a nonterminal primary decision")
}
