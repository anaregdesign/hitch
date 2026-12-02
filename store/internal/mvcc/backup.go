package mvcc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

const backupMagic = "hitch-logical-shard\x02"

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
	Image        []byte
}

// ReadBackup exports visible records from an initialized stopped replica.
// The source retains its full local MVCC and transaction history.
func ReadBackup(ctx context.Context, dir string, route *cluster.ShardRoute) (_ BackupState, err error) {
	current, err := os.ReadFile(filepath.Join(dir, "CURRENT"))
	if err != nil {
		return BackupState{}, err
	}
	if !validGeneration(string(current)) {
		return BackupState{}, errors.New("invalid MVCC generation at backup cut")
	}
	db, err := tarp.OpenExisting(ctx, filepath.Join(dir, string(current)), storageOptions())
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
	for _, err := range snapshot.KeysRange(ctx, workBound(route.Range.Start, workFamily), workBound(route.Range.End, workFamily+1)) {
		if err != nil {
			return BackupState{}, err
		}
		return BackupState{}, errors.New("shard still has outstanding transaction recovery work")
	}
	result := BackupState{
		Index: applied.applied, MaxTimestamp: max(applied.readFence, applied.lastCommit), Image: []byte(backupMagic),
	}
	sum := sha256.New()
	lower, upper := []byte{indexFamily}, []byte{indexFamily + 1}
	if route.Range.Start != nil {
		lower = append(lower, route.Range.Start...)
	}
	if route.Range.End != nil {
		upper = append([]byte{indexFamily}, route.Range.End...)
	}
	for record, err := range snapshot.KeysRange(ctx, lower, upper) {
		if err != nil {
			return BackupState{}, err
		}
		address := record[1:]
		if len(address) < 5 || !ValidPhysicalPosition(address) {
			return BackupState{}, errors.New("invalid index address in shard backup")
		}
		version, err := visibleVersion(ctx, snapshot, binary.BigEndian.Uint32(address), address[4:], math.MaxUint64)
		if err != nil {
			return BackupState{}, err
		}
		result.MaxTimestamp = max(result.MaxTimestamp, version.timestamp)
		if version.timestamp == 0 || version.deleted {
			continue
		}
		result.Records++
		digestField(sum, address)
		digestField(sum, version.value)
		result.Image = binary.BigEndian.AppendUint64(appendField(append(result.Image, indexFamily), address), version.timestamp)
		result.Image = appendField(result.Image, version.value)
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
		result.Image = appendField(appendField(append(result.Image, primaryFamily), entry.Key), entry.Value)
	}
	copy(result.DecisionHash[:], sum.Sum(nil))
	return result, nil
}

func decisionBound(address []byte, unbounded byte) []byte {
	if address == nil {
		return []byte{unbounded}
	}
	raw := orderedKey(primaryFamily, binary.BigEndian.Uint32(address), address[4:])
	return raw[:len(raw)-2]
}

func digestField(digest io.Writer, value []byte) {
	var size [4]byte
	binary.BigEndian.PutUint32(size[:], uint32(len(value)))
	_, _ = digest.Write(size[:])
	_, _ = digest.Write(value)
}

// BackupDigest verifies the ordered logical content and range of an image.
func BackupDigest(raw []byte, bounds *cluster.PhysicalKeyRange, floor uint64, clusterRecords io.Writer) (result ImageDigest, err error) {
	sum, decisions := sha256.New(), sha256.New()
	records := io.MultiWriter(sum, clusterRecords)
	err = walkBackup(raw, bounds, floor, func(address []byte, _ uint64, value []byte) {
		result.Records++
		digestField(records, address)
		digestField(records, value)
	}, func(key, value []byte) {
		result.Decisions++
		digestField(decisions, key)
		digestField(decisions, value)
	})
	copy(result.LogicalHash[:], sum.Sum(nil))
	copy(result.DecisionHash[:], decisions.Sum(nil))
	return result, err
}

// RestoreSeed converts a shard backup image to the bootstrap state of a fresh
// shard Raft group. Its new incarnation determines every public revision.
func RestoreSeed(raw []byte, route *cluster.ShardRoute, floor uint64) ([]byte, error) {
	if validateTarget(route.GetTarget()) != nil || validateRange(route.GetRange()) != nil {
		return nil, ErrInvalid
	}
	target, err := deterministic.Marshal(route.Target)
	if err != nil {
		return nil, err
	}
	bounds, err := deterministic.Marshal(route.Range)
	if err != nil {
		return nil, err
	}
	type row struct{ key, value []byte }
	rows := []row{{key: targetKey, value: target}, {key: rangeKey, value: bounds}}
	state := state{readFence: floor}
	if err := walkBackup(raw, route.Range, floor, func(address []byte, timestamp uint64, value []byte) {
		state.mutations++
		state.lastCommit = max(state.lastCommit, timestamp)
		keyspace := binary.BigEndian.Uint32(address)
		rows = append(rows,
			row{key: addressKey(indexFamily, keyspace, address[4:]), value: []byte{1}},
			row{key: keyedTimestamp(versionFamily, keyspace, address[4:], timestamp), value: append([]byte{0}, value...)},
		)
	}, func(key, value []byte) {
		// Preserve the exact terminal record and original transaction
		// incarnation. Fresh timestamps fence its key from future RPCs.
		rows = append(rows, row{key: key, value: value})
	}); err != nil {
		return nil, err
	}
	rows = append(rows, row{key: stateKey, value: state.encode()})
	slices.SortFunc(rows, func(a, b row) int { return bytes.Compare(a.key, b.key) })
	seed := binary.BigEndian.AppendUint64([]byte(snapshotMagic), 0)
	for _, row := range rows {
		seed = appendField(appendField(seed, row.key), row.value)
	}
	return seed, nil
}

func walkBackup(raw []byte, bounds *cluster.PhysicalKeyRange, floor uint64, visit func([]byte, uint64, []byte), decision func([]byte, []byte)) error {
	if !bytes.HasPrefix(raw, []byte(backupMagic)) {
		return errors.New("unsupported logical shard backup format")
	}
	var previous []byte
	var previousDecision []byte
	raw = raw[len(backupMagic):]
	for len(raw) > 0 {
		family := raw[0]
		if family == primaryFamily {
			key, tail, ok := readField(raw[1:])
			value, remaining, valueOK := readField(tail)
			if !ok || !valueOK || bytes.Compare(previousDecision, key) >= 0 || len(value) > maxRecordSize-48-len(key) {
				return errors.New("invalid or unordered terminal decision in logical backup")
			}
			timestamp, err := validateDecision(key, value, bounds)
			if err != nil || timestamp > floor {
				return errors.Join(errors.New("terminal decision is outside the backup cut"), err)
			}
			decision(key, value)
			previousDecision, raw = key, remaining
			continue
		}
		if family != indexFamily || previousDecision != nil {
			return errors.New("invalid logical backup record family")
		}
		address, tail, ok := readField(raw[1:])
		if !ok || len(tail) < 8 || len(address) < 5 || !ValidPhysicalPosition(address) ||
			!Contains(bounds, address) || bytes.Compare(previous, address) >= 0 {
			return errors.New("logical backup key is invalid, unordered, or outside its range")
		}
		timestamp := binary.BigEndian.Uint64(tail)
		value, remaining, ok := readField(tail[8:])
		if !ok || timestamp == 0 || timestamp > floor || len(value) > MaxValueBytes {
			return errors.New("logical backup record has invalid commit timestamp or value")
		}
		visit(address, timestamp, value)
		previous, raw = address, remaining
	}
	return nil
}

func validateDecision(key, value []byte, bounds *cluster.PhysicalKeyRange) (uint64, error) {
	record, err := decodePrimary(value)
	if err != nil {
		return 0, err
	}
	txn := record.txn
	if txn.KeyspaceId == 0 || txn.StartTs == 0 || !validLogicalKey(txn.PrimaryKey) ||
		!bytes.Equal(key, primaryKey(txn)) || !Contains(bounds, PhysicalPosition(txn.KeyspaceId, txn.PrimaryKey)) {
		return 0, errors.New("invalid primary decision identity in backup image")
	}
	if commit := record.status.GetCommitted(); commit != nil {
		if commit.CommitTs <= txn.StartTs {
			return 0, errors.New("invalid terminal commit timestamp")
		}
		return commit.CommitTs, nil
	}
	if record.status.GetRolledBack() != nil {
		return txn.StartTs, nil
	}
	return 0, errors.New("shard still has a nonterminal primary decision")
}
