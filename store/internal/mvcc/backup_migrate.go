package mvcc

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	legacyBackupMagic        = "hitch-logical-shard\x02"
	legacyMaxPhysicalBytes   = 4 + MaxKeyBytes
	legacyMaxPrimaryKeyBytes = 1 + 4 + 2*MaxKeyBytes + 2 + onePhasePrimarySuffixBytes
)

var LegacyMinPhysicalPosition = []byte{0, 0, 0, 1}

// ValidLegacyPhysicalPosition validates a Format-1 (v0.4.0) 4-byte uint32
// big-endian keyspace_id + logical_key physical position.
func ValidLegacyPhysicalPosition(position []byte) bool {
	return len(position) >= 4 && len(position) <= legacyMaxPhysicalBytes && binary.BigEndian.Uint32(position) != 0
}

// LegacyContains reports whether address falls in [start, end) under bytewise comparison.
func LegacyContains(start, end, address []byte) bool {
	return bytes.Compare(address, start) >= 0 && (end == nil || bytes.Compare(address, end) < 0)
}

// MigrationStager stages translated Format-2 visible records and settled primary
// decisions in bounded temporary Tarp storage (16 MiB index budget and 16 MiB
// value cache budget) so arbitrary-size cuts can be iterated in global physical
// key order and repartitioned without unbounded heap slices.
type MigrationStager struct {
	dir             string
	db              *tarp.DB
	batch           restoreBatch
	snap            *tarp.Snapshot
	stagedRecords   uint64
	stagedDecisions uint64
}

// OpenMigrationStager opens a fresh bounded Tarp staging database at dir.
func OpenMigrationStager(dir string) (*MigrationStager, error) {
	if err := os.Mkdir(dir, 0o700); err != nil {
		return nil, err
	}
	db, err := tarp.Open(dir, backupStorageOptions())
	if err != nil {
		return nil, errors.Join(err, os.RemoveAll(dir))
	}
	return &MigrationStager{
		dir:   dir,
		db:    db,
		batch: restoreBatch{db: db, dir: dir},
	}, nil
}

// StagedCounts returns the total visible records and settled primary decisions
// staged so far.
func (s *MigrationStager) StagedCounts() (records, decisions uint64) {
	return s.stagedRecords, s.stagedDecisions
}

// Seal flushes pending staged writes and opens a read snapshot for global
// physical key-order iteration across target shards.
func (s *MigrationStager) Seal() error {
	if err := s.batch.flush(); err != nil {
		return err
	}
	snap, err := s.db.Snapshot()
	if err != nil {
		return err
	}
	s.snap = snap
	return nil
}

// Cleanup closes the snapshot and Tarp database and removes the temporary
// staging directory before manifest publication.
func (s *MigrationStager) Cleanup() error {
	var err error
	if s.snap != nil {
		err = errors.Join(err, s.snap.Close())
		s.snap = nil
	}
	if s.db != nil {
		err = errors.Join(err, s.db.Close())
		s.db = nil
	}
	if s.dir != "" {
		err = errors.Join(err, os.RemoveAll(s.dir))
		s.dir = ""
	}
	return err
}

// InspectFormat1Shard streams and verifies a Format-1 shard-<id>.bin image,
// checking its Format-1 ImageDigest, cluster LogicalHash contribution, range
// containment, and timestamp bounds while recording every referenced uint32
// keyspace_id in neededIDs without retaining record payloads in memory.
func InspectFormat1Shard(
	ctx context.Context,
	input io.Reader,
	start, end []byte,
	floor uint64,
	clusterRecords hash.Hash,
	neededIDs map[uint32]struct{},
) (ImageDigest, error) {
	return scanFormat1Shard(ctx, input, start, end, floor, clusterRecords, nil, func(ksID uint32, _ []byte, _ uint64, _ []byte) error {
		if neededIDs != nil {
			neededIDs[ksID] = struct{}{}
		}
		return nil
	}, func(ksID uint32, _, _ []byte) error {
		if neededIDs != nil {
			neededIDs[ksID] = struct{}{}
		}
		return nil
	})
}

// StageFormat1Shard streams a verified Format-1 shard-<id>.bin image, translates
// every visible record and settled primary decision using mappings, and writes
// them into bounded Tarp staging.
func (s *MigrationStager) StageFormat1Shard(
	ctx context.Context,
	input io.Reader,
	start, end []byte,
	floor uint64,
	mappings map[uint32]string,
) (ImageDigest, error) {
	var stageKey, stageVal []byte
	return scanFormat1Shard(ctx, input, start, end, floor, nil, mappings, func(ksID uint32, logicalKey []byte, timestamp uint64, value []byte) error {
		targetKS, ok := mappings[ksID]
		if !ok {
			return fmt.Errorf("Format-1 backup contains live record in unmapped keyspace_id %d", ksID)
		}
		addr := PhysicalPosition(targetKS, logicalKey)
		stageKey = append(append(stageKey[:0], indexFamily), addr...)
		stageVal = binary.BigEndian.AppendUint64(stageVal[:0], timestamp)
		stageVal = append(stageVal, value...)
		if len(stageKey)+len(stageVal)+48 > maxRecordSize {
			return errors.New("translated Format-2 record exceeds maximum staging record size")
		}
		s.stagedRecords++
		return s.batch.put(stageKey, stageVal)
	}, func(_ uint32, newKey, newVal []byte) error {
		if len(newKey)+len(newVal)+48 > maxRecordSize {
			return errors.New("translated Format-2 terminal decision exceeds maximum staging record size")
		}
		s.stagedDecisions++
		return s.batch.put(newKey, newVal)
	})
}

// WriteShard streams all staged visible records and settled primary decisions
// falling within bounds in global physical key order into w, returning the
// target shard's Format-2 ImageDigest.
func (s *MigrationStager) WriteShard(
	ctx context.Context,
	w io.Writer,
	bounds *cluster.PhysicalKeyRange,
	floor uint64,
	clusterRecords hash.Hash,
) (ImageDigest, error) {
	var result ImageDigest
	if s.snap == nil {
		return result, errors.New("migration stager must be sealed before writing shards")
	}
	if validateRange(bounds) != nil {
		return result, ErrInvalid
	}
	if _, err := io.WriteString(w, backupMagic); err != nil {
		return result, err
	}

	recLower, recUpper := indexBound(bounds.Start, indexFamily), indexBound(bounds.End, indexFamily+1)
	recSum := sha256.New()
	var prev []byte
	for entry, err := range s.snap.ScanRange(ctx, recLower, recUpper) {
		if err != nil {
			return result, err
		}
		if len(entry.Key) < 1+MinKeyspaceBytes+2 || entry.Key[0] != indexFamily || len(entry.Value) < 8 {
			return result, errors.New("corrupt staged Format-2 record entry")
		}
		address := entry.Key[1:]
		timestamp := binary.BigEndian.Uint64(entry.Value[:8])
		value := entry.Value[8:]
		_, logicalKey, ok := SplitPhysicalPosition(address)
		if !ok || len(logicalKey) == 0 || !Contains(bounds, address) ||
			bytes.Compare(prev, address) >= 0 || timestamp == 0 || timestamp > floor ||
			len(value) > MaxValueBytes {
			return result, errors.New("translated Format-2 record is invalid, unordered, or outside its shard range")
		}
		result.Records++
		digestRecord(recSum, address, value)
		if clusterRecords != nil {
			digestRecord(clusterRecords, address, value)
		}
		var header [5]byte
		header[0] = indexFamily
		binary.BigEndian.PutUint32(header[1:], uint32(len(address)))
		if _, err := w.Write(header[:]); err != nil {
			return result, err
		}
		if _, err := w.Write(address); err != nil {
			return result, err
		}
		if _, err := w.Write(entry.Value[:8]); err != nil {
			return result, err
		}
		if err := writeSizedField(w, value); err != nil {
			return result, err
		}
		prev = append(prev[:0], address...)
	}
	copy(result.LogicalHash[:], recSum.Sum(nil))

	decLower, decUpper := decisionBound(bounds.Start, primaryFamily), decisionBound(bounds.End, primaryFamily+1)
	decSum := sha256.New()
	prev = prev[:0]
	for entry, err := range s.snap.ScanRange(ctx, decLower, decUpper) {
		if err != nil {
			return result, err
		}
		if bytes.Compare(prev, entry.Key) >= 0 {
			return result, errors.New("translated Format-2 terminal decisions are unordered")
		}
		ts, err := validateDecision(entry.Key, entry.Value, bounds)
		if err != nil || ts > floor {
			return result, errors.Join(errors.New("translated Format-2 terminal decision failed validation"), err)
		}
		result.Decisions++
		digestRecord(decSum, entry.Key, entry.Value)
		if _, err := w.Write([]byte{primaryFamily}); err != nil {
			return result, err
		}
		if err := writeSnapshotRecord(w, entry.Key, entry.Value); err != nil {
			return result, err
		}
		prev = append(prev[:0], entry.Key...)
	}
	copy(result.DecisionHash[:], decSum.Sum(nil))
	return result, ctx.Err()
}

func indexBound(address []byte, unbounded byte) []byte {
	if len(address) == 0 {
		return []byte{unbounded}
	}
	return append([]byte{indexFamily}, address...)
}

func scanFormat1Shard(
	ctx context.Context,
	input io.Reader,
	start, end []byte,
	floor uint64,
	clusterRecords hash.Hash,
	mappings map[uint32]string,
	onRecord func(ksID uint32, logicalKey []byte, timestamp uint64, value []byte) error,
	onDecision func(ksID uint32, newKey, newVal []byte) error,
) (ImageDigest, error) {
	var result ImageDigest
	reader := bufio.NewReaderSize(input, 64<<10)
	var header [len(legacyBackupMagic)]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil || string(header[:]) != legacyBackupMagic {
		return result, errors.Join(errors.New("unsupported Format-1 logical shard backup header"), err)
	}

	recordsHash, decisionsHash := sha256.New(), sha256.New()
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
			key, err = readBackupField(reader, key, legacyMaxPrimaryKeyBytes)
			if err != nil || bytes.Compare(previous, key) >= 0 {
				return result, errors.Join(errors.New("invalid or unordered Format-1 terminal decision"), err)
			}
			value, err = readBackupField(reader, value, maxRecordSize-48-len(key))
			if err != nil {
				return result, err
			}
			ksID, newKey, newVal, timestamp, err := parseFormat1Decision(key, value, start, end, mappings)
			if err != nil {
				return result, err
			}
			if timestamp > floor {
				return result, errors.New("Format-1 terminal decision timestamp exceeds backup cut")
			}
			result.Decisions++
			digestRecord(decisionsHash, key, value)
			if err := onDecision(ksID, newKey, newVal); err != nil {
				return result, err
			}
			previous = append(previous[:0], key...)
			continue
		}
		if family != indexFamily || decided {
			return result, errors.New("invalid Format-1 logical backup record family")
		}
		key, err = readBackupField(reader, key, legacyMaxPhysicalBytes)
		if err != nil || !ValidLegacyPhysicalPosition(key) || len(key) == 4 ||
			!LegacyContains(start, end, key) || bytes.Compare(previous, key) >= 0 {
			return result, errors.Join(errors.New("Format-1 logical backup key is invalid, unordered, or outside its range"), err)
		}
		var rawTimestamp [8]byte
		if err := readBackupBytes(reader, rawTimestamp[:]); err != nil {
			return result, err
		}
		timestamp := binary.BigEndian.Uint64(rawTimestamp[:])
		if timestamp == 0 || timestamp > floor {
			return result, errors.New("Format-1 logical backup record has invalid commit timestamp")
		}
		value, err = readBackupField(reader, value, MaxValueBytes)
		if err != nil {
			return result, err
		}
		result.Records++
		digestRecord(recordsHash, key, value)
		if clusterRecords != nil {
			digestRecord(clusterRecords, key, value)
		}
		ksID := binary.BigEndian.Uint32(key[:4])
		if err := onRecord(ksID, key[4:], timestamp, value); err != nil {
			return result, err
		}
		previous = append(previous[:0], key...)
	}

	copy(result.LogicalHash[:], recordsHash.Sum(nil))
	copy(result.DecisionHash[:], decisionsHash.Sum(nil))
	return result, ctx.Err()
}

type legacyTxnRef struct {
	keyspaceID         uint32
	startTs            uint64
	primaryKey         []byte
	clusterIncarnation []byte
	coordinatorID      string
	attemptID          []byte
}

func decodeLegacyTxnRef(raw []byte) (legacyTxnRef, error) {
	var out legacyTxnRef
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return out, errCorrupt
		}
		raw = raw[n:]
		switch num {
		case 1:
			if typ != protowire.VarintType {
				return out, errCorrupt
			}
			v, m := protowire.ConsumeVarint(raw)
			if m < 0 || v > 0xffffffff {
				return out, errCorrupt
			}
			out.keyspaceID = uint32(v)
			raw = raw[m:]
		case 2:
			if typ != protowire.VarintType {
				return out, errCorrupt
			}
			v, m := protowire.ConsumeVarint(raw)
			if m < 0 {
				return out, errCorrupt
			}
			out.startTs = v
			raw = raw[m:]
		case 3:
			if typ != protowire.BytesType {
				return out, errCorrupt
			}
			b, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return out, errCorrupt
			}
			out.primaryKey = bytes.Clone(b)
			raw = raw[m:]
		case 4:
			if typ != protowire.BytesType {
				return out, errCorrupt
			}
			b, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return out, errCorrupt
			}
			out.clusterIncarnation = bytes.Clone(b)
			raw = raw[m:]
		case 5:
			if typ != protowire.BytesType {
				return out, errCorrupt
			}
			s, m := protowire.ConsumeString(raw)
			if m < 0 {
				return out, errCorrupt
			}
			out.coordinatorID = s
			raw = raw[m:]
		case 6:
			if typ != protowire.BytesType {
				return out, errCorrupt
			}
			b, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return out, errCorrupt
			}
			out.attemptID = bytes.Clone(b)
			raw = raw[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, raw)
			if m < 0 {
				return out, errCorrupt
			}
			raw = raw[m:]
		}
	}
	return out, nil
}

func legacyOrderedKey(family byte, keyspace uint32, key []byte) []byte {
	result := binary.BigEndian.AppendUint32(append(make([]byte, 0, 7+len(key)+8), family), keyspace)
	for _, b := range key {
		if b == 0 {
			result = append(result, 0, 0xff)
		} else {
			result = append(result, b)
		}
	}
	return append(result, 0, 0)
}

func legacyPrimaryKey(txn legacyTxnRef) []byte {
	if txn.startTs != 0 {
		return binary.BigEndian.AppendUint64(legacyOrderedKey(primaryFamily, txn.keyspaceID, txn.primaryKey), txn.startTs)
	}
	sum := sha256.Sum256(appendField(appendField(nil, []byte(txn.coordinatorID)), txn.attemptID))
	prefix := legacyOrderedKey(primaryFamily, txn.keyspaceID, txn.primaryKey)
	out := make([]byte, 0, len(prefix)+onePhasePrimarySuffixBytes)
	out = append(out, prefix...)
	out = append(out, onePhasePrimarySuffixTag)
	return append(out, sum[:]...)
}

func legacyPhysicalPosition(keyspace uint32, key []byte) []byte {
	return append(binary.BigEndian.AppendUint32(make([]byte, 0, 4+len(key)), keyspace), key...)
}

func parseFormat1Decision(
	key, raw []byte,
	start, end []byte,
	mappings map[uint32]string,
) (ksID uint32, newKey, newVal []byte, timestamp uint64, err error) {
	if len(raw) == 0 {
		return 0, nil, nil, 0, errCorrupt
	}
	var (
		version   = raw[0]
		legacyTxn legacyTxnRef
		rec       primaryRecord
	)

	switch version {
	case 1:
		if len(raw) < 42 || raw[1] > twoPhaseMode {
			return 0, nil, nil, 0, errCorrupt
		}
		rec.mode = raw[1]
		rec.minimum = binary.BigEndian.Uint64(raw[2:])
		copy(rec.requestHash[:], raw[10:42])
		txnBytes, tail, ok := readField(raw[42:])
		if !ok {
			return 0, nil, nil, 0, errCorrupt
		}
		legacyTxn, err = decodeLegacyTxnRef(txnBytes)
		if err != nil {
			return 0, nil, nil, 0, err
		}
		manifestBytes, tail, ok := readField(tail)
		if !ok {
			return 0, nil, nil, 0, errCorrupt
		}
		rec.manifest = new(cluster.PrimaryPrewrite)
		if err := proto.Unmarshal(manifestBytes, rec.manifest); err != nil {
			return 0, nil, nil, 0, errCorrupt
		}
		statusBytes, tail, ok := readField(tail)
		if !ok || len(tail) != 0 {
			return 0, nil, nil, 0, errCorrupt
		}
		rec.status = new(cluster.PrimaryStatus)
		if err := proto.Unmarshal(statusBytes, rec.status); err != nil || rec.status.State == nil {
			return 0, nil, nil, 0, errCorrupt
		}
	case compactPrimaryVersion:
		if len(raw) < 2 || raw[1] > twoPhaseMode {
			return 0, nil, nil, 0, errCorrupt
		}
		rec.mode = raw[1]
		tail := raw[2:]
		if rec.mode == onePhaseMode {
			if len(tail) < len(rec.requestHash) {
				return 0, nil, nil, 0, errCorrupt
			}
			copy(rec.requestHash[:], tail)
			tail = tail[len(rec.requestHash):]
		}
		txnBytes, rest, ok := readField(tail)
		if !ok {
			return 0, nil, nil, 0, errCorrupt
		}
		legacyTxn, err = decodeLegacyTxnRef(txnBytes)
		if err != nil {
			return 0, nil, nil, 0, err
		}
		statusBytes, rest, ok := readField(rest)
		if !ok {
			return 0, nil, nil, 0, errCorrupt
		}
		rec.status = new(cluster.PrimaryStatus)
		if err := proto.Unmarshal(statusBytes, rec.status); err != nil ||
			(rec.status.GetCommitted() == nil && rec.status.GetRolledBack() == nil) {
			return 0, nil, nil, 0, errCorrupt
		}
		if rec.mode == twoPhaseMode && rec.status.GetCommitted() != nil {
			rec.manifest = new(cluster.PrimaryPrewrite)
			if err := proto.Unmarshal(rest, rec.manifest); err != nil || len(rec.manifest.ParticipantKeys) == 0 {
				return 0, nil, nil, 0, errCorrupt
			}
		} else if legacyTxn.startTs == 0 && rec.status.GetCommitted() == nil {
			minimum, n := binary.Uvarint(rest)
			if n <= 0 || n != len(rest) {
				return 0, nil, nil, 0, errCorrupt
			}
			rec.minimum = minimum
		} else if len(rest) != 0 {
			return 0, nil, nil, 0, errCorrupt
		}
	default:
		return 0, nil, nil, 0, errCorrupt
	}

	if legacyTxn.keyspaceID == 0 || !validLogicalKey(legacyTxn.primaryKey) ||
		len(legacyTxn.clusterIncarnation) == 0 || len(legacyTxn.clusterIncarnation) > 64 ||
		len(legacyTxn.coordinatorID) == 0 || len(legacyTxn.coordinatorID) > 256 ||
		!bytes.Equal(key, legacyPrimaryKey(legacyTxn)) ||
		!LegacyContains(start, end, legacyPhysicalPosition(legacyTxn.keyspaceID, legacyTxn.primaryKey)) {
		return 0, nil, nil, 0, errors.New("invalid Format-1 primary decision identity in backup image")
	}

	if commit := rec.status.GetCommitted(); commit != nil {
		if commit.CommitTs == 0 || commit.CommitTs <= legacyTxn.startTs {
			return 0, nil, nil, 0, errors.New("invalid Format-1 terminal commit timestamp")
		}
		timestamp = commit.CommitTs
	} else if rec.status.GetRolledBack() != nil {
		if legacyTxn.startTs != 0 {
			timestamp = legacyTxn.startTs
		} else {
			timestamp = rec.minimum
		}
	} else {
		return 0, nil, nil, 0, errors.New("Format-1 shard still has a nonterminal primary decision")
	}

	probeTxn := &cluster.TxnRef{
		Keyspace:           "0",
		StartTs:            legacyTxn.startTs,
		PrimaryKey:         legacyTxn.primaryKey,
		ClusterIncarnation: legacyTxn.clusterIncarnation,
		CoordinatorId:      legacyTxn.coordinatorID,
		AttemptId:          legacyTxn.attemptID,
	}
	if !validAnyTxnIdentity(probeTxn) {
		return 0, nil, nil, 0, errors.New("invalid Format-1 transaction identity")
	}

	if mappings == nil {
		return legacyTxn.keyspaceID, nil, nil, timestamp, nil
	}

	targetKS, ok := mappings[legacyTxn.keyspaceID]
	if !ok {
		return 0, nil, nil, 0, fmt.Errorf("Format-1 backup contains terminal transaction decision in unmapped keyspace_id %d", legacyTxn.keyspaceID)
	}
	rec.txn = probeTxn
	rec.txn.Keyspace = targetKS

	newKey = primaryKey(rec.txn)
	if version == compactPrimaryVersion {
		newVal, err = encodeCompactPrimary(&rec)
		if err != nil {
			return 0, nil, nil, 0, err
		}
	} else {
		newVal = binary.BigEndian.AppendUint64([]byte{1, rec.mode}, rec.minimum)
		newVal = append(newVal, rec.requestHash[:]...)
		for _, field := range []proto.Message{rec.txn, rec.manifest, rec.status} {
			encoded, err := deterministic.Marshal(field)
			if err != nil {
				return 0, nil, nil, 0, err
			}
			newVal = appendField(newVal, encoded)
		}
	}

	if _, err := validateDecision(newKey, newVal, &cluster.PhysicalKeyRange{}); err != nil {
		return 0, nil, nil, 0, err
	}
	return legacyTxn.keyspaceID, newKey, newVal, timestamp, nil
}
