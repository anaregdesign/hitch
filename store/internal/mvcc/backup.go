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
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

const (
	backupMagic            = "hitch-logical-shard\x08"
	BackupShardMagic       = backupMagic
	defaultBackupChunkSize = 256 << 10
)

type ImageDigest struct {
	Records      uint64
	LogicalHash  [sha256.Size]byte
	Decisions    uint64
	DecisionHash [sha256.Size]byte
}

func backupStorageOptions() tarp.Options {
	return tarp.Options{
		MaxRecordBytes: maxRecordSize, BTreeMemoryBudgetBytes: 16 << 20, ValueCacheBudgetBytes: 16 << 20,
	}
}

func validateBackupExportRequest(request *cluster.ExportBackupRangeRequest) error {
	if request == nil || validateTarget(request.GetTarget()) != nil {
		return ErrInvalid
	}
	if len(request.GetBackupId()) != 16 || request.GetBackupTs() == 0 {
		return ErrInvalid
	}
	_, err := normalizeBackupRange(request.GetPhysicalRange())
	return err
}

func normalizeBackupRange(bounds *cluster.PhysicalKeyRange) (*cluster.PhysicalKeyRange, error) {
	normalized := &cluster.PhysicalKeyRange{}
	if bounds != nil {
		if len(bounds.GetStart()) != 0 {
			normalized.Start = bytes.Clone(bounds.GetStart())
		}
		if len(bounds.GetEnd()) != 0 {
			normalized.End = bytes.Clone(bounds.GetEnd())
		}
	}
	if err := validateRange(normalized); err != nil {
		return nil, err
	}
	return normalized, nil
}

func (m *Machine) checkBackupExport(request *cluster.ExportBackupRangeRequest) error {
	if err := validateBackupExportRequest(request); err != nil {
		return err
	}
	if err := m.checkActiveTarget(request.GetTarget()); err != nil {
		return err
	}
	requested, err := normalizeBackupRange(request.GetPhysicalRange())
	if err != nil {
		return err
	}
	if !Contains(m.bounds, requested.Start) {
		return ErrWrongShard
	}
	return nil
}

func clipBackupRange(shardBounds, requested *cluster.PhysicalKeyRange) *cluster.PhysicalKeyRange {
	clipped := &cluster.PhysicalKeyRange{}
	if len(requested.GetStart()) != 0 {
		clipped.Start = bytes.Clone(requested.GetStart())
	} else if len(shardBounds.GetStart()) != 0 {
		clipped.Start = bytes.Clone(shardBounds.GetStart())
	}
	switch {
	case len(shardBounds.GetEnd()) == 0 && len(requested.GetEnd()) == 0:
		clipped.End = nil
	case len(shardBounds.GetEnd()) == 0:
		clipped.End = bytes.Clone(requested.GetEnd())
	case len(requested.GetEnd()) == 0:
		clipped.End = bytes.Clone(shardBounds.GetEnd())
	case bytes.Compare(shardBounds.GetEnd(), requested.GetEnd()) <= 0:
		clipped.End = bytes.Clone(shardBounds.GetEnd())
	default:
		clipped.End = bytes.Clone(requested.GetEnd())
	}
	return clipped
}

// BackupExportPin holds an immutable MVCC snapshot opened after a non-blocking
// backup read fence at backupTs has committed on the shard.
type BackupExportPin struct {
	policy        *messaging.Policy
	snapshot      *tarp.Snapshot
	route         *cluster.ShardRoute
	exportedRange *cluster.PhysicalKeyRange
	appliedIndex  uint64
	backupTs      uint64
	hasIntents    bool
}

// OpenBackupExport opens an immutable snapshot for streaming [clipped.Start, clipped.End)
// at request.BackupTs. The caller must have committed BackupReadFenceCommand first so
// m.state.readFence >= request.BackupTs.
func (m *Machine) OpenBackupExport(request *cluster.ExportBackupRangeRequest) (*BackupExportPin, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return nil, tarp.ErrClosed
	}
	if err := m.checkBackupExport(request); err != nil {
		return nil, err
	}
	if request.BackupTs < m.state.readFloor {
		return nil, ErrReadTooOld
	}
	if m.state.readFence < request.BackupTs {
		return nil, ErrStaleTarget
	}
	requested, err := normalizeBackupRange(request.GetPhysicalRange())
	if err != nil {
		return nil, err
	}
	clipped := clipBackupRange(m.bounds, requested)
	snapshot, err := m.persistedSnapshot()
	if err != nil {
		return nil, err
	}
	route := &cluster.ShardRoute{
		Target: proto.CloneOf(m.target),
		Range:  proto.CloneOf(clipped),
	}
	return &BackupExportPin{
		policy:        m.policy,
		snapshot:      snapshot,
		route:         route,
		exportedRange: clipped,
		appliedIndex:  m.state.applied,
		backupTs:      request.BackupTs,
		hasIntents:    m.state.intents > 0,
	}, nil
}

func (p *BackupExportPin) Route() *cluster.ShardRoute {
	return proto.CloneOf(p.route)
}

func (p *BackupExportPin) AppliedIndex() uint64 {
	return p.appliedIndex
}

func (p *BackupExportPin) Close() error {
	if p == nil || p.snapshot == nil {
		return nil
	}
	snap := p.snapshot
	p.snapshot = nil
	return snap.Close()
}

// Export streams visible records at backupTs across p.exportedRange in canonical
// physical order. Pre-existing mutating intents with start_ts < backupTs and
// minimum <= backupTs are selectively resolved via WithPrimaryResolver; all
// non-blocking intents (start_ts >= backupTs, minimum > backupTs, or ReadSet checks)
// are skipped without primary lookup or coordinator delay.
func (p *BackupExportPin) Export(ctx context.Context, maxChunkBytes uint32, emit func(*cluster.BackupRecordBatch) error) (*cluster.BackupRangeComplete, error) {
	if p == nil || p.snapshot == nil {
		return nil, tarp.ErrClosed
	}
	chunkLimit := int(maxChunkBytes)
	if chunkLimit <= 0 {
		chunkLimit = defaultBackupChunkSize
	} else if chunkLimit > MaxPublicBytes {
		chunkLimit = MaxPublicBytes
	}
	lower, upper := []byte{indexFamily}, []byte{indexFamily + 1}
	if len(p.exportedRange.Start) != 0 {
		lower = append(lower, p.exportedRange.Start...)
	}
	if len(p.exportedRange.End) != 0 {
		upper = append([]byte{indexFamily}, p.exportedRange.End...)
	}
	incarnation := p.route.GetTarget().GetClusterIncarnation()
	sum := sha256.New()
	var (
		batch       []*cluster.BackupRecord
		batchBytes  int
		recordCount uint64
	)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := emit(&cluster.BackupRecordBatch{Records: batch})
		batch = nil
		batchBytes = 0
		return err
	}
	for rawKey, err := range p.snapshot.KeysRange(ctx, lower, upper) {
		if err != nil {
			return nil, err
		}
		if len(rawKey) < 4 {
			return nil, errCorrupt
		}
		address := rawKey[1:]
		ks, logicalKey, ok := SplitPhysicalPosition(address)
		if !ok || len(logicalKey) == 0 || !Contains(p.exportedRange, address) {
			return nil, errCorrupt
		}
		current, err := visibleVersion(ctx, p.snapshot, ks, logicalKey, p.backupTs)
		if err != nil {
			return nil, err
		}
		if p.hasIntents {
			intent, err := loadIntent(ctx, p.snapshot, ks, logicalKey)
			if err != nil {
				return nil, err
			}
			if intent != nil && intent.mutation != nil && intent.txn.StartTs < p.backupTs && intent.minimum <= p.backupTs {
				primary, err := readPrimary(ctx, intent.txn)
				if err != nil {
					return nil, err
				}
				if primary.GetCommitted() == nil && primary.GetRolledBack() == nil {
					return nil, &PendingIntentError{Transaction: proto.CloneOf(intent.txn), Key: bytes.Clone(logicalKey)}
				}
				if committed := primary.GetCommitted(); committed != nil {
					commitTs := committed.GetCommitTs()
					if commitTs < intent.minimum {
						return nil, errCorrupt
					}
					if commitTs <= p.backupTs && commitTs > current.timestamp {
						switch mutation := intent.mutation.Operation.(type) {
						case *kv.Mutation_PutValue:
							current = version{timestamp: commitTs, value: mutation.PutValue}
						case *kv.Mutation_Delete:
							current = version{timestamp: commitTs, deleted: true}
						default:
							return nil, errCorrupt
						}
					}
				}
			}
		}
		if current.timestamp == 0 || current.deleted {
			continue
		}
		recordCount++
		digestRecord(sum, address, current.value)
		rec := &cluster.BackupRecord{
			Keyspace:   ks,
			LogicalKey: bytes.Clone(logicalKey),
			Value:      bytes.Clone(current.value),
			Revision:   Revision(incarnation, current.timestamp),
			CommitTs:   current.timestamp,
		}
		recSize := proto.Size(rec) + 4
		if len(batch) > 0 && batchBytes+recSize > chunkLimit {
			if err := flush(); err != nil {
				return nil, err
			}
		}
		batch = append(batch, rec)
		batchBytes += recSize
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := flush(); err != nil {
		return nil, err
	}
	if err := p.visitMessages(ctx, func(rec *cluster.BackupRecord) error {
		recordCount++
		digestRecord(sum, MessageBackupAddress(rec.PrivateFamily, PhysicalPosition(rec.Keyspace, rec.LogicalKey)), rec.Value)
		return emit(&cluster.BackupRecordBatch{Records: []*cluster.BackupRecord{rec}})
	}); err != nil {
		return nil, err
	}
	return &cluster.BackupRangeComplete{
		CoveredEnd:  bytes.Clone(p.exportedRange.End),
		RecordCount: recordCount,
		RangeSha256: sum.Sum(nil),
	}, nil
}

// DigestBackupRecord appends the canonical [len(address)][address][len(value)][value]
// logical digest frame to digest.
func DigestBackupRecord(digest io.Writer, address, value []byte) {
	digestRecord(digest, address, value)
}

// WriteBackupRecord writes one canonical logical backup row for PrepareBackup / BackupDigest.
func WriteBackupRecord(w io.Writer, address []byte, commitTs uint64, value []byte) error {
	return writeBackupRow(w, indexFamily, address, commitTs, value)
}
func writeBackupRow(w io.Writer, family byte, address []byte, commitTs uint64, value []byte) error {
	var header [5]byte
	header[0] = family
	binary.BigEndian.PutUint32(header[1:], uint32(len(address)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	if _, err := w.Write(address); err != nil {
		return err
	}
	var timestamp [8]byte
	binary.BigEndian.PutUint64(timestamp[:], commitTs)
	if _, err := w.Write(timestamp[:]); err != nil {
		return err
	}
	return writeSizedField(w, value)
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
	snapshot, err := m.persistedSnapshot()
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
	if err == nil {
		pin := BackupExportPin{policy: m.policy, snapshot: snapshot, exportedRange: bounds, backupTs: math.MaxUint64}
		err = pin.visitMessages(ctx, func(rec *cluster.BackupRecord) error {
			digest.Records++
			digestRecord(sum, MessageBackupAddress(rec.PrivateFamily, PhysicalPosition(rec.Keyspace, rec.LogicalKey)), rec.Value)
			return nil
		})
	}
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
	return walkBackup(ctx, input, bounds, floor, clusterRecords, nil, nil, nil)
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
	err = staged.stageBackup(ctx, backupStorageOptions(), func(db *tarp.DB, dir string) (state, error) {
		return loadBackup(ctx, db, dir, input, route, floor, expected, m.policy)
	})
	if err != nil {
		return nil, err
	}
	return staged, nil
}

func (s *PreparedRestore) stageBackup(ctx context.Context, options tarp.Options, load func(*tarp.DB, string) (state, error)) (err error) {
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

func loadBackup(ctx context.Context, db *tarp.DB, dir string, input io.Reader, route *cluster.ShardRoute, floor uint64, expected ImageDigest, policy *messaging.Policy) (state, error) {
	target, err := deterministic.Marshal(route.Target)
	if err != nil {
		return state{}, err
	}
	bounds, err := deterministic.Marshal(route.Range)
	if err != nil {
		return state{}, err
	}
	batch := restoreBatch{db: db, dir: dir}
	var series topicSeries
	if err := batch.put(targetKey, target); err != nil {
		return state{}, err
	}
	if err := batch.put(rangeKey, bounds); err != nil {
		return state{}, err
	}
	// Logical cuts contain latest values, not the predecessor's history.
	next := state{readFence: floor, readFloor: floor, phaseFloor: floor}
	versionValue := []byte{0}
	policy = policy.Fork()
	actual, err := walkBackup(ctx, input, route.Range, floor, nil, func(data []byte, r *messaging.Registry) error {
		if !bytes.Equal(data[:sha256.Size], policy.Fingerprint()) || policy.Install(r) != nil {
			return errors.New("Topic registry requires the original bootstrap policy")
		}
		return batch.put(TopicRegistryKey, data[sha256.Size:])
	}, func(address []byte, timestamp uint64, value []byte) error {
		next.mutations++
		next.lastCommit = max(next.lastCommit, timestamp)
		ks, logicalKey, _ := SplitPhysicalPosition(address)
		if err := batch.put(addressKey(indexFamily, ks, logicalKey), []byte{1}); err != nil {
			return err
		}
		versionValue = append(versionValue[:1], value...)
		return batch.put(keyedTimestamp(versionFamily, ks, logicalKey, timestamp), versionValue)
	}, func(key, value []byte) error {
		if key[0] == topicFamily || key[0] == outboxFamily {
			var rec interface {
				proto.Message
				GetPolicyDigest() []byte
			} = new(cluster.TopicPartitionState)
			if key[0] == outboxFamily {
				rec = new(cluster.MessageQueue)
			}
			if len(value) < 9 {
				return errCorrupt
			}
			ts := binary.BigEndian.Uint64(value)
			data := value[8:]
			if key[0] == topicFamily {
				if series.pending() {
					return series.consume(ctx, key[1:], ts, data, &batch)
				}
				var err error
				data, err = series.begin(key[1:], ts, data)
				if err != nil {
					return err
				}
			}
			if policy == nil || proto.Unmarshal(data, rec) != nil || !bytes.Equal(rec.GetPolicyDigest(), policy.Fingerprint()) {
				return errors.New("restore requires the original messaging policy")
			}
			if s, ok := rec.(*cluster.TopicPartitionState); ok {
				t := policy.Topic(s.Topic.GetKeyspace(), s.Topic.GetTopicId())
				oldest := s.Next - uint64(len(s.History))
				used := int(series.total)
				if series.pending() {
					oldest = series.next
				} else {
					used = 0
					for _, e := range s.History {
						used += proto.Size(e)
					}
				}
				if t == nil || used > t.RetentionBytes || s.Topic.GetPartition() >= t.Partitions || t.CheckPositions(s, oldest) != nil {
					return errors.New("invalid restored subscription state")
				}
				for _, lane := range s.Lanes {
					for _, p := range lane.Prefixes {
						if !proto.Equal(t.Route(p.Key), s.Topic) {
							return errors.New("restored receipt belongs to another partition")
						}
					}
				}
			}
			return batch.restoreMessages(ctx, key, ts, rec, &series)
		}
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

func walkBackup(ctx context.Context, input io.Reader, bounds *cluster.PhysicalKeyRange, floor uint64, clusterRecords hash.Hash, registry func([]byte, *messaging.Registry) error, visit func([]byte, uint64, []byte) error, decision func([]byte, []byte) error) (ImageDigest, error) {
	var result ImageDigest
	reader := bufio.NewReaderSize(input, 64<<10)
	var header [len(backupMagic)]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil || string(header[:]) != backupMagic {
		return result, errors.Join(errors.New("unsupported logical shard backup format"), err)
	}
	records, decisions := sha256.New(), sha256.New()
	var key, value, previous []byte
	var decided bool
	var series topicSeries
	var registryData []byte
	finishRegistry := func() error {
		r, err := decodeRegistry(registryData)
		if err != nil {
			return err
		}
		if registry != nil {
			return registry(registryData, r)
		}
		return nil
	}
	lastFamily := indexFamily
	for {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		family, err := reader.ReadByte()
		if lastFamily == registryFamily && family != registryFamily {
			if err := finishRegistry(); err != nil {
				return result, err
			}
			lastFamily = topicFamily
			previous = nil
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return result, err
		}
		if series.pending() && family != topicFamily {
			return result, errCorrupt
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
		if family < lastFamily || (family != indexFamily && family != registryFamily && family != topicFamily && family != outboxFamily) || decided {
			return result, errors.New("invalid logical backup record family")
		}
		if family != lastFamily {
			previous = nil
			lastFamily = family
		}
		key, err = readBackupField(reader, key, MaxPhysicalKeyBytes)
		_, logicalKey, validPos := SplitPhysicalPosition(key)
		if err != nil || !validPos || len(logicalKey) == 0 ||
			family != registryFamily && !Contains(bounds, key) || !series.pending() && bytes.Compare(previous, key) >= 0 {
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
		valueLimit := MaxValueBytes
		if family == registryFamily {
			valueLimit = registryBlock
		} else if family != indexFamily {
			valueLimit = messaging.MaxStateBytes
		}
		value, err = readBackupField(reader, value, valueLimit)
		if err != nil {
			return result, err
		}
		result.Records++
		if family == registryFamily {
			if timestamp != 1 || len(value) == 0 || len(registryData)%registryBlock != 0 || len(registryData)+len(value) > messaging.MaxRegistryBytes+sha256.Size || !bytes.Equal(key, PhysicalPosition("hitch", binary.BigEndian.AppendUint32(nil, uint32(len(registryData))))) {
				return result, errCorrupt
			}
			registryData = append(registryData, value...)
			addr := MessageBackupAddress(uint32(family), key)
			digestRecord(records, addr, value)
			if clusterRecords != nil {
				digestRecord(clusterRecords, addr, value)
			}
			previous = append(previous[:0], key...)
			continue
		}
		if family != indexFamily {
			if series.pending() {
				if err := series.consume(ctx, key, timestamp, value, nil); err != nil {
					return result, err
				}
			} else {
				raw := value
				if family == topicFamily {
					raw, err = series.begin(key, timestamp, value)
					if err != nil {
						return result, err
					}
				}
				if err := validatePrivateBackup(family, key, raw, timestamp); err != nil {
					return result, err
				}
			}
			addr := MessageBackupAddress(uint32(family), key)
			digestRecord(records, addr, value)
			if clusterRecords != nil {
				digestRecord(clusterRecords, addr, value)
			}
			if decision != nil {
				if err := decision(append([]byte{family}, key...), append(binary.BigEndian.AppendUint64(nil, timestamp), value...)); err != nil {
					return result, err
				}
			}
			previous = append(previous[:0], key...)
			continue
		}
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
	if series.pending() {
		return result, errCorrupt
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
