package consensus

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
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

	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"github.com/anaregdesign/tarp"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	journalVersion         = 1
	streamedJournalVersion = 2
)

var journalKey = []byte{0}

type diskState struct {
	ID          uint64
	Applied     uint64
	Last        uint64
	HardState   []byte
	ConfState   []byte
	Snapshot    []byte
	SnapshotSum []byte
	SnapshotLen uint64
	EverMember  bool
}

// Only the group loop reads or changes the journal after recovery.
type journal struct {
	db          *tarp.DB
	metrics     telemetry.TarpDatabase
	shared      *StoreJournal
	group       string
	prefix      []byte
	snapshotDir string
	state       diskState
	version     byte
	timing      func(ReadyPersistKind, time.Duration, bool)
}

type logStorage struct {
	*raft.MemoryStorage
	conf *raftpb.ConfState
}

func (s *logStorage) InitialState() (*raftpb.HardState, *raftpb.ConfState, error) {
	hard, _, err := s.MemoryStorage.InitialState()
	return hard, s.conf, err
}

func openJournal(cfg Config) (_ *journal, storage *logStorage, installed *raftpb.Snapshot, err error) {
	snapshotDir := filepath.Join(cfg.Dir, "snapshots")
	logDir := filepath.Join(cfg.Dir, "log")
	options := cfg.JournalMetrics.Options(journalOptions())
	if cfg.RequireExisting {
		if info, err := os.Stat(snapshotDir); err != nil {
			return nil, nil, nil, err
		} else if !info.IsDir() {
			return nil, nil, nil, errors.New("existing Raft snapshot path is not a directory")
		}
	} else {
		if err := os.MkdirAll(snapshotDir, 0o700); err != nil {
			return nil, nil, nil, err
		}
		if err := syncDirectory(cfg.Dir); err != nil {
			return nil, nil, nil, err
		}
	}
	j := &journal{snapshotDir: snapshotDir, version: journalVersion, timing: cfg.ReadyPersistTiming, metrics: cfg.JournalMetrics}
	if cfg.StoreJournal != nil {
		j.group, err = cfg.StoreJournal.claim(cfg.Dir)
		if err != nil {
			return nil, nil, nil, err
		}
		j.shared, j.db, j.prefix = cfg.StoreJournal, cfg.StoreJournal.db, storeJournalPrefix(cfg.Dir)
	} else {
		if cfg.RequireExisting {
			j.db, err = tarp.OpenExisting(context.Background(), logDir, options)
		} else {
			j.db, err = tarp.Open(logDir, options)
		}
		if err != nil {
			return nil, nil, nil, err
		}
		j.metrics.Track(j.db)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, j.close())
		}
	}()
	if cfg.PinCheckpoint != nil {
		j.version = streamedJournalVersion
	}
	storage = &logStorage{MemoryStorage: raft.NewMemoryStorage(), conf: &raftpb.ConfState{}}
	data, err := j.get(journalKey)
	switch {
	case errors.Is(err, tarp.ErrNotFound):
		if cfg.RequireExisting {
			return nil, nil, nil, errors.New("Raft journal metadata is missing from an initialized replica")
		}
		records := j.db.Scan(context.Background())
		if j.shared != nil {
			records = j.db.ScanPrefix(context.Background(), j.prefix)
		}
		for _, scanErr := range records {
			if scanErr != nil {
				return nil, nil, nil, scanErr
			}
			return nil, nil, nil, errors.New("Raft journal metadata is missing from a nonempty database")
		}
		storage.conf.Voters = cfg.InitialVoters
		conf, err := proto.Marshal(storage.conf)
		if err != nil {
			return nil, nil, nil, err
		}
		if err := j.write(j.newBatch(), diskState{ID: cfg.ID, ConfState: conf, EverMember: len(cfg.InitialVoters) != 0}); err != nil {
			return nil, nil, nil, err
		}
		return j, storage, nil, nil
	case err != nil:
		return nil, nil, nil, err
	}
	if len(data) == 0 || data[0] != j.version {
		return nil, nil, nil, errors.New("unsupported Raft journal format")
	}
	if err := json.Unmarshal(data[1:], &j.state); err != nil {
		return nil, nil, nil, fmt.Errorf("decode Raft journal: %w", err)
	}
	if j.state.ID != cfg.ID {
		return nil, nil, nil, fmt.Errorf("Raft journal belongs to replica %d", j.state.ID)
	}
	hard := &raftpb.HardState{}
	if err := proto.Unmarshal(j.state.HardState, hard); err != nil {
		return nil, nil, nil, fmt.Errorf("decode Raft hard state: %w", err)
	}
	if err := proto.Unmarshal(j.state.ConfState, storage.conf); err != nil {
		return nil, nil, nil, fmt.Errorf("decode Raft membership: %w", err)
	}
	j.state.EverMember = j.state.EverMember || containsPeer(storage.conf, cfg.ID)
	if err := storage.SetHardState(hard); err != nil {
		return nil, nil, nil, err
	}
	installed, err = j.loadSnapshot()
	if err != nil {
		return nil, nil, nil, err
	}
	base := installed.GetMetadata().GetIndex()
	if base > hard.GetCommit() || j.state.Applied > hard.GetCommit() || hard.GetCommit() > j.state.Last {
		return nil, nil, nil, errors.New("Raft journal has inconsistent snapshot, commit, or applied indexes")
	}
	if installed != nil {
		if err := storage.ApplySnapshot(installed); err != nil {
			return nil, nil, nil, err
		}
	}
	for index := base + 1; index <= j.state.Last; index++ {
		data, err := j.get(entryKey(index))
		if err != nil {
			return nil, nil, nil, fmt.Errorf("read Raft entry %d: %w", index, err)
		}
		var entry raftpb.Entry
		if err := proto.Unmarshal(data, &entry); err != nil {
			return nil, nil, nil, fmt.Errorf("decode Raft entry %d: %w", index, err)
		}
		if entry.GetIndex() != index || entry.GetTerm() == 0 {
			return nil, nil, nil, fmt.Errorf("invalid persisted Raft entry %d", index)
		}
		if err := storage.Append([]*raftpb.Entry{&entry}); err != nil {
			return nil, nil, nil, err
		}
	}
	j.pruneSnapshots(true)
	return j, storage, installed, nil
}

func (j *journal) close() error {
	if j.shared != nil {
		j.shared.release(j.group)
		return nil
	}
	return j.metrics.Close(j.db)
}

func (j *journal) get(key []byte) ([]byte, error) {
	if j.shared != nil {
		key = prefixedKey(j.prefix, key)
	}
	return j.db.Get(key)
}

func entryKey(index uint64) []byte {
	data := make([]byte, 9)
	data[0] = 1
	binary.BigEndian.PutUint64(data[1:], index)
	return data
}

func (j *journal) loadSnapshot() (*raftpb.Snapshot, error) {
	if len(j.state.Snapshot) == 0 {
		return nil, nil
	}
	if len(j.state.SnapshotSum) != sha256.Size {
		return nil, errors.New("invalid persisted Raft snapshot digest")
	}
	meta := &raftpb.SnapshotMetadata{}
	if err := proto.Unmarshal(j.state.Snapshot, meta); err != nil {
		return nil, fmt.Errorf("decode Raft snapshot metadata: %w", err)
	}
	if meta.GetIndex() == 0 || meta.GetTerm() == 0 || meta.GetConfState() == nil {
		return nil, errors.New("invalid persisted Raft snapshot metadata")
	}
	if j.version == streamedJournalVersion {
		d := checkpoint.Descriptor{Size: j.state.SnapshotLen, Sum: [32]byte(j.state.SnapshotSum)}
		if d.Size == 0 || d.Size > checkpoint.MaxBytes {
			return nil, checkpoint.ErrSize
		}
		file, err := j.openArtifact(d)
		if err != nil {
			return nil, err
		}
		digest := sha256.New()
		if _, err := io.Copy(digest, file); err != nil {
			return nil, errors.Join(err, file.Close())
		}
		if err := file.Close(); err != nil {
			return nil, err
		}
		if [32]byte(digest.Sum(nil)) != d.Sum {
			return nil, errors.New("Raft snapshot digest mismatch")
		}
		return &raftpb.Snapshot{Metadata: meta, Data: d.Encode()}, nil
	}
	data, err := os.ReadFile(j.snapshotPath(j.state.SnapshotSum))
	if err != nil {
		return nil, fmt.Errorf("read Raft snapshot: %w", err)
	}
	sum := sha256.Sum256(data)
	if !bytes.Equal(sum[:], j.state.SnapshotSum) {
		return nil, errors.New("Raft snapshot digest mismatch")
	}
	return &raftpb.Snapshot{Metadata: meta, Data: data}, nil
}

func (j *journal) saveReady(ready raft.Ready) (err error) {
	snapshot := !raft.IsEmptySnap(ready.Snapshot)
	if raft.IsEmptyHardState(ready.HardState) && !snapshot && len(ready.Entries) == 0 {
		return nil
	}
	if observe := j.timing; observe != nil {
		kind := ReadyPersistHardState
		switch {
		case snapshot:
			kind = ReadyPersistSnapshot
		case len(ready.Entries) != 0:
			kind = ReadyPersistEntries
		}
		start := time.Now()
		defer func() { observe(kind, time.Since(start), err == nil) }()
	}
	next := j.state
	batch := j.newBatch()
	if snapshot {
		if err := j.setSnapshot(&next, ready.Snapshot); err != nil {
			return err
		}
		base, err := j.snapshotIndex()
		if err != nil {
			return err
		}
		// Installing an incoming snapshot replaces the previous log suffix.
		deleteEntries(batch, base+1, next.Last)
		next.Last = ready.Snapshot.GetMetadata().GetIndex()
		next.EverMember = next.EverMember || containsPeer(ready.Snapshot.GetMetadata().GetConfState(), next.ID)
	}
	if len(ready.Entries) > 0 {
		first := ready.Entries[0].GetIndex()
		last := ready.Entries[len(ready.Entries)-1].GetIndex()
		if first == 0 || first > next.Last+1 {
			return fmt.Errorf("Raft entries start at %d after durable index %d", first, next.Last)
		}
		for pos, entry := range ready.Entries {
			if entry.GetIndex() != first+uint64(pos) {
				return errors.New("Raft entries are not contiguous")
			}
			data, err := proto.Marshal(entry)
			if err != nil {
				return err
			}
			batch.Put(entryKey(entry.GetIndex()), data)
		}
		deleteEntries(batch, last+1, next.Last)
		next.Last = last
	}
	if !raft.IsEmptyHardState(ready.HardState) {
		data, err := proto.Marshal(ready.HardState)
		if err != nil {
			return err
		}
		next.HardState = data
	}
	return j.write(batch, next)
}

func (j *journal) saveApplied(index uint64, conf *raftpb.ConfState) error {
	next := j.state
	next.Applied = index
	if conf != nil {
		data, err := proto.Marshal(conf)
		if err != nil {
			return err
		}
		next.ConfState = data
		next.EverMember = next.EverMember || containsPeer(conf, next.ID)
	}
	return j.write(j.newBatch(), next)
}

func containsPeer(conf *raftpb.ConfState, id uint64) bool {
	return slices.Contains(conf.GetVoters(), id) || slices.Contains(conf.GetVotersOutgoing(), id) ||
		slices.Contains(conf.GetLearners(), id) || slices.Contains(conf.GetLearnersNext(), id)
}

func (j *journal) compact(snapshot *raftpb.Snapshot) error {
	next := j.state
	base, err := j.snapshotIndex()
	if err != nil {
		return err
	}
	if err := j.setSnapshot(&next, snapshot); err != nil {
		return err
	}
	batch := j.newBatch()
	deleteEntries(batch, base+1, snapshot.GetMetadata().GetIndex())
	if err := j.write(batch, next); err != nil {
		return err
	}
	j.pruneSnapshots(false)
	return nil
}

func (j *journal) snapshotIndex() (uint64, error) {
	var metadata raftpb.SnapshotMetadata
	if err := proto.Unmarshal(j.state.Snapshot, &metadata); err != nil {
		return 0, err
	}
	return metadata.GetIndex(), nil
}

func deleteEntries(batch *journalBatch, first, last uint64) {
	for index := first; index <= last; index++ {
		batch.Delete(entryKey(index))
	}
}

func (j *journal) write(batch *journalBatch, next diskState) error {
	data, err := json.Marshal(next)
	if err != nil {
		return err
	}
	batch.Put(journalKey, append([]byte{j.version}, data...))
	if j.shared != nil {
		err = j.shared.commit(batch.ops)
	} else {
		err = j.db.Apply(batch.dedicated)
	}
	if err != nil {
		return fmt.Errorf("persist Raft journal: %w", err)
	}
	j.state = next
	return nil
}

func (j *journal) setSnapshot(next *diskState, snapshot *raftpb.Snapshot) error {
	metadata, err := proto.MarshalOptions{Deterministic: true}.Marshal(snapshot.GetMetadata())
	if err != nil {
		return err
	}
	next.Snapshot = metadata
	if j.version == streamedJournalVersion {
		d, err := checkpoint.Decode(snapshot.GetData())
		if err != nil {
			return err
		}
		file, err := j.openArtifact(d)
		if err != nil {
			return err
		}
		if err := file.Close(); err != nil {
			return err
		}
		next.SnapshotSum, next.SnapshotLen = d.Sum[:], d.Size
		return nil
	}
	sum := sha256.Sum256(snapshot.GetData())
	if err := j.stageSnapshot(j.snapshotPath(sum[:]), snapshot.GetData()); err != nil {
		return err
	}
	next.SnapshotSum = sum[:]
	return nil
}

func (j *journal) openArtifact(d checkpoint.Descriptor) (*os.File, error) {
	return checkpoint.Open(j.snapshotPath(d.Sum[:]), d.Size)
}

func (j *journal) snapshotPath(sum []byte) string {
	return filepath.Join(j.snapshotDir, hex.EncodeToString(sum))
}

func (j *journal) stageSnapshot(path string, data []byte) error {
	// Write and fsync the immutable payload before publishing its journal pointer.
	file, err := os.CreateTemp(j.snapshotDir, ".staging-")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(file.Name()) }()
	_, writeErr := file.Write(data)
	if writeErr == nil {
		writeErr = file.Sync()
	}
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return err
	}
	return syncDirectory(j.snapshotDir)
}

func (j *journal) pruneSnapshots(startup bool) {
	current := hex.EncodeToString(j.state.SnapshotSum)
	entries, _ := os.ReadDir(j.snapshotDir)
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || name == current {
			continue
		}
		sum, err := hex.DecodeString(name)
		if (startup && strings.HasPrefix(name, ".staging-")) || err == nil && len(sum) == sha256.Size {
			_ = os.Remove(filepath.Join(j.snapshotDir, name))
		}
	}
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
