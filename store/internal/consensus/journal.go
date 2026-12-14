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
	"sync"
	"sync/atomic"
	"time"

	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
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
	LocalCut    bool
	EverMember  bool
}

// The append worker owns ordinary writes. The group loop drains the worker
// before snapshot and membership writes.
type journal struct {
	db              *walLog
	metrics         telemetry.TarpDatabase
	shared          *StoreJournal
	stripe          *storeJournalStripe
	slot            int
	group           string
	prefix          []byte
	snapshotDir     string
	stateMu         sync.RWMutex
	state           diskState
	durableTerm     uint64
	durableVote     uint64
	durableCommit   uint64
	snapIndex       uint64
	deferCommitOnly bool
	version         byte
	timing          func(ReadyPersistKind, time.Duration, bool)
	writeTiming     func(JournalWriteKind, bool)
	observedApplied atomic.Uint64
	pendingCommit   atomic.Uint64
}

type logStorage struct {
	*raft.MemoryStorage
	conf     *raftpb.ConfState
	streamed bool
	request  atomic.Bool
	transfer atomic.Pointer[raftpb.Snapshot]
}

// Snapshot is called by Raft when a peer needs to catch up. Local metadata
// can never be sent as a transfer image. A later retry sees the staged file.
func (s *logStorage) Snapshot() (*raftpb.Snapshot, error) {
	snap, err := s.MemoryStorage.Snapshot()
	if err != nil || !s.streamed || snap.GetMetadata().GetIndex() == 0 || len(snap.GetData()) != 0 {
		return snap, err
	}
	if image := s.transfer.Load(); image != nil && image.GetMetadata().GetIndex() == snap.GetMetadata().GetIndex() {
		return proto.CloneOf(image), nil
	}
	s.request.Store(true)
	return nil, raft.ErrSnapshotTemporarilyUnavailable
}

func (s *logStorage) InitialState() (*raftpb.HardState, *raftpb.ConfState, error) {
	hard, _, err := s.MemoryStorage.InitialState()
	return hard, s.conf, err
}

func openJournal(cfg Config) (_ *journal, storage *logStorage, installed *raftpb.Snapshot, err error) {
	snapshotDir := filepath.Join(cfg.Dir, "snapshots")
	logDir := filepath.Join(cfg.Dir, "log")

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
	j := &journal{
		snapshotDir:     snapshotDir,
		slot:            -1,
		deferCommitOnly: cfg.StoreJournal != nil && cfg.RecoverApplied != nil,
		version:         journalVersion,
		timing:          cfg.ReadyPersistTiming,
		writeTiming:     cfg.JournalWriteTiming,
		metrics:         cfg.JournalMetrics,
	}
	if cfg.StoreJournal != nil {
		var stripe *storeJournalStripe
		j.group, stripe, j.slot, err = cfg.StoreJournal.claim(cfg.Dir)
		if err != nil {
			return nil, nil, nil, err
		}
		j.shared, j.stripe, j.db, j.prefix = cfg.StoreJournal, stripe, stripe.db, storeJournalPrefix(cfg.Dir)
	} else {
		j.db, err = openWAL(context.Background(), logDir, cfg.RequireExisting)
		if err != nil {
			return nil, nil, nil, err
		}
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, j.close())
		}
	}()
	if cfg.PinCheckpoint != nil {
		j.version = streamedJournalVersion
	}
	storage = &logStorage{MemoryStorage: raft.NewMemoryStorage(), conf: &raftpb.ConfState{}, streamed: cfg.PinCheckpoint != nil}
	data, err := j.get(journalKey)
	switch {
	case errors.Is(err, errMissingRow):
		if cfg.RequireExisting {
			return nil, nil, nil, errors.New("Raft journal metadata is missing from an initialized replica")
		}
		if j.db.hasPrefix(j.prefix) {
			return nil, nil, nil, errors.New("Raft journal metadata is missing from a nonempty group")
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
	j.durableTerm = hard.GetTerm()
	j.durableVote = hard.GetVote()
	j.durableCommit = hard.GetCommit()
	j.pendingCommit.Store(hard.GetCommit())
	if j.state.LocalCut && (cfg.RecoverApplied == nil || cfg.PinCheckpoint == nil || len(j.state.Snapshot) == 0) {
		return nil, nil, nil, errors.New("local Raft checkpoint requires verified application recovery")
	}
	installed, err = j.loadSnapshot()
	if err != nil {
		return nil, nil, nil, err
	}
	base := installed.GetMetadata().GetIndex()
	j.snapIndex = base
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
	j.noteApplied(j.state.Applied)
	j.pruneSnapshots(true)
	return j, storage, installed, nil
}

func (j *journal) noteApplied(index uint64) {
	for {
		current := j.observedApplied.Load()
		if index <= current || j.observedApplied.CompareAndSwap(current, index) {
			return
		}
	}
}

func (j *journal) stagePendingCommit(commit uint64) {
	for {
		current := j.pendingCommit.Load()
		if commit <= current || j.pendingCommit.CompareAndSwap(current, commit) {
			return
		}
	}
}

func (j *journal) snapshotSumEquals(sum []byte) bool {
	j.stateMu.RLock()
	defer j.stateMu.RUnlock()
	return bytes.Equal(sum, j.state.SnapshotSum)
}

func (j *journal) snapshotInfo() ([]byte, []byte, uint64) {
	j.stateMu.RLock()
	defer j.stateMu.RUnlock()
	return bytes.Clone(j.state.Snapshot), bytes.Clone(j.state.SnapshotSum), j.state.SnapshotLen
}

func (j *journal) everMember() bool {
	j.stateMu.RLock()
	defer j.stateMu.RUnlock()
	return j.state.EverMember
}

func (j *journal) lastIndex() uint64 {
	j.stateMu.RLock()
	defer j.stateMu.RUnlock()
	return j.state.Last
}

func (j *journal) wakeUrgent() {
	if j.stripe != nil {
		j.stripe.wakeUrgent()
	}
}

func (j *journal) close() error {
	if j.shared != nil {
		j.shared.release(j.group)
		return nil
	}
	return j.db.Close()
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
	meta := &raftpb.SnapshotMetadata{}
	if err := proto.Unmarshal(j.state.Snapshot, meta); err != nil {
		return nil, fmt.Errorf("decode Raft snapshot metadata: %w", err)
	}
	if meta.GetIndex() == 0 || meta.GetTerm() == 0 || meta.GetConfState() == nil {
		return nil, errors.New("invalid persisted Raft snapshot metadata")
	}
	if j.state.LocalCut {
		if meta.GetIndex() > j.state.Applied || j.state.SnapshotLen != 0 || len(j.state.SnapshotSum) != 0 {
			return nil, errors.New("invalid local Raft checkpoint")
		}
		return &raftpb.Snapshot{Metadata: meta}, nil
	}
	if len(j.state.SnapshotSum) != sha256.Size {
		return nil, errors.New("invalid persisted Raft snapshot digest")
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

func (j *journal) observeWrite(kind JournalWriteKind, synced bool) {
	if j.writeTiming != nil {
		j.writeTiming(kind, synced)
	}
}

func (j *journal) isMustSyncHardState(hard *raftpb.HardState, durableTerm, durableVote uint64) bool {
	return hard.GetTerm() != durableTerm || hard.GetVote() != durableVote
}

func (j *journal) foldMetadata(
	next *diskState,
	snapIndex uint64,
	durableCommit uint64,
	targetApplied uint64,
	exactApplied bool,
	explicitHard *raftpb.HardState,
) (persistedCommit uint64, err error) {
	if targetApplied > next.Last || next.Applied > next.Last {
		return 0, errors.New("Raft applied index exceeds the end of the durable log")
	}
	if exactApplied && targetApplied < next.Applied {
		return 0, errors.New("Raft applied index would regress")
	}
	next.Applied = max(next.Applied, targetApplied)
	var explicitCommit uint64
	if explicitHard != nil {
		explicitCommit = explicitHard.GetCommit()
	}
	floor := max(snapIndex, next.Applied)
	persistedCommit = max(explicitCommit, j.pendingCommit.Load(), durableCommit, floor)
	if persistedCommit > next.Last {
		return 0, errors.New("Raft commit index exceeds the end of the durable log")
	}
	if explicitHard != nil {
		hs := proto.CloneOf(explicitHard)
		if persistedCommit != explicitHard.GetCommit() {
			hs.Commit = proto.Uint64(persistedCommit)
		}
		data, err := proto.Marshal(hs)
		if err != nil {
			return 0, err
		}
		next.HardState = data
	} else if persistedCommit > durableCommit {
		var hs raftpb.HardState
		if len(next.HardState) > 0 {
			if err := proto.Unmarshal(next.HardState, &hs); err != nil {
				return 0, err
			}
		}
		hs.Commit = proto.Uint64(persistedCommit)
		data, err := proto.Marshal(&hs)
		if err != nil {
			return 0, err
		}
		next.HardState = data
	}
	return persistedCommit, nil
}

func (j *journal) saveReady(ready raft.Ready) (err error) {
	snapshot := !raft.IsEmptySnap(ready.Snapshot)
	if raft.IsEmptyHardState(ready.HardState) && !snapshot && len(ready.Entries) == 0 {
		return nil
	}
	writeKind := JournalWriteHardStateCommitOnly
	switch {
	case snapshot:
		writeKind = JournalWriteSnapshot
	case len(ready.Entries) != 0:
		writeKind = JournalWriteEntries
	case j.isMustSyncHardState(ready.HardState, j.durableTerm, j.durableVote):
		writeKind = JournalWriteHardStateMustSync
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
		if err := j.setSnapshot(&next, ready.Snapshot, false); err != nil {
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
	commit := j.durableCommit
	if !raft.IsEmptyHardState(ready.HardState) {
		commit = ready.HardState.GetCommit()
	}
	if !snapshot {
		applied := min(j.observedApplied.Load(), min(commit, next.Last))
		if applied > next.Applied {
			next.Applied = applied
		}
	}
	if err := j.write(batch, next); err != nil {
		return err
	}
	j.observeWrite(writeKind, true)
	j.stateMu.Lock()
	if snapshot {
		j.snapIndex = ready.Snapshot.GetMetadata().GetIndex()
	}
	if !raft.IsEmptyHardState(ready.HardState) {
		j.durableTerm = ready.HardState.GetTerm()
		j.durableVote = ready.HardState.GetVote()
		j.durableCommit = ready.HardState.GetCommit()
		j.stagePendingCommit(ready.HardState.GetCommit())
	}
	j.stateMu.Unlock()
	return nil
}

func extractAppendHardState(msg *raftpb.Message) *raftpb.HardState {
	if msg.Term == nil && msg.Vote == nil && msg.Commit == nil {
		return nil
	}
	return &raftpb.HardState{
		Term:   msg.Term,
		Vote:   msg.Vote,
		Commit: msg.Commit,
	}
}

func (j *journal) saveAppendSnapshot(msg *raftpb.Message) (_ *raftpb.HardState, err error) {
	snap := msg.GetSnapshot()
	if raft.IsEmptySnap(snap) {
		return nil, errors.New("missing snapshot in Raft storage append")
	}
	if observe := j.timing; observe != nil {
		start := time.Now()
		defer func() { observe(ReadyPersistSnapshot, time.Since(start), err == nil) }()
	}
	j.stateMu.RLock()
	next := j.state
	durableCommit := j.durableCommit
	base := j.snapIndex
	j.stateMu.RUnlock()
	snapIdx := snap.GetMetadata().GetIndex()
	if snapIdx <= max(durableCommit, j.pendingCommit.Load(), next.Applied) {
		return nil, fmt.Errorf("Raft snapshot index %d does not advance the committed log", snapIdx)
	}
	hard := extractAppendHardState(msg)
	if hard != nil && hard.GetCommit() < snapIdx {
		return nil, errors.New("Raft snapshot is ahead of its commit index")
	}
	batch := j.newBatch()
	deleteEntries(batch, base+1, next.Last)
	next.Last = snapIdx
	next.EverMember = next.EverMember || containsPeer(snap.GetMetadata().GetConfState(), next.ID)
	if entries := msg.GetEntries(); len(entries) > 0 {
		first := entries[0].GetIndex()
		last := entries[len(entries)-1].GetIndex()
		if first != snapIdx+1 {
			return nil, fmt.Errorf("Raft entries start at %d after durable index %d", first, next.Last)
		}
		for pos, entry := range entries {
			if entry.GetIndex() != first+uint64(pos) {
				return nil, errors.New("Raft entries are not contiguous")
			}
			data, err := proto.Marshal(entry)
			if err != nil {
				return nil, err
			}
			batch.Put(entryKey(entry.GetIndex()), data)
		}
		deleteEntries(batch, last+1, next.Last)
		next.Last = last
	}
	persistedCommit, err := j.foldMetadata(&next, snapIdx, durableCommit, next.Applied, false, hard)
	if err != nil {
		return nil, err
	}
	if err := j.setSnapshot(&next, snap, false); err != nil {
		return nil, err
	}
	if err := j.write(batch, next); err != nil {
		return nil, err
	}
	j.observeWrite(JournalWriteSnapshot, true)
	j.stateMu.Lock()
	j.snapIndex = snapIdx
	if hard != nil {
		j.durableTerm = hard.GetTerm()
		j.durableVote = hard.GetVote()
	}
	j.durableCommit = persistedCommit
	j.stagePendingCommit(persistedCommit)
	j.stateMu.Unlock()
	if hard != nil && persistedCommit != hard.GetCommit() {
		hard = proto.CloneOf(hard)
		hard.Commit = proto.Uint64(persistedCommit)
	}
	return hard, nil
}

func (j *journal) saveAppendBatch(msgs []*raftpb.Message, batchable bool) (merged []*raftpb.Entry, hard *raftpb.HardState, err error) {
	j.stateMu.RLock()
	next := j.state
	durableTerm := j.durableTerm
	durableVote := j.durableVote
	durableCommit := j.durableCommit
	snapIdx := j.snapIndex
	j.stateMu.RUnlock()
	simLast := next.Last
	simCommit := max(durableCommit, j.pendingCommit.Load())
	hasEntries, hasResponses := false, false
	for _, msg := range msgs {
		if msg == nil {
			continue
		}
		if !raft.IsEmptySnap(msg.GetSnapshot()) {
			return nil, nil, errors.New("Raft snapshot must drain the append and apply queues")
		}
		hasResponses = hasResponses || len(msg.GetResponses()) != 0
		if entries := msg.GetEntries(); len(entries) > 0 {
			hasEntries = true
			first := entries[0].GetIndex()
			last := entries[len(entries)-1].GetIndex()
			if first == 0 || first > simLast+1 {
				return nil, nil, fmt.Errorf("Raft entries start at %d after durable index %d", first, simLast)
			}
			if first <= simCommit {
				return nil, nil, fmt.Errorf("Raft append at index %d would replace committed entries through %d", first, simCommit)
			}
			for pos, entry := range entries {
				if entry.GetIndex() != first+uint64(pos) {
					return nil, nil, errors.New("Raft entries are not contiguous")
				}
			}
			if len(merged) == 0 {
				merged = make([]*raftpb.Entry, len(entries))
				copy(merged, entries)
			} else {
				base := merged[0].GetIndex()
				if first <= base {
					merged = append(merged[:0], entries...)
				} else {
					keep := int(first - base)
					merged = append(merged[:keep], entries...)
				}
			}
			simLast = last
		}
		if h := extractAppendHardState(msg); h != nil {
			if h.GetCommit() < simCommit || h.GetCommit() > simLast {
				return nil, nil, fmt.Errorf("Raft commit index %d is outside [%d, %d]", h.GetCommit(), simCommit, simLast)
			}
			simCommit = h.GetCommit()
			hard = h
		}
	}
	if !hasEntries && hard == nil && (!hasResponses || simCommit == durableCommit) {
		return nil, nil, nil
	}
	mustSyncHard := hard != nil && j.isMustSyncHardState(hard, durableTerm, durableVote)
	if !hasEntries && !hasResponses && !mustSyncHard && j.deferCommitOnly {
		j.stagePendingCommit(simCommit)
		j.observeWrite(JournalWriteHardStateCommitOnly, false)
		return nil, hard, nil
	}
	writeKind := JournalWriteHardStateCommitOnly
	switch {
	case hasEntries:
		writeKind = JournalWriteEntries
	case mustSyncHard:
		writeKind = JournalWriteHardStateMustSync
	}
	if observe := j.timing; observe != nil {
		kind := ReadyPersistHardState
		if hasEntries {
			kind = ReadyPersistEntries
		}
		start := time.Now()
		defer func() { observe(kind, time.Since(start), err == nil) }()
	}
	batch := j.newBatch()
	if hasEntries {
		for _, entry := range merged {
			data, err := proto.Marshal(entry)
			if err != nil {
				return nil, nil, err
			}
			batch.Put(entryKey(entry.GetIndex()), data)
		}
		deleteEntries(batch, simLast+1, next.Last)
		next.Last = simLast
	}
	targetApplied := min(j.observedApplied.Load(), simCommit)
	persistedCommit, err := j.foldMetadata(&next, snapIdx, durableCommit, targetApplied, false, hard)
	if err != nil {
		return nil, nil, err
	}
	if err := j.writeBatchable(batch, next, batchable); err != nil {
		return nil, nil, err
	}
	j.observeWrite(writeKind, true)
	j.stateMu.Lock()
	if hard != nil {
		j.durableTerm = hard.GetTerm()
		j.durableVote = hard.GetVote()
	}
	j.durableCommit = persistedCommit
	j.stagePendingCommit(persistedCommit)
	j.stateMu.Unlock()
	if hard != nil && persistedCommit != hard.GetCommit() {
		hard = proto.CloneOf(hard)
		hard.Commit = proto.Uint64(persistedCommit)
	}
	return merged, hard, nil
}

func (j *journal) flushApplied() error {
	j.stateMu.RLock()
	next := j.state
	durableCommit := j.durableCommit
	snapIdx := j.snapIndex
	j.stateMu.RUnlock()
	effectiveCommit := max(j.pendingCommit.Load(), durableCommit)
	applied := min(j.observedApplied.Load(), effectiveCommit)
	if applied <= next.Applied && effectiveCommit <= durableCommit {
		return nil
	}
	persistedCommit, err := j.foldMetadata(&next, snapIdx, durableCommit, applied, false, nil)
	if err != nil {
		return err
	}
	if err := j.write(j.newBatch(), next); err != nil {
		return err
	}
	j.stateMu.Lock()
	j.durableCommit = persistedCommit
	j.stagePendingCommit(persistedCommit)
	j.stateMu.Unlock()
	j.observeWrite(JournalWriteApplied, true)
	return nil
}

func (j *journal) saveApplied(index uint64, conf *raftpb.ConfState) error {
	j.stateMu.RLock()
	next := j.state
	durableCommit := j.durableCommit
	snapIdx := j.snapIndex
	j.stateMu.RUnlock()
	j.noteApplied(index)
	persistedCommit, err := j.foldMetadata(&next, snapIdx, durableCommit, index, true, nil)
	if err != nil {
		return err
	}
	writeKind := JournalWriteApplied
	if conf != nil {
		writeKind = JournalWriteConfState
		data, err := proto.Marshal(conf)
		if err != nil {
			return err
		}
		next.ConfState = data
		next.EverMember = next.EverMember || containsPeer(conf, next.ID)
	}
	if err := j.write(j.newBatch(), next); err != nil {
		return err
	}
	j.stateMu.Lock()
	j.durableCommit = persistedCommit
	j.stagePendingCommit(persistedCommit)
	j.stateMu.Unlock()
	j.observeWrite(writeKind, true)
	return nil
}

func containsPeer(conf *raftpb.ConfState, id uint64) bool {
	return slices.Contains(conf.GetVoters(), id) || slices.Contains(conf.GetVotersOutgoing(), id) ||
		slices.Contains(conf.GetLearners(), id) || slices.Contains(conf.GetLearnersNext(), id)
}

func (j *journal) compact(snapshot *raftpb.Snapshot) error {
	return j.compactWithStage(snapshot, false)
}

func (j *journal) compactWithStage(snapshot *raftpb.Snapshot, preStaged bool) error {
	j.stateMu.RLock()
	next := j.state
	durableCommit := j.durableCommit
	j.stateMu.RUnlock()
	base, err := j.snapshotIndex()
	if err != nil {
		return err
	}
	if j.version == streamedJournalVersion && len(snapshot.GetData()) == 0 {
		if snapshot.GetMetadata().GetIndex() > j.observedApplied.Load() {
			return errors.New("local checkpoint is ahead of verified application state")
		}
		raw, err := proto.Marshal(snapshot.GetMetadata())
		if err != nil {
			return err
		}
		next.Snapshot, next.SnapshotSum, next.SnapshotLen, next.LocalCut = raw, nil, 0, true
	} else if err := j.setSnapshot(&next, snapshot, preStaged); err != nil {
		return err
	}
	snapIndex := snapshot.GetMetadata().GetIndex()
	applied := max(snapIndex, j.observedApplied.Load())
	persistedCommit, err := j.foldMetadata(&next, snapIndex, durableCommit, applied, false, nil)
	if err != nil {
		return err
	}
	batch := j.newBatch()
	deleteEntries(batch, base+1, snapIndex)
	// This is local compaction of an already-applied prefix. The incoming
	// snapshot path has its own synchronous append and apply barriers.
	if err := j.writeBatchable(batch, next, true); err != nil {
		return err
	}
	j.stateMu.Lock()
	j.snapIndex = snapIndex
	j.durableCommit = persistedCommit
	j.stagePendingCommit(persistedCommit)
	j.stateMu.Unlock()
	j.observeWrite(JournalWriteCompact, true)
	j.pruneSnapshots(false)
	return nil
}

func (j *journal) snapshotIndex() (uint64, error) {
	j.stateMu.RLock()
	raw := bytes.Clone(j.state.Snapshot)
	j.stateMu.RUnlock()
	var metadata raftpb.SnapshotMetadata
	if err := proto.Unmarshal(raw, &metadata); err != nil {
		return 0, err
	}
	return metadata.GetIndex(), nil
}

func deleteEntries(batch *journalBatch, first, last uint64) {
	if first <= last {
		batch.ops = append(batch.ops, journalOp{key: prefixedKey(batch.prefix, entryKey(first)), through: last})
	}
}

func (j *journal) write(batch *journalBatch, next diskState) error {
	return j.writeBatchable(batch, next, false)
}

func (j *journal) writeBatchable(batch *journalBatch, next diskState, batchable bool) error {
	data, err := json.Marshal(next)
	if err != nil {
		return err
	}
	batch.Put(journalKey, append([]byte{j.version}, data...))
	if j.stripe != nil {
		err = j.shared.commitStripe(j.stripe, j.slot, batch.ops, batchable)
	} else {
		frame := make([]byte, frameHeader)
		if err = addJournalOps(&frame, batch.ops, j.db.frameBytes); err == nil {
			err = j.metrics.WithSyncDelay(func() error { return j.db.commit(frame) })
		}
	}
	if err != nil {
		return fmt.Errorf("persist Raft journal: %w", err)
	}
	j.stateMu.Lock()
	j.state = next
	j.stateMu.Unlock()
	return nil
}

func (j *journal) setSnapshot(next *diskState, snapshot *raftpb.Snapshot, preStaged bool) error {
	metadata, err := proto.MarshalOptions{Deterministic: true}.Marshal(snapshot.GetMetadata())
	if err != nil {
		return err
	}
	next.Snapshot = metadata
	next.LocalCut = false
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
	path := j.snapshotPath(sum[:])
	if preStaged {
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() || info.Size() != int64(len(snapshot.GetData())) {
			if err := j.stageSnapshot(path, snapshot.GetData()); err != nil {
				return err
			}
		}
	} else if err := j.stageSnapshot(path, snapshot.GetData()); err != nil {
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
	j.stateMu.RLock()
	current := hex.EncodeToString(j.state.SnapshotSum)
	j.stateMu.RUnlock()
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
