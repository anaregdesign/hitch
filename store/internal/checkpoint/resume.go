package checkpoint

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding"
	"errors"
	"hash"
	"io"
	"os"
	"slices"
	"sync"
)

const DefaultMaxResumeSessions = 8
const ChunkBytes = 1 << 20
const MaxManifestBytes = (MaxBytes / ChunkBytes) * sha256.Size

var (
	ErrResumeActive     = errors.New("checkpoint transfer session is already active")
	ErrResumeOffset     = errors.New("checkpoint resume offset does not match staged progress")
	ErrChunkFrame       = errors.New("invalid checkpoint chunk frame")
	ErrChunkDigest      = errors.New("checkpoint chunk digest mismatch")
	ErrIncompleteStream = errors.New("incomplete checkpoint chunk stream")
	ErrDigestMismatch   = errors.New("checkpoint payload digest mismatch")
)

// ResumeKey uniquely binds a chunked checkpoint transfer to its exact shard
// epoch, recipient replica, Raft snapshot coordinate, format, and SHA-256 digest.
type ResumeKey struct {
	ShardID           uint64
	RangeEpoch        uint64
	MembershipVersion uint64
	Incarnation       [16]byte
	TargetReplicaID   uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	FormatVersion     uint32
	PayloadSHA256     [sha256.Size]byte
}

type resumeSession struct {
	key            ResumeKey
	path           string
	sizeBytes      uint64
	totalChunks    uint64
	verifiedChunks uint64
	verifiedBytes  uint64
	hashState      []byte
	chunkSums      []byte
	seq            uint64
	active         bool
	evicted        bool
}

type installedBase struct {
	key       ResumeKey
	size      uint64
	chunkSums []byte
}

// ResumeStore retains bounded, chunk-verified partial checkpoint transfers on
// local staging storage so interrupted multi-GiB transfers can resume from the
// contiguous verified prefix without re-transmitting earlier chunks.
type ResumeStore struct {
	mu          sync.Mutex
	dir         string
	maxSessions int
	seq         uint64
	closed      bool
	sessions    map[ResumeKey]*resumeSession
	bases       []installedBase
}

// BaseManifest advertises a previously installed image only while the
// Journal still selects it. No cached hint pins a file or a generation.
func (s *ResumeStore) BaseManifest(target ResumeKey, selected Descriptor) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, base := range s.bases {
		k := base.key
		if k.ShardID == target.ShardID && k.TargetReplicaID == target.TargetReplicaID &&
			k.Incarnation == target.Incarnation && k.RangeEpoch == target.RangeEpoch &&
			k.MembershipVersion == target.MembershipVersion && k.FormatVersion == target.FormatVersion &&
			k.LastIncludedIndex < target.LastIncludedIndex && k.LastIncludedTerm <= target.LastIncludedTerm &&
			k.PayloadSHA256 == selected.Sum && base.size == selected.Size && k.PayloadSHA256 != target.PayloadSHA256 {
			return bytes.Clone(base.chunkSums)
		}
	}
	return nil
}

// ForgetBase ensures an unreadable or damaged image will not be advertised
// again on the next attempt. A newer image for the shard remains eligible.
func (s *ResumeStore) ForgetBase(selected Descriptor) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bases = slices.DeleteFunc(s.bases, func(b installedBase) bool { return b.key.PayloadSHA256 == selected.Sum })
}

func NewResumeStore(dir string, maxSessions int) *ResumeStore {
	if maxSessions <= 0 {
		maxSessions = DefaultMaxResumeSessions
	}
	return &ResumeStore{
		dir:         dir,
		maxSessions: maxSessions,
		sessions:    make(map[ResumeKey]*resumeSession),
	}
}

// Progress returns the contiguous verified chunk count and cumulative byte
// offset staged for key, or (0, 0) when no verified prefix exists.
func (s *ResumeStore) Progress(key ResumeKey) (verifiedChunks, verifiedBytes uint64) {
	if s == nil {
		return 0, 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	session := s.sessions[key]
	if session == nil || session.evicted {
		return 0, 0
	}
	return session.verifiedChunks, session.verifiedBytes
}

// PruneShard removes any idle staged resume sessions for shardID and deletes
// their staging files. Active transfers are marked evicted so Close cleans up.
func (s *ResumeStore) PruneShard(shardID uint64) error {
	if s == nil {
		return nil
	}
	var paths []string
	s.mu.Lock()
	s.bases = slices.DeleteFunc(s.bases, func(b installedBase) bool { return b.key.ShardID == shardID })
	for key, session := range s.sessions {
		if key.ShardID != shardID {
			continue
		}
		delete(s.sessions, key)
		session.evicted = true
		if !session.active {
			paths = append(paths, session.path)
		}
	}
	s.mu.Unlock()
	var err error
	for _, path := range paths {
		if removeErr := os.Remove(path); !errors.Is(removeErr, os.ErrNotExist) {
			err = errors.Join(err, removeErr)
		}
	}
	return err
}

// Close removes all idle staged resume files and marks any active sessions for
// immediate deletion when their writers close.
func (s *ResumeStore) Close() error {
	if s == nil {
		return nil
	}
	var paths []string
	s.mu.Lock()
	s.closed = true
	s.bases = nil
	for key, session := range s.sessions {
		delete(s.sessions, key)
		session.evicted = true
		if !session.active {
			paths = append(paths, session.path)
		}
	}
	s.mu.Unlock()
	var err error
	for _, path := range paths {
		if removeErr := os.Remove(path); !errors.Is(removeErr, os.ErrNotExist) {
			err = errors.Join(err, removeErr)
		}
	}
	return err
}

// Begin opens or resumes a staged checkpoint session.
func (s *ResumeStore) Begin(
	ctx context.Context,
	key ResumeKey,
	sizeBytes, totalChunks, startChunkIndex, startOffsetBytes, maxChunkBytes uint64,
) (*ResumeWriter, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if sizeBytes == 0 || sizeBytes > MaxBytes || maxChunkBytes == 0 {
		return nil, ErrSize
	}
	if totalChunks == 0 || totalChunks > sizeBytes {
		return nil, ErrChunkFrame
	}
	if (startChunkIndex == 0) != (startOffsetBytes == 0) ||
		startChunkIndex >= totalChunks || startOffsetBytes >= sizeBytes {
		return nil, ErrResumeOffset
	}

	var stalePaths []string
	defer func() {
		for _, path := range stalePaths {
			_ = os.Remove(path)
		}
	}()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, os.ErrClosed
	}
	// Evict any superseded idle session for the same (ShardID, TargetReplicaID).
	for otherKey, other := range s.sessions {
		if otherKey != key && otherKey.ShardID == key.ShardID && otherKey.TargetReplicaID == key.TargetReplicaID && !other.active {
			delete(s.sessions, otherKey)
			other.evicted = true
			stalePaths = append(stalePaths, other.path)
		}
	}

	session := s.sessions[key]
	if session != nil && session.active {
		s.mu.Unlock()
		return nil, ErrResumeActive
	}

	if startChunkIndex > 0 {
		if session == nil || session.evicted ||
			session.sizeBytes != sizeBytes || session.totalChunks != totalChunks ||
			session.verifiedChunks != startChunkIndex || session.verifiedBytes != startOffsetBytes {
			s.mu.Unlock()
			return nil, ErrResumeOffset
		}
		s.seq++
		session.seq = s.seq
		session.active = true
		path := session.path
		savedHash := bytes.Clone(session.hashState)
		s.mu.Unlock()

		file, err := os.OpenFile(path, os.O_RDWR, 0o600)
		if err != nil {
			s.evictBroken(key, session)
			return nil, ErrResumeOffset
		}
		info, statErr := file.Stat()
		if statErr != nil || !info.Mode().IsRegular() || uint64(info.Size()) < startOffsetBytes {
			_ = file.Close()
			s.evictBroken(key, session)
			return nil, ErrResumeOffset
		}
		if uint64(info.Size()) > startOffsetBytes {
			if err := file.Truncate(int64(startOffsetBytes)); err != nil {
				_ = file.Close()
				s.evictBroken(key, session)
				return nil, err
			}
		}
		if _, err := file.Seek(int64(startOffsetBytes), io.SeekStart); err != nil {
			_ = file.Close()
			s.evictBroken(key, session)
			return nil, err
		}
		hasher := sha256.New()
		if err := hasher.(encoding.BinaryUnmarshaler).UnmarshalBinary(savedHash); err != nil {
			_ = file.Close()
			s.evictBroken(key, session)
			return nil, err
		}
		return &ResumeWriter{
			store:          s,
			session:        session,
			file:           file,
			hash:           hasher,
			maxChunkBytes:  maxChunkBytes,
			verifiedChunks: startChunkIndex,
			verifiedBytes:  startOffsetBytes,
			nextCheck:      startOffsetBytes + spaceCheckBytes,
		}, nil
	}

	// Fresh transfer starting at chunk 0: reuse or allocate a staging file.
	if session == nil {
		for len(s.sessions) >= s.maxSessions {
			var oldestKey ResumeKey
			var oldest *resumeSession
			for candKey, cand := range s.sessions {
				if cand.active {
					continue
				}
				if oldest == nil || cand.seq < oldest.seq {
					oldestKey, oldest = candKey, cand
				}
			}
			if oldest == nil {
				break
			}
			delete(s.sessions, oldestKey)
			oldest.evicted = true
			stalePaths = append(stalePaths, oldest.path)
		}
		s.seq++
		session = &resumeSession{
			key:         key,
			sizeBytes:   sizeBytes,
			totalChunks: totalChunks,
			seq:         s.seq,
			active:      true,
		}
		s.sessions[key] = session
	} else {
		s.seq++
		session.sizeBytes = sizeBytes
		session.totalChunks = totalChunks
		session.verifiedChunks = 0
		session.verifiedBytes = 0
		session.hashState = nil
		session.chunkSums = nil
		session.seq = s.seq
		session.active = true
	}
	existingPath := session.path
	s.mu.Unlock()

	if err := CheckSpace(s.dir, 0); err != nil {
		s.releaseNew(key, session)
		return nil, err
	}
	var file *os.File
	var err error
	if existingPath != "" {
		file, err = os.OpenFile(existingPath, os.O_RDWR|os.O_TRUNC, 0o600)
		if errors.Is(err, os.ErrNotExist) {
			existingPath = ""
		}
	}
	if existingPath == "" {
		file, err = os.CreateTemp(s.dir, ".staging-resume-")
		if err == nil {
			s.mu.Lock()
			session.path = file.Name()
			s.mu.Unlock()
		}
	}
	if err != nil {
		s.releaseNew(key, session)
		return nil, err
	}
	hasher := sha256.New()
	initHash, err := hasher.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		_ = file.Close()
		s.releaseNew(key, session)
		return nil, err
	}
	s.mu.Lock()
	session.hashState = initHash
	s.mu.Unlock()
	return &ResumeWriter{
		store:         s,
		session:       session,
		file:          file,
		hash:          hasher,
		maxChunkBytes: maxChunkBytes,
		nextCheck:     spaceCheckBytes,
	}, nil
}

func (s *ResumeStore) evictBroken(key ResumeKey, session *resumeSession) {
	s.mu.Lock()
	if s.sessions[key] == session {
		delete(s.sessions, key)
	}
	session.active = false
	session.evicted = true
	path := session.path
	s.mu.Unlock()
	if path != "" {
		_ = os.Remove(path)
	}
}

func (s *ResumeStore) releaseNew(key ResumeKey, session *resumeSession) {
	s.evictBroken(key, session)
}

// ResumeWriter verifies and appends ordered chunks to a resumable session.
type ResumeWriter struct {
	store          *ResumeStore
	session        *resumeSession
	file           *os.File
	hash           hash.Hash
	maxChunkBytes  uint64
	verifiedChunks uint64
	verifiedBytes  uint64
	nextCheck      uint64
	closed         bool
	committed      bool
}

func (w *ResumeWriter) VerifiedChunks() uint64 { return w.verifiedChunks }
func (w *ResumeWriter) VerifiedBytes() uint64  { return w.verifiedBytes }

func (w *ResumeWriter) AppendChunk(ctx context.Context, chunkIndex, offsetBytes uint64, chunkSum, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dataLen := uint64(len(data))
	if dataLen == 0 || dataLen > w.maxChunkBytes ||
		chunkIndex != w.verifiedChunks || offsetBytes != w.verifiedBytes ||
		w.verifiedChunks >= w.session.totalChunks ||
		dataLen > w.session.sizeBytes-w.verifiedBytes ||
		len(chunkSum) != sha256.Size {
		return ErrChunkFrame
	}
	nextChunks := w.verifiedChunks + 1
	nextBytes := w.verifiedBytes + dataLen
	if nextChunks < w.session.totalChunks && nextBytes == w.session.sizeBytes {
		return ErrIncompleteStream
	}
	sum := sha256.Sum256(data)
	if !bytes.Equal(sum[:], chunkSum) {
		return ErrChunkDigest
	}
	if nextBytes >= w.nextCheck {
		if err := CheckSpace(w.file.Name(), dataLen); err != nil {
			return err
		}
		w.nextCheck = nextBytes + spaceCheckBytes
	}
	if n, err := w.file.Write(data); err != nil {
		if n > 0 {
			_ = w.file.Truncate(int64(w.verifiedBytes))
			_, _ = w.file.Seek(int64(w.verifiedBytes), io.SeekStart)
		}
		return err
	}
	_, _ = w.hash.Write(data)
	marshaled, err := w.hash.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		_ = w.file.Truncate(int64(w.verifiedBytes))
		_, _ = w.file.Seek(int64(w.verifiedBytes), io.SeekStart)
		return err
	}
	w.verifiedChunks = nextChunks
	w.verifiedBytes = nextBytes
	w.store.mu.Lock()
	w.session.verifiedChunks = nextChunks
	w.session.verifiedBytes = nextBytes
	w.session.hashState = marshaled
	// Record only canonical chunk boundaries. The maximum allocation is
	// derived from the bounded image size, never a peer-supplied frame count.
	if w.maxChunkBytes == ChunkBytes && w.session.totalChunks == (w.session.sizeBytes+ChunkBytes-1)/ChunkBytes &&
		offsetBytes == chunkIndex*ChunkBytes && dataLen == min(ChunkBytes, w.session.sizeBytes-offsetBytes) &&
		uint64(len(w.session.chunkSums)) == chunkIndex*sha256.Size {
		if chunkIndex == 0 {
			w.session.chunkSums = make([]byte, 0, w.session.totalChunks*sha256.Size)
		}
		w.session.chunkSums = append(w.session.chunkSums, sum[:]...)
	}
	w.store.mu.Unlock()
	return nil
}

// Commit finalizes a completed transfer into an immutable Artifact once all
// chunks and the overall SHA-256 digest match. If fewer than totalChunks were
// received, Commit returns ErrIncompleteStream and leaves verified chunks
// staged for resume when Close runs.
func (w *ResumeWriter) Commit(ctx context.Context) (*Artifact, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, w.verifiedChunks, err
	}
	if w.verifiedChunks != w.session.totalChunks || w.verifiedBytes != w.session.sizeBytes {
		if w.verifiedChunks == w.session.totalChunks {
			w.store.mu.Lock()
			w.session.evicted = true
			w.store.mu.Unlock()
		}
		return nil, w.verifiedChunks, ErrIncompleteStream
	}
	if err := w.file.Sync(); err != nil {
		return nil, w.verifiedChunks, err
	}
	if err := w.file.Close(); err != nil {
		w.file = nil
		return nil, w.verifiedChunks, err
	}
	w.file = nil
	w.closed = true

	sum := [sha256.Size]byte(w.hash.Sum(nil))
	w.store.mu.Lock()
	if w.store.sessions[w.session.key] == w.session {
		delete(w.store.sessions, w.session.key)
	}
	w.session.active = false
	path := w.session.path
	w.store.mu.Unlock()

	if sum != w.session.key.PayloadSHA256 {
		_ = os.Remove(path)
		return nil, w.verifiedChunks, ErrDigestMismatch
	}
	w.committed = true
	return &Artifact{
		Descriptor: Descriptor{Size: w.verifiedBytes, Sum: sum},
		path:       path,
	}, w.verifiedChunks, nil
}

// RememberBase is called only after a successful shard install. Transfer
// the completed manifest to a bounded FIFO, including any resumed prefix.
func (w *ResumeWriter) RememberBase() {
	s := w.store
	s.mu.Lock()
	defer s.mu.Unlock()
	b := w.session
	if !w.committed || s.closed || b.evicted || b.totalChunks < 2 ||
		uint64(len(b.chunkSums)) != b.totalChunks*sha256.Size {
		return
	}
	s.bases = slices.DeleteFunc(s.bases, func(old installedBase) bool { return old.key.ShardID == b.key.ShardID })
	if len(s.bases) >= s.maxSessions {
		s.bases = slices.Delete(s.bases, 0, 1)
	}
	s.bases = append(s.bases, installedBase{key: b.key, size: b.sizeBytes, chunkSums: b.chunkSums})
}

// Close releases an uncommitted writer while preserving any verified chunk
// prefix on disk for subsequent resume (or deleting the file if zero chunks
// were verified or the session was evicted).
func (w *ResumeWriter) Close() error {
	if w == nil || w.closed {
		return nil
	}
	w.closed = true
	var fileErr error
	if w.file != nil {
		_ = w.file.Truncate(int64(w.verifiedBytes))
		if w.verifiedChunks > 0 {
			fileErr = w.file.Sync()
		}
		fileErr = errors.Join(fileErr, w.file.Close())
		w.file = nil
	}
	var removePath string
	w.store.mu.Lock()
	w.session.active = false
	if w.verifiedChunks == 0 || w.session.evicted || w.store.closed {
		if w.store.sessions[w.session.key] == w.session {
			delete(w.store.sessions, w.session.key)
		}
		removePath = w.session.path
	}
	w.store.mu.Unlock()
	if removePath != "" {
		if err := os.Remove(removePath); !errors.Is(err, os.ErrNotExist) {
			fileErr = errors.Join(fileErr, err)
		}
	}
	return fileErr
}
