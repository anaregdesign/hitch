package kv

import (
	"encoding/binary"
	"sync"
	"time"
)

const (
	recentConflictShards = 64
	recentConflictWays   = 4
	recentConflictTTL    = 5 * time.Second
)

type recentConflictTracker struct {
	shards [recentConflictShards]recentConflictShard
}

type recentConflictShard struct {
	mu    sync.Mutex
	slots [recentConflictWays]recentConflictSlot
}

type recentConflictSlot struct {
	keyHash   uint64
	untilNano int64
	inFlight  uint32
	hits      uint32
}

func conflictKeyHash(keyspaceID uint32, key []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], keyspaceID)
	h := uint64(offset64)
	for _, b := range hdr {
		h ^= uint64(b)
		h *= prime64
	}
	for _, b := range key {
		h ^= uint64(b)
		h *= prime64
	}
	if h == 0 {
		return 1
	}
	return h
}

func (t *recentConflictTracker) shardFor(h uint64) *recentConflictShard {
	return &t.shards[(h^(h>>32))%recentConflictShards]
}

// beginKeys registers keys as in-flight and reports whether any key is already
// contended (either another 2PC on this coordinator is concurrently touching
// the same key, or the key conflicted recently).
func (t *recentConflictTracker) beginKeys(keyspaceID uint32, keys [][]byte, now time.Time) (contended bool, release func()) {
	nowNano := now.UnixNano()
	hashes := make([]uint64, len(keys))
	for i, key := range keys {
		h := conflictKeyHash(keyspaceID, key)
		hashes[i] = h
		if t.shardFor(h).enterKey(h, nowNano) {
			contended = true
		}
	}
	var once sync.Once
	return contended, func() {
		once.Do(func() {
			for _, h := range hashes {
				t.shardFor(h).leaveKey(h)
			}
		})
	}
}

func (t *recentConflictTracker) isContended(keyspaceID uint32, keys [][]byte, now time.Time) bool {
	nowNano := now.UnixNano()
	for _, key := range keys {
		h := conflictKeyHash(keyspaceID, key)
		if t.shardFor(h).hasContention(h, nowNano) {
			return true
		}
	}
	return false
}

func (t *recentConflictTracker) mark(keyspaceID uint32, keys [][]byte, now time.Time) {
	nowNano := now.UnixNano()
	untilNano := now.Add(recentConflictTTL).UnixNano()
	for _, key := range keys {
		h := conflictKeyHash(keyspaceID, key)
		t.shardFor(h).markKey(h, nowNano, untilNano)
	}
}

func (s *recentConflictShard) enterKey(h uint64, nowNano int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := range s.slots {
		if s.slots[i].keyHash == h {
			hot := s.slots[i].inFlight > 0 || s.slots[i].untilNano > nowNano
			s.slots[i].inFlight++
			if hot {
				s.slots[i].hits++
			}
			return hot
		}
	}
	for i := range s.slots {
		if s.slots[i].inFlight == 0 && s.slots[i].untilNano <= nowNano {
			s.slots[i] = recentConflictSlot{keyHash: h, inFlight: 1}
			return false
		}
	}
	victim := -1
	for i := range s.slots {
		if s.slots[i].inFlight == 0 && s.slots[i].hits == 0 &&
			(victim < 0 || s.slots[i].untilNano < s.slots[victim].untilNano) {
			victim = i
		}
	}
	if victim < 0 {
		for i := range s.slots {
			if s.slots[i].inFlight == 0 &&
				(victim < 0 || s.slots[i].untilNano < s.slots[victim].untilNano) {
				victim = i
			}
		}
	}
	if victim >= 0 {
		s.slots[victim] = recentConflictSlot{keyHash: h, inFlight: 1}
	}
	return false
}

func (s *recentConflictShard) hasContention(h uint64, nowNano int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := range s.slots {
		if s.slots[i].keyHash == h {
			return s.slots[i].inFlight > 1 || s.slots[i].untilNano > nowNano
		}
	}
	return false
}

func (s *recentConflictShard) leaveKey(h uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := range s.slots {
		if s.slots[i].keyHash == h && s.slots[i].inFlight > 0 {
			s.slots[i].inFlight--
			return
		}
	}
}

func (s *recentConflictShard) markKey(h uint64, nowNano, untilNano int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := range s.slots {
		if s.slots[i].keyHash == h {
			if s.slots[i].untilNano <= nowNano && s.slots[i].inFlight == 0 {
				s.slots[i].hits = 0
			}
			s.slots[i].untilNano = untilNano
			return
		}
	}
	for i := range s.slots {
		if s.slots[i].inFlight == 0 && s.slots[i].untilNano <= nowNano {
			s.slots[i] = recentConflictSlot{keyHash: h, untilNano: untilNano}
			return
		}
	}
	victim := -1
	for i := range s.slots {
		if s.slots[i].inFlight == 0 && s.slots[i].hits == 0 &&
			(victim < 0 || s.slots[i].untilNano < s.slots[victim].untilNano) {
			victim = i
		}
	}
	if victim < 0 {
		for i := range s.slots {
			if s.slots[i].inFlight == 0 &&
				(victim < 0 || s.slots[i].untilNano < s.slots[victim].untilNano) {
				victim = i
			}
		}
	}
	if victim >= 0 {
		s.slots[victim] = recentConflictSlot{keyHash: h, untilNano: untilNano}
	}
}
