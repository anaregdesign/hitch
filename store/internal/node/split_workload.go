package node

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

const (
	workloadAttemptHeader = "Hitch-Workload-Attempt"
	splitWindowDuration   = 30 * time.Second
	splitHistoryWindows   = 3
	splitSamplesPerWindow = 256
	splitTrackedShards    = 16
)

type splitWork struct {
	Reads    uint64 `json:"read_keys"`
	Writes   uint64 `json:"write_keys"`
	Bytes    uint64 `json:"bytes"`
	Examined uint64 `json:"scan_keys_examined"`
}

func (w *splitWork) add(other splitWork) {
	w.Reads += other.Reads
	w.Writes += other.Writes
	w.Bytes += other.Bytes
	w.Examined += other.Examined
}

type splitAttempt uint8

const (
	splitFirst splitAttempt = iota
	splitRetry
	splitUnknown
	splitAttemptCount
)

type splitWorkKind uint8

const (
	splitGet splitWorkKind = iota
	splitBatchGet
	splitScan
	splitOnePhase
	splitParticipant
	splitWorkKindCount
)

type splitWorkItem struct {
	kind splitWorkKind
	work splitWork
	// low and high are inclusive physical keys. Scan bounds describe potential
	// fanout separately from the index span that actually consumed work.
	low, high          []byte
	scanStart, scanEnd []byte
}

func (item splitWorkItem) bounded() bool {
	return max(len(item.low), len(item.high), len(item.scanStart), len(item.scanEnd)) <= mvcc.MaxWorkPositionBytes
}

func (item splitWorkItem) retain() splitWorkItem {
	item.low, item.high = bytes.Clone(item.low), bytes.Clone(item.high)
	item.scanStart, item.scanEnd = bytes.Clone(item.scanStart), bytes.Clone(item.scanEnd)
	return item
}

type splitSampleEpoch struct {
	replica, election, rangeEpoch, membership uint64
}

func (e splitSampleEpoch) olderThan(other splitSampleEpoch) bool {
	switch {
	case e.rangeEpoch != other.rangeEpoch:
		return e.rangeEpoch < other.rangeEpoch
	case e.membership != other.membership:
		return e.membership < other.membership
	case e.replica != other.replica:
		return e.replica < other.replica
	default:
		return e.election < other.election
	}
}

func localSplitEpoch(replica *raftReplica, target *cluster.ShardTarget) (splitSampleEpoch, bool) {
	status := replica.raft.OperationalState()
	if status.Leader != replica.replicaID || status.Elections == 0 {
		return splitSampleEpoch{}, false
	}
	return splitSampleEpoch{replica.replicaID, status.Elections, target.RangeEpoch, target.MembershipVersion}, true
}

type splitWorkWindow struct {
	number   int64
	attempts [splitAttemptCount]uint64
	work     [splitAttemptCount]splitWork
	kinds    [splitWorkKindCount]uint64
	spread   [3]splitWork
	items    []splitWorkItem
}

type splitShardSamples struct {
	epoch   splitSampleEpoch
	last    int64
	windows [splitHistoryWindows + 1]splitWorkWindow
}

type splitSampler struct {
	now      func() time.Time
	start    time.Time
	duration time.Duration

	mu          sync.Mutex
	shards      map[uint64]*splitShardSamples
	observed    [splitAttemptCount]uint64
	dropped     uint64
	assessments [splitReasons]uint64
}

func newSplitSampler(now func() time.Time, duration time.Duration) *splitSampler {
	return &splitSampler{now: now, start: now(), duration: duration, shards: make(map[uint64]*splitShardSamples)}
}

func (s *splitSampler) windowNumber(t time.Time) int64 {
	return int64(t.Sub(s.start) / s.duration)
}

func (s *splitSampler) record(shardID uint64, epoch splitSampleEpoch, attempt splitAttempt, item splitWorkItem) {
	if !item.bounded() {
		attempt = splitUnknown
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	elapsed := s.now().Sub(s.start)
	windowNumber := int64(elapsed / s.duration)
	shard := s.shards[shardID]
	if shard == nil || shard.epoch != epoch {
		if shard != nil && epoch.olderThan(shard.epoch) {
			return
		}
		if shard == nil && len(s.shards) == splitTrackedShards {
			for id, existing := range s.shards {
				if existing.last < windowNumber-splitHistoryWindows {
					delete(s.shards, id)
				}
			}
			if len(s.shards) == splitTrackedShards {
				s.dropped++
				return
			}
		}
		shard = &splitShardSamples{epoch: epoch}
		s.shards[shardID] = shard
	}
	shard.last = windowNumber
	window := &shard.windows[windowNumber%int64(len(shard.windows))]
	if window.number != windowNumber {
		*window = splitWorkWindow{number: windowNumber}
	}
	s.observed[attempt]++
	window.attempts[attempt]++
	window.work[attempt].add(item.work)
	if attempt != splitFirst {
		return
	}
	window.kinds[item.kind]++
	window.spread[int((elapsed%s.duration)*time.Duration(len(window.spread))/s.duration)].add(item.work)
	if len(window.items) < splitSamplesPerWindow {
		window.items = append(window.items, item.retain())
		return
	}
	// Reservoir sampling does not systematically prefer earlier work in a window.
	if index := rand.Uint64N(window.attempts[splitFirst]); index < splitSamplesPerWindow {
		window.items[index] = item.retain()
	}
}

func (s *splitSampler) recent(shardID uint64, epoch splitSampleEpoch) ([]splitWorkWindow, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	last := s.windowNumber(s.now()) - 1
	first := last - splitHistoryWindows + 1
	shard := s.shards[shardID]
	if shard == nil || shard.epoch != epoch || first < 0 {
		return nil, time.Time{}
	}
	windows := make([]splitWorkWindow, 0, splitHistoryWindows)
	for number := first; number <= last; number++ {
		w := shard.windows[number%int64(len(shard.windows))]
		if w.number != number || len(w.items) == 0 {
			return nil, time.Time{}
		}
		w.items = slices.Clone(w.items)
		windows = append(windows, w)
	}
	return windows, s.start.Add(time.Duration(last+1) * s.duration)
}

func (s *splitSampler) writeMetrics(out *bytes.Buffer) {
	s.mu.Lock()
	observed, dropped, assessments := s.observed, s.dropped, s.assessments
	s.mu.Unlock()
	const attempts = "hitch_store_traffic_split_observations_total"
	writeType(out, attempts, "counter")
	for i, label := range [...]string{"first", "retry", "unattributed"} {
		fmt.Fprintf(out, "%s{attempt=%q} %d\n", attempts, label, observed[i])
	}
	writeScalar(out, "hitch_store_traffic_split_capacity_drops_total", "counter", dropped)
	const decisions = "hitch_store_traffic_split_assessments_total"
	writeType(out, decisions, "counter")
	for reason, count := range assessments {
		if count != 0 {
			fmt.Fprintf(out, "%s{reason=%q} %d\n", decisions, splitReasonNames[reason], count)
		}
	}
}

type splitObservation struct {
	sampler *splitSampler
	replica *raftReplica
	target  *cluster.ShardTarget
	epoch   splitSampleEpoch
	attempt splitAttempt
}

func (n *Node) startSplitObservation(replica *raftReplica, target *cluster.ShardTarget, request interface{ Header() http.Header }) splitObservation {
	if n.splitSampler == nil {
		return splitObservation{}
	}
	epoch, ok := localSplitEpoch(replica, target)
	if !ok {
		return splitObservation{}
	}
	attempt := splitUnknown
	if values := request.Header().Values(workloadAttemptHeader); len(values) == 1 {
		switch values[0] {
		case "first":
			attempt = splitFirst
		case "retry":
			attempt = splitRetry
		}
	}
	return splitObservation{n.splitSampler, replica, target, epoch, attempt}
}

func (o splitObservation) record(item splitWorkItem) {
	if epoch, ok := localSplitEpoch(o.replica, o.target); ok && epoch == o.epoch {
		o.sampler.record(o.target.ShardId, o.epoch, o.attempt, item)
	}
}

func (o splitObservation) get(keyspace string, key []byte, valueBytes int) {
	if o.sampler == nil {
		return
	}
	key = mvcc.PhysicalPosition(keyspace, key)
	o.record(splitWorkItem{kind: splitGet, low: key, high: key,
		work: splitWork{Reads: 1, Bytes: uint64(len(key) + valueBytes)}})
}

type splitKeySpan struct{ low, high []byte }

func (s *splitKeySpan) add(key []byte) {
	if s.low == nil || bytes.Compare(key, s.low) < 0 {
		s.low = key
	}
	if s.high == nil || bytes.Compare(key, s.high) > 0 {
		s.high = key
	}
}

func (o splitObservation) keys(kind splitWorkKind, keyspace string, span splitKeySpan, reads, writes, workBytes int) {
	o.record(splitWorkItem{
		kind: kind, low: mvcc.PhysicalPosition(keyspace, span.low), high: mvcc.PhysicalPosition(keyspace, span.high),
		work: splitWork{Reads: uint64(reads), Writes: uint64(writes), Bytes: uint64(workBytes)},
	})
}

func (o splitObservation) scan(request *cluster.ScanRequest, examined *mvcc.ScanWork) {
	start := request.GetPhysicalRange().GetStart()
	if request.PhysicalAfterKey != nil {
		start = request.PhysicalAfterKey
	}
	if examined.Unbounded {
		o.attempt = splitUnknown
	}
	low, high := examined.First, examined.Last
	if low == nil {
		low, high = start, start
	}
	o.record(splitWorkItem{
		kind: splitScan, low: low, high: high, scanStart: start, scanEnd: request.PhysicalRange.End,
		work: splitWork{Reads: 1, Bytes: examined.Bytes, Examined: examined.Examined},
	})
}
