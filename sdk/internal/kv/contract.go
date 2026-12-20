package kv

import (
	"bytes"
	"context"
	"sort"
	"sync"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

const (
	MaxMessageBytes          = 4 << 20
	MinKeyspaceBytes         = 1
	MaxKeyspaceBytes         = 64
	maxKeyBytes              = 16 << 10
	MaxPhysicalPositionBytes = MaxKeyspaceBytes + 1 + maxKeyBytes
	maxValueBytes            = 512 << 10
	maxOperations            = 128
	maxReadViewBytes         = 512
	maxAttempts              = 4
	replicaDeadline          = time.Second
)

// MinPhysicalPosition is the smallest valid encoded PhysicalPosition ("0\x00").
var MinPhysicalPosition = []byte{'0', 0}

type routes interface {
	Lookup(context.Context, []byte) (*cluster.ShardRoute, error)
	Refresh(context.Context, []byte) (*cluster.ShardRoute, error)
	AllocateTimestamp(context.Context, []byte) (uint64, error)
	Replica(*cluster.ShardReplica) (Replica, error)
	ObserveLeaderHint(*cluster.ShardRoute, uint64)
	ObserveRouteHint(*cluster.ShardRoute)
}

type causalTimestampAllocator interface {
	AllocateTimestampAfter(ctx context.Context, expectedIncarnation []byte, minAfterTs uint64) (uint64, error)
}

type routeCacheInspector interface {
	PeekCachedRoute(position []byte) (*cluster.ShardRoute, bool)
	AllocateTimestampWithIncarnation(ctx context.Context, expectedIncarnation []byte, minAfterTs uint64) (uint64, []byte, error)
}

// Replica serves KV and transaction operations for a selected Store. Acquiring
// it is separate from dispatch, so setup failures cannot imply an Apply outcome.
type Replica interface {
	Get(context.Context, *cluster.GetRequest) (*cluster.GetResponse, error)
	BatchGet(context.Context, *cluster.BatchGetRequest) (*cluster.BatchGetResponse, error)
	Scan(context.Context, *cluster.ScanRequest) (*cluster.ScanResponse, error)
	Apply(context.Context, *cluster.ApplyRequest) (*cluster.ApplyResponse, error)
	Prewrite(context.Context, *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error)
	FinishPrimary(context.Context, *cluster.FinishPrimaryRequest) (*cluster.FinishPrimaryResponse, error)
	GetPrimaryStatus(context.Context, *cluster.GetPrimaryStatusRequest) (*cluster.GetPrimaryStatusResponse, error)
}

// twoPhaseApply coordinates two-phase commit for a public Apply request.
type twoPhaseApply func(context.Context, *pb.ApplyRequest, bool) (*pb.ApplyResponse, error)

type Coordinator struct {
	routes                         routes
	coordinatorID                  string
	applyTwoPhase                  twoPhaseApply
	defaultTwoPhase                bool
	observeApply                   func(string, time.Duration, *pb.ApplyResponse, error)
	observePhase                   func(string, time.Duration, string, error)
	observeTransactionRetry        func(mode, reason string)
	parallelSecondaryPrewriteLimit int
	cachedPrimaryFinishRoute       bool
	recentConflicts                recentConflictTracker

	pushMu     sync.Mutex
	pushClosed bool
	pushCtx    context.Context
	pushCancel context.CancelFunc
	pushQueues map[uint64]*shardResolveQueue
	pushWG     sync.WaitGroup
}

// SetParallelSecondaryPrewriteLimit configures the per-Apply limit before use.
func (h *Coordinator) SetParallelSecondaryPrewriteLimit(limit int) {
	h.parallelSecondaryPrewriteLimit = min(limit, 8)
}

// SetCachedPrimaryFinishRoute configures primary finish routing before use.
func (h *Coordinator) SetCachedPrimaryFinishRoute(enabled bool) {
	h.cachedPrimaryFinishRoute = enabled
}

func (h *Coordinator) SetApplyObserver(observe func(string, time.Duration, *pb.ApplyResponse, error)) {
	h.observeApply = observe
}

// SetPhaseObserver configures transaction timing before the handler serves requests.
func (h *Coordinator) SetPhaseObserver(observe func(phase string, duration time.Duration, outcome string, err error)) {
	h.observePhase = observe
}

// SetTransactionRetryObserver reports when Apply starts another attempt.
func (h *Coordinator) SetTransactionRetryObserver(observe func(mode, reason string)) {
	h.observeTransactionRetry = observe
}

// NewSnapshotReader needs no transaction coordinator or secondary workers.
func NewSnapshotReader(router routes) *Coordinator {
	return &Coordinator{routes: router, pushClosed: true}
}

func New(router routes, coordinatorID string) *Coordinator {
	pushCtx, pushCancel := context.WithCancel(context.Background())
	coordinator := &Coordinator{
		routes:          router,
		coordinatorID:   coordinatorID,
		defaultTwoPhase: true,
		pushCtx:         pushCtx,
		pushCancel:      pushCancel,
		pushQueues:      make(map[uint64]*shardResolveQueue),
	}
	coordinator.applyTwoPhase = coordinator.coordinateTwoPhaseApply
	return coordinator
}

// Close drains in-flight asynchronous secondary lock pushes within a bounded
// grace window and stops background workers before router transports close.
func (h *Coordinator) Close() {
	if h == nil {
		return
	}
	h.pushMu.Lock()
	if h.pushClosed {
		h.pushMu.Unlock()
		h.pushWG.Wait()
		return
	}
	h.pushClosed = true
	cancel := h.pushCancel
	h.pushMu.Unlock()

	done := make(chan struct{})
	go func() {
		h.pushWG.Wait()
		close(done)
	}()
	timer := time.NewTimer(250 * time.Millisecond)
	select {
	case <-done:
		timer.Stop()
	case <-timer.C:
	}
	if cancel != nil {
		cancel()
	}
	<-done
}

// ValidKeyspace reports whether name satisfies Hitch's canonical Keyspace grammar
// ^[0-9A-Za-z][0-9A-Za-z._/-]{0,63}$.
func ValidKeyspace(name string) bool {
	if len(name) < MinKeyspaceBytes || len(name) > MaxKeyspaceBytes {
		return false
	}
	if !isKeyspaceAlnum(name[0]) {
		return false
	}
	for i := 1; i < len(name); i++ {
		c := name[i]
		if !isKeyspaceAlnum(c) && c != '.' && c != '_' && c != '/' && c != '-' {
			return false
		}
	}
	return true
}

func isKeyspaceAlnum(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
}

// SplitPhysicalPosition splits an encoded PhysicalPosition (<keyspace> || 0x00 || <logical_key>)
// into its validated Keyspace name and logical key slice.
func SplitPhysicalPosition(pos []byte) (string, []byte, bool) {
	if len(pos) < MinKeyspaceBytes+1 || len(pos) > MaxPhysicalPositionBytes {
		return "", nil, false
	}
	sep := bytes.IndexByte(pos, 0)
	if sep < MinKeyspaceBytes || sep > MaxKeyspaceBytes {
		return "", nil, false
	}
	logical := pos[sep+1:]
	if len(logical) > maxKeyBytes {
		return "", nil, false
	}
	ks := string(pos[:sep])
	if !ValidKeyspace(ks) {
		return "", nil, false
	}
	return ks, logical, true
}

// ValidPhysicalPosition reports whether pos is a canonical PhysicalPosition.
func ValidPhysicalPosition(pos []byte) bool {
	_, _, ok := SplitPhysicalPosition(pos)
	return ok
}

func validateRequest(keyspace string, message proto.Message) error {
	if !ValidKeyspace(keyspace) {
		return status(CodeInvalidArgument, "a valid Keyspace name is required")
	}
	if proto.Size(message) > MaxMessageBytes {
		return status(CodeResourceExhausted, "encoded request is larger than 4 MiB")
	}
	return nil
}

func validKey(key []byte) bool { return len(key) != 0 && len(key) <= maxKeyBytes }

func validateReadView(view []byte) error {
	if len(view) > maxReadViewBytes {
		return detail(CodeAborted, pb.ErrorReason_ERROR_REASON_READ_VIEW_CHANGED, "read view is invalid")
	}
	return nil
}

// physicalPosition encodes a logical key or a bare Keyspace prefix (<keyspace> || 0x00 || <key>).
func physicalPosition(keyspace string, key []byte) []byte {
	out := make([]byte, len(keyspace)+1+len(key))
	copy(out, keyspace)
	out[len(keyspace)] = 0
	copy(out[len(keyspace)+1:], key)
	return out
}

func keyspaceEnd(keyspace string) []byte {
	out := make([]byte, len(keyspace)+1)
	copy(out, keyspace)
	out[len(keyspace)] = 1
	return out
}

func physicalRangeBounds(keyspace string, bounds *pb.KeyRange) (start, end []byte, err error) {
	var lower, upper []byte
	if bounds != nil {
		lower, upper = bounds.Start, bounds.End
	}
	if (lower != nil && !validKey(lower)) || (upper != nil && !validKey(upper)) ||
		(lower != nil && upper != nil && bytes.Compare(lower, upper) >= 0) {
		return nil, nil, status(CodeInvalidArgument, "invalid half-open range")
	}
	start = physicalPosition(keyspace, lower)
	if upper != nil {
		end = physicalPosition(keyspace, upper)
	} else {
		end = keyspaceEnd(keyspace)
	}
	return start, end, nil
}

func contains(bounds *cluster.PhysicalKeyRange, position []byte) bool {
	return bytes.Compare(position, bounds.Start) >= 0 && (bounds.End == nil || bytes.Compare(position, bounds.End) < 0)
}

func candidateReplicas(route *cluster.ShardRoute) []*cluster.ShardReplica {
	var candidates []*cluster.ShardReplica
	for _, replica := range route.GetReplicas() {
		if replica.GetReplicaId() != 0 && !replica.GetLearner() {
			candidates = append(candidates, replica)
		}
	}
	leaderReplicaID := route.GetLeaderReplicaId()
	sort.Slice(candidates, func(i, j int) bool {
		left, right := candidates[i].ReplicaId, candidates[j].ReplicaId
		if (left == leaderReplicaID) != (right == leaderReplicaID) {
			return left == leaderReplicaID
		}
		return left < right
	})
	return candidates
}
