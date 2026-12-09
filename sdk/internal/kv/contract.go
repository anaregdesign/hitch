package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"sort"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

const (
	MaxMessageBytes  = 4 << 20
	maxKeyBytes      = 16 << 10
	maxValueBytes    = 512 << 10
	maxOperations    = 128
	maxReadViewBytes = 512
	maxAttempts      = 4
	replicaDeadline  = time.Second
)

type routes interface {
	Lookup(context.Context, []byte) (*cluster.ShardRoute, error)
	Refresh(context.Context, []byte) (*cluster.ShardRoute, error)
	AllocateTimestamp(context.Context, []byte) (uint64, error)
	Replica(*cluster.ShardReplica) (Replica, error)
	ObserveLeaderHint(*cluster.ShardRoute, uint64)
	ObserveRouteHint(*cluster.ShardRoute)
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
	parallelSecondaryPrewriteLimit int
	cachedPrimaryFinishRoute       bool
	recentConflicts                recentConflictTracker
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

func New(router routes, coordinatorID string) *Coordinator {
	coordinator := &Coordinator{routes: router, coordinatorID: coordinatorID, defaultTwoPhase: true}
	coordinator.applyTwoPhase = coordinator.coordinateTwoPhaseApply
	return coordinator
}

func validateRequest(id uint32, message proto.Message) error {
	if id == 0 {
		return status(CodeInvalidArgument, "a nonzero Keyspace ID is required")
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

// physicalPosition encodes a logical key or a bare Keyspace prefix.
func physicalPosition(id uint32, key []byte) []byte {
	return append(binary.BigEndian.AppendUint32(make([]byte, 0, 4+len(key)), id), key...)
}

func physicalRangeBounds(id uint32, bounds *pb.KeyRange) (start, end []byte, err error) {
	var lower, upper []byte
	if bounds != nil {
		lower, upper = bounds.Start, bounds.End
	}
	if (lower != nil && !validKey(lower)) || (upper != nil && !validKey(upper)) ||
		(lower != nil && upper != nil && bytes.Compare(lower, upper) >= 0) {
		return nil, nil, status(CodeInvalidArgument, "invalid half-open range")
	}
	start = physicalPosition(id, lower)
	if upper != nil {
		end = physicalPosition(id, upper)
	} else if id != math.MaxUint32 {
		end = physicalPosition(id+1, nil)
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
