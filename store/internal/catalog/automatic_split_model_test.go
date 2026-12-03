package catalog

import (
	"bytes"
	"errors"
	"maps"
	"slices"
	"strings"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

var (
	errAutomaticSplitsDisabled  = errors.New("automatic splits are disabled")
	errAutomaticSplitUnverified = errors.New("automatic split conditions have not been verified")
	errAutomaticSplitBackoff    = errors.New("automatic split deferred after rejection on this target generation")
	errAutomaticSplitBudget     = errors.New("automatic split admission budget exhausted")
	errAutomaticSplitDetail     = errors.New("split status detail exceeds the modeled Catalog row bound")
)

// A future apply path must enforce this byte limit for mutable diagnostics.
const maxAutomaticSplitDetailBytes = 256

var automaticSplitDetailReserve = strings.Repeat("x", maxAutomaticSplitDetailBytes)

type automaticSplitBudget struct {
	maxOperations     int
	maxOperationBytes uint64
	maxShards         int
	maxActive         int
	maxActivePerStore int
}

func (b automaticSplitBudget) valid() bool {
	return min(b.maxOperations, b.maxShards, b.maxActive, b.maxActivePerStore) > 0 &&
		b.maxOperationBytes > 0 && b.maxOperationBytes < MaxSnapshotBytes
}

// planAutomaticSplit is an unwired Catalog admission model. If qualified, its
// caller must apply the policy and commit the returned topology atomically in
// the Catalog Raft state machine, never in an RPC handler's precheck.
func (t *topology) planAutomaticSplit(request *cluster.SubmitTopologyChangeRequest, budget automaticSplitBudget,
	enabled, rechecked bool,
) (*topology, *cluster.TopologyChange, error) {
	split := request.GetSplitShard()
	if split == nil || proto.Size(request) >= maxTopologyCommand {
		return nil, nil, ErrInvalid
	}
	key, err := t.changeKey(request.GetId())
	if err != nil {
		return nil, nil, err
	}
	if previous := t.operations[key]; previous != nil {
		if !proto.Equal(previous.intent, request) {
			return nil, nil, ErrAlreadyExists
		}
		result := proto.CloneOf(previous.status)
		if result.State == succeeded {
			// The persisted ID and state record publication. Detail only
			// describes remaining bootstrap work; the live status retains it.
			result.Detail = ""
		}
		return t, result, nil
	}
	switch {
	case !enabled:
		return nil, nil, errAutomaticSplitsDisabled
	case !rechecked:
		return nil, nil, errAutomaticSplitUnverified
	case !budget.valid():
		return nil, nil, ErrInvalid
	}
	route, err := t.checkedRoute(split.GetTarget())
	if err != nil {
		return nil, nil, err
	}
	if len(t.operations) >= budget.maxOperations {
		return nil, nil, errAutomaticSplitBudget
	}

	var active, publishing int
	byStore := make(map[uint64]int, len(route.Replicas))
	// With both maintenance and rejection history present, replicated
	// admission must choose the same first reason on every voter.
	ids := slices.SortedFunc(maps.Keys(t.operations), func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) })
	for _, id := range ids {
		op := t.operations[id]
		if op.intent.GetSplitShard() == nil {
			if op.step != nil {
				for _, replica := range route.Replicas {
					if op.assigned(replica.GetStore().GetStoreId()) {
						return nil, nil, ErrBusy
					}
				}
			}
			continue
		}
		if op.status.State == failed {
			if proto.Equal(op.intent.GetSplitShard().GetTarget(), route.Target) {
				// Fail closed for this generation; failed records and their
				// exact replies remain durable. A timer does not erase the hold.
				return nil, nil, errAutomaticSplitBackoff
			}
			continue
		}
		if op.status.State == inProgress {
			publishing++
		} else if !op.outstanding() {
			continue
		}
		active++
		for _, replica := range op.step.GetSource().GetReplicas() {
			byStore[replica.GetStore().GetStoreId()]++
		}
	}
	if active >= budget.maxActive || len(t.routes)+publishing >= budget.maxShards {
		return nil, nil, errAutomaticSplitBudget
	}
	for _, replica := range route.Replicas {
		if byStore[replica.GetStore().GetStoreId()] >= budget.maxActivePerStore {
			return nil, nil, errAutomaticSplitBudget
		}
	}

	next := t.edit()
	response, err := next.submit(proto.CloneOf(request))
	if err != nil {
		return nil, nil, err
	}
	available := budget.maxOperationBytes
	for _, id := range append(ids, key) {
		charge, err := automaticSplitRowBytes(next.operations[id])
		if err != nil {
			return nil, nil, err
		}
		if charge > available {
			return nil, nil, errAutomaticSplitBudget
		}
		available -= charge
	}
	return next, proto.CloneOf(response.Operation), nil
}

// Charge all retained operations. For splits, reserve bounded diagnostics and
// the complete voter list, including when a published child still has work.
// A different row layout or a separate immutable outcome needs its own charge.
func automaticSplitRowBytes(op *operation) (uint64, error) {
	charged := *op
	candidates := []*operation{&charged}
	if op.intent.GetSplitShard() != nil {
		if len(op.status.Detail) > maxAutomaticSplitDetailBytes {
			return 0, errAutomaticSplitDetail
		}
		charged.status = proto.CloneOf(op.status)
		charged.status.Detail = automaticSplitDetailReserve
		if op.status.State == inProgress || op.outstanding() {
			completed := charged
			completed.step = proto.CloneOf(op.step)
			completed.step.Id.Kind = bootstrapChild
			completed.completed = nil
			for _, voter := range completed.step.GetChild().GetReplicas() {
				completed.completed = append(completed.completed, voter.GetStore().GetStoreId())
			}
			candidates = append(candidates, &completed)
		}
	}
	var largest uint64
	for _, candidate := range candidates {
		raw, err := marshalOperation(candidate)
		if err != nil {
			return 0, err
		}
		// Two length prefixes, family prefix and the exact 16-byte request ID.
		largest = max(largest, uint64(8+2+16+len(raw)))
	}
	return largest, nil
}
