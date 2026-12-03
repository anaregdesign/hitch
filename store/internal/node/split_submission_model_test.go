package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

var (
	errSplitSubmissionPending    = errors.New("a recorded split submission is unresolved")
	errSplitSubmissionDisabled   = errors.New("new automatic split submissions are disabled")
	errSplitSubmissionUnverified = errors.New("the recorded split lacks a fresh safety check")
)

var splitIntentKey = []byte{1}

// splitSubmissionJournal is an unwired private controller journal. The
// Catalog, not the journal, must supply authoritative admission and outcomes.
type splitSubmissionJournal struct {
	mu sync.Mutex
	db *tarp.DB
}

// This private contract returns terminal outcomes without mutable diagnostics.
type splitSubmissionAuthority interface {
	splitStatus(context.Context, *cluster.TopologyChangeId) (*cluster.TopologyChange, error)
	submitSplit(context.Context, *cluster.SubmitTopologyChangeRequest) (*cluster.TopologyChange, error)
}

func (j *splitSubmissionJournal) stage(target *cluster.ShardTarget, boundary []byte) (*cluster.SubmitTopologyChangeRequest, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, err := j.db.Get(splitIntentKey); err == nil {
		return nil, errSplitSubmissionPending
	} else if !errors.Is(err, tarp.ErrNotFound) {
		return nil, err
	}
	id := make([]byte, 16)
	if _, err := rand.Read(id); err != nil {
		return nil, fmt.Errorf("generate split request ID: %w", err)
	}
	request := &cluster.SubmitTopologyChangeRequest{
		Id: &cluster.TopologyChangeId{
			ClusterIncarnation: bytes.Clone(target.GetClusterIncarnation()), RequestId: id,
		},
		Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{
			Target: proto.CloneOf(target), PhysicalSplitKey: bytes.Clone(boundary),
		}},
	}
	if !validRecordedSplit(request) {
		return nil, catalog.ErrInvalid
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(request)
	if err != nil {
		return nil, err
	}
	if err := j.db.Put(splitIntentKey, raw); err != nil {
		return nil, err
	}
	return request, nil
}

func validRecordedSplit(request *cluster.SubmitTopologyChangeRequest) bool {
	split := request.GetSplitShard()
	return validSplitProbeTarget(split.GetTarget()) &&
		mvcc.InteriorSplitBoundary(&cluster.PhysicalKeyRange{}, split.GetPhysicalSplitKey()) &&
		len(request.GetId().GetRequestId()) == 16 &&
		bytes.Equal(request.GetId().GetClusterIncarnation(), split.GetTarget().GetClusterIncarnation())
}

// resume makes at most one network submission. Status is consulted even
// when disabled. NotFound must be authoritative; an ambiguous error is not
// permission to submit, replace the intent, or choose a fresh request ID.
func (j *splitSubmissionJournal) resume(ctx context.Context, authority splitSubmissionAuthority, enabled func() bool,
	recheck func(context.Context, *cluster.SubmitTopologyChangeRequest) error,
) (*cluster.TopologyChange, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	raw, err := j.db.GetContext(ctx, splitIntentKey)
	if err != nil {
		return nil, err
	}
	request := new(cluster.SubmitTopologyChangeRequest)
	if err := proto.Unmarshal(raw, request); err != nil {
		return nil, fmt.Errorf("decode recorded split submission: %w", err)
	}
	if !validRecordedSplit(request) {
		return nil, catalog.ErrInvalid
	}
	status, err := authority.splitStatus(ctx, request.Id)
	if !errors.Is(err, catalog.ErrNotFound) {
		return j.observeStatus(request.Id, status, err)
	}
	if enabled == nil || !enabled() {
		return nil, errSplitSubmissionDisabled
	}
	if recheck == nil {
		return nil, errSplitSubmissionUnverified
	}
	if err := recheck(ctx, proto.CloneOf(request)); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !enabled() {
		return nil, errSplitSubmissionDisabled
	}
	status, err = authority.submitSplit(ctx, request)
	return j.observeStatus(request.Id, status, err)
}

func (j *splitSubmissionJournal) observeStatus(id *cluster.TopologyChangeId, status *cluster.TopologyChange, err error) (*cluster.TopologyChange, error) {
	if err != nil {
		return nil, err
	}
	if !proto.Equal(id, status.GetId()) {
		return nil, errors.New("Catalog returned a different split identity")
	}
	switch status.State {
	case cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_IN_PROGRESS:
	case cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED, cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_FAILED:
		// Only a Catalog terminal outcome clears the local pending slot.
		// The Catalog keeps its request and exact outcome independently.
		if err := j.db.Delete(splitIntentKey); err != nil {
			return nil, err
		}
	default:
		return nil, errors.New("Catalog returned no valid split status")
	}
	return status, nil
}
