package sdk

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	messaging "github.com/anaregdesign/hitch/pb/hitch/messaging/v1"
	"github.com/anaregdesign/hitch/sdk/internal/routing"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// AssignmentResult occupies the original request index. Only Confirmed
// with Err == nil establishes successful completion. After an unconfirmed
// release, inspect again before attempting the original pin.
type AssignmentResult struct {
	State                *ClusterInspectResponse
	Err                  error
	Attempted, Confirmed bool
}

const (
	assignmentChunkItems = 256
	assignmentChunkBytes = 256 << 10
	assignmentParallel   = 4
)

func fitsAssignmentChunk(count, size, extra int) bool {
	return count < assignmentChunkItems && extra <= assignmentChunkBytes-size
}

// InspectMany inspects positions independently. No cross-shard snapshot is implied.
func (c *Client) InspectMany(ctx context.Context, positions []AssignmentPosition) ([]AssignmentResult, error) {
	return c.assignmentCall(ctx, positions, false)
}

// ReleaseAssignments conditionally returns each pinned lease. Quiesce all
// readers first. A stale lease cannot authorize release of a new assignment.
func (c *Client) ReleaseAssignments(ctx context.Context, positions []AssignmentPosition) ([]AssignmentResult, error) {
	return c.assignmentCall(ctx, positions, true)
}

func (c *Client) assignmentCall(ctx context.Context, p []AssignmentPosition, release bool) ([]AssignmentResult, error) {
	if c == nil || c.backend == nil || len(p) == 0 {
		return nil, invalidRequest("a client and assignment positions are required")
	}
	ctx, cancel := context.WithTimeout(ctx, c.operationTimeout)
	defer cancel()
	type identity struct {
		keyspace, topic, group string
		partition              uint32
	}
	seen := make(map[identity]struct{}, len(p))
	indexes := make([]int, len(p))
	for i, a := range p {
		s := a.Subscription
		id := identity{a.Keyspace, s.TopicID, s.Group, s.Partition}
		_, dupe := seen[id]
		if dupe || !ValidKeyspace(a.Keyspace) || !ValidKeyspace(s.TopicID) || !ValidKeyspace(s.Group) || len(s.ClusterIncarnation) > 64 ||
			release && (!ValidKeyspace(s.Consumer) || len(s.ClusterIncarnation) == 0 || s.ExpectedAssignmentEpoch == nil || *s.ExpectedAssignmentEpoch == 0) {
			return nil, invalidRequest("invalid or duplicate assignment position")
		}
		seen[id] = struct{}{}
		indexes[i] = i
	}
	planner, ok := c.backend.(assignmentPlanner)
	if !ok {
		return nil, invalidRequest("assignment batches unavailable")
	}
	return assignmentDispatch(ctx, planner, p, indexes, release), nil
}

func assignmentTopic(p AssignmentPosition) *ClusterTopicPartition {
	return (&Keyspace{name: p.Keyspace}).topic(p.Subscription)
}

type assignmentPlanner interface {
	assignmentPlan(context.Context, []AssignmentPosition, []int, []AssignmentResult, bool, bool) []assignmentChunk
}

type assignmentChunk struct {
	indices []int
	request proto.Message
	client  *routing.MessageClient
	gateway *gatewayBackend
}

func assignmentDispatch(ctx context.Context, b assignmentPlanner, p []AssignmentPosition, indices []int, release bool) []AssignmentResult {
	out := make([]AssignmentResult, len(p))
	run := func(ids []int, results []AssignmentResult, write, refresh bool) {
		if len(ids) == 0 {
			return
		}
		if err := ctx.Err(); err != nil {
			for _, i := range ids {
				results[i].Err = normalizeError(err)
			}
			return
		}
		chunks := b.assignmentPlan(ctx, p, ids, results, write, refresh)
		var wg sync.WaitGroup
		for lane := range min(assignmentParallel, len(chunks)) {
			wg.Go(func() {
				for j := lane; j < len(chunks); j += assignmentParallel {
					chunk := chunks[j]
					if err := ctx.Err(); err != nil {
						for _, i := range chunk.indices {
							results[i].Err = normalizeError(err)
						}
						continue
					}
					replies, err := chunk.call(ctx)
					if err == nil && len(replies) != len(chunk.indices) {
						err = badAssignmentResult()
					}
					for k, i := range chunk.indices {
						if err != nil {
							results[i] = AssignmentResult{Attempted: true, Err: normalizeError(err)}
							continue
						}
						results[i] = assignmentReply(p[i], replies[k], write)
					}
				}
			})
		}
		wg.Wait()
	}
	run(indices, out, release, false)
	// The Gateway server already delegates through Direct. Do not issue a
	// second release from a remote client on a lost Gateway response.
	if _, gateway := b.(*gatewayBackend); gateway || ctx.Err() != nil {
		return out
	}
	var retry []int
	for _, i := range indices {
		if errors.Is(out[i].Err, ErrUnavailable) {
			retry = append(retry, i)
		}
	}
	if len(retry) == 0 {
		return out
	}
	if !release {
		run(retry, out, false, true)
		return out
	}

	observed := make([]AssignmentResult, len(p))
	run(retry, observed, false, true)
	candidates := retry[:0]
	for _, i := range retry {
		if observed[i].Confirmed && retryAssignment(p[i].Subscription, observed[i].State, out[i].Err, time.Now().UnixMilli()) {
			candidates = append(candidates, i)
		}
	}
	if len(candidates) != 0 && ctx.Err() == nil {
		run(candidates, observed, true, true)
		for _, i := range candidates {
			if observed[i].Confirmed || !out[i].Attempted {
				out[i] = observed[i]
			}
		}
	}
	return out
}

func retryAssignment(s Subscription, o *ClusterInspectResponse, err error, now int64) bool {
	return errors.Is(err, ErrUnavailable) && o.GetExists() && o.LeaseUntilMillis > now && s.ExpectedAssignmentEpoch != nil &&
		*s.ExpectedAssignmentEpoch == o.Epoch && s.Consumer == o.Owner && s.Generation == o.Generation &&
		bytes.Equal(s.ClusterIncarnation, o.Incarnation) && (s.RoutingRevision == 0 || s.RoutingRevision == o.RoutingRevision)
}

func badAssignmentResult() error {
	return connect.NewError(connect.CodeDataLoss, errors.New("incomplete assignment result"))
}

func assignmentReply(p AssignmentPosition, r *cluster.AssignmentResult, release bool) AssignmentResult {
	if r != nil && r.Code > 0 && r.Code <= uint32(connect.CodeUnauthenticated) && !r.Confirmed && r.State == nil {
		return AssignmentResult{Attempted: r.Attempted, Err: normalizeError(connect.NewError(connect.Code(r.Code), errors.New("assignment operation failed")))}
	}
	s := p.Subscription
	if r == nil || r.Code != 0 || !r.Attempted || !r.Confirmed || release != (r.State == nil) ||
		!release && (len(r.State.Incarnation) == 0 || len(r.State.Incarnation) > 64 ||
			len(s.ClusterIncarnation) > 0 && !bytes.Equal(r.State.Incarnation, s.ClusterIncarnation) ||
			s.RoutingRevision != 0 && s.RoutingRevision != r.State.RoutingRevision) {
		return AssignmentResult{Attempted: true, Err: normalizeError(badAssignmentResult())}
	}
	return AssignmentResult{State: r.State, Attempted: true, Confirmed: true}
}

// Account for the tag and length of each embedded item, even at varint boundaries.
func assignmentChunks[T, P proto.Message](ids []int, makeItem func(int) T, pack func([]T) P, client *routing.MessageClient, gateway *gatewayBackend, results []AssignmentResult) []assignmentChunk {
	var chunks []assignmentChunk
	var items []T
	var indices []int
	size := 0
	flush := func() {
		if len(items) != 0 {
			chunks = append(chunks, assignmentChunk{indices, pack(items), client, gateway})
		}
		items = nil
		indices = nil
		size = 0
	}
	for _, i := range ids {
		item := makeItem(i)
		n := protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(item))
		if !fitsAssignmentChunk(len(items), size, n) {
			flush()
		}
		if !fitsAssignmentChunk(0, 0, n) {
			results[i].Err = invalidRequest("assignment item exceeds wire budget")
			continue
		}
		items = append(items, item)
		indices = append(indices, i)
		size += n
	}
	flush()
	return chunks
}

func (c assignmentChunk) call(ctx context.Context) ([]*cluster.AssignmentResult, error) {
	switch q := c.request.(type) {
	case *cluster.InspectManyRequest:
		r, err := c.client.InspectMany(ctx, connect.NewRequest(q))
		if err != nil {
			return nil, err
		}
		return r.Msg.Results, nil
	case *cluster.ReleaseAssignmentsRequest:
		r, err := c.client.ReleaseAssignments(ctx, connect.NewRequest(q))
		if err != nil {
			return nil, err
		}
		return r.Msg.Results, nil
	case *messaging.InspectManyRequest:
		r, err := c.gateway.assignmentBatches.InspectMany(ctx, connect.NewRequest(q))
		if err != nil {
			return nil, err
		}
		return r.Msg.Results, nil
	case *messaging.ReleaseAssignmentsRequest:
		r, err := c.gateway.assignmentBatches.ReleaseAssignments(ctx, connect.NewRequest(q))
		if err != nil {
			return nil, err
		}
		return r.Msg.Results, nil
	}
	return nil, badAssignmentResult()
}
