package node

import (
	"bytes"
	"context"
	"sync"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"google.golang.org/protobuf/proto"
)

const (
	assignmentBatchCount = 256
	assignmentBatchBytes = 256 << 10
	assignmentReplyBytes = 8 << 20
	assignmentParallel   = 16
)

type batchItem interface {
	GetTarget() *cluster.ShardTarget
	GetTopic() *cluster.TopicPartition
	GetGroup() string
}

// InspectMany has the consistency of an independent, authoritative Inspect
// per item. A sequence of observations is not a cluster-wide snapshot.
func (n *Node) InspectMany(ctx context.Context, req *connect.Request[cluster.InspectManyRequest]) (*connect.Response[cluster.InspectManyResponse], error) {
	results, err := runAssignmentBatch(ctx, n, req.Msg.Items, proto.Size(req.Msg), func(ctx context.Context, q *cluster.InspectRequest) (*cluster.InspectResponse, error) {
		r, err := n.Inspect(ctx, connect.NewRequest(q))
		if err != nil {
			return nil, err
		}
		return r.Msg, nil
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.InspectManyResponse{Results: results}), nil
}

// ReleaseAssignments uses the original pinned tuple for each item.
// Recovery from an unconfirmed result belongs to the SDK.
func (n *Node) ReleaseAssignments(ctx context.Context, req *connect.Request[cluster.ReleaseAssignmentsRequest]) (*connect.Response[cluster.ReleaseAssignmentsResponse], error) {
	results, err := runAssignmentBatch(ctx, n, req.Msg.Items, proto.Size(req.Msg), func(ctx context.Context, q *cluster.ReleaseAssignmentRequest) (*cluster.InspectResponse, error) {
		_, err := n.ReleaseAssignment(ctx, connect.NewRequest(q))
		return nil, err
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.ReleaseAssignmentsResponse{Results: results}), nil
}

func runAssignmentBatch[T batchItem](ctx context.Context, n *Node, items []T, size int, run func(context.Context, T) (*cluster.InspectResponse, error)) ([]*cluster.AssignmentResult, error) {
	if len(items) == 0 || len(items) > assignmentBatchCount || size > assignmentBatchBytes {
		return nil, rpcError(connect.CodeInvalidArgument, "invalid assignment batch size")
	}
	type key struct {
		p subscriptionPartition
		g string
	}
	seen := make(map[key]bool, len(items))
	for _, q := range items {
		k := key{partitionOf(q.GetTopic()), q.GetGroup()}
		target := q.GetTarget()
		if seen[k] || !messaging.ValidPosition(q.GetTopic(), q.GetGroup()) || target.GetShardId() <= catalogGroupID || target.GetRangeEpoch() == 0 || target.GetMembershipVersion() == 0 || len(target.GetClusterIncarnation()) == 0 {
			return nil, rpcError(connect.CodeInvalidArgument, "invalid or duplicate assignment")
		}
		if r, ok := any(q).(*cluster.ReleaseAssignmentRequest); ok && (r.Epoch == 0 || !messaging.ValidName(r.Consumer)) {
			return nil, rpcError(connect.CodeInvalidArgument, "release requires a Consumer and epoch")
		}
		seen[k] = true
	}
	out := make([]*cluster.AssignmentResult, len(items))
	// Limit both concurrent work and retained replies. Each item has a
	// reserved status slot even if a dead letter exhausts the byte budget.
	var mu sync.Mutex
	remaining := assignmentReplyBytes - 16*len(items)
	jobs := make(chan int)
	var workers sync.WaitGroup
	for range min(len(items), assignmentParallel) {
		workers.Go(func() {
			for i := range jobs {
				q := items[i]
				r := &cluster.AssignmentResult{}
				out[i] = r
				if ctx.Err() != nil {
					r.Code = uint32(connect.CodeOf(ctx.Err()))
					continue
				}
				r.Attempted = true
				if !bytes.Equal(q.GetTarget().ClusterIncarnation, n.cfg.Incarnation) {
					r.Code = uint32(connect.CodeAborted)
					continue
				}
				state, err := run(ctx, q)
				if err != nil {
					code := connect.CodeOf(err)
					if code == connect.CodeFailedPrecondition {
						code = connect.CodeUnavailable
					}
					r.Code = uint32(code)
					continue
				}
				if state != nil {
					cost := proto.Size(state) + 8
					mu.Lock()
					if cost <= remaining {
						remaining -= cost
						r.State = state
					} else {
						r.Code = uint32(connect.CodeResourceExhausted)
					}
					mu.Unlock()
				}
				r.Confirmed = r.Code == 0
			}
		})
	}
	for i := range items {
		jobs <- i
	}
	close(jobs)
	workers.Wait()
	return out, nil
}
