package kv

import (
	"bytes"
	"context"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func (h *Coordinator) Get(ctx context.Context, input *pb.GetRequest) (*pb.GetResponse, error) {
	if err := validateRequest(input.GetKeyspace(), input); err != nil {
		return nil, err
	}
	if !validKey(input.Key) {
		return nil, status(CodeInvalidArgument, "invalid logical key")
	}
	if err := validateReadView(input.ReadView); err != nil {
		return nil, err
	}
	return readReplica(ctx, h.routes, physicalPosition(input.Keyspace, input.Key),
		func(ctx context.Context, route *cluster.ShardRoute, store Replica) (*pb.GetResponse, error) {
			reply, err := store.Get(ctx, &cluster.GetRequest{Target: route.Target, Request: input})
			if err != nil {
				return nil, err
			}
			return reply.GetResponse(), nil
		})
}

type singleShardBatchKey struct{}

// WithSingleShardBatch conveys the Gateway SDK's per-request transport hint.
// The caller can split a rejected chunk without learning the Store routes.
func WithSingleShardBatch(ctx context.Context) context.Context {
	return context.WithValue(ctx, singleShardBatchKey{}, true)
}

func needsBatchValidation(ctx context.Context, err error) bool {
	f := failureOf(err)
	return f != nil && f.Reason == pb.ErrorReason_ERROR_REASON_CROSS_SHARD &&
		ctx.Value(singleShardBatchKey{}) != true
}

func (h *Coordinator) BatchGet(ctx context.Context, input *pb.BatchGetRequest) (*pb.BatchGetResponse, error) {
	result, err := h.batchGetShard(ctx, input)
	if !needsBatchValidation(ctx, err) {
		return result, err
	}
	return h.consistentBatch(ctx, input)
}

// The validation point of the guard-only transaction is the linearization
// point. A second point read of every key would permit ABA on absent rows.
// Never expose provisional results when the validation transaction fails.
func (h *Coordinator) consistentBatch(ctx context.Context, input *pb.BatchGetRequest) (*pb.BatchGetResponse, error) {
	if len(input.ReadView) > 0 {
		return nil, detail(CodeAborted, pb.ErrorReason_ERROR_REASON_READ_VIEW_CHANGED, "a shard read view cannot span owners")
	}
	for attempt := 0; attempt < maxAttempts; attempt++ {
		results, err := h.BatchGetKeys(ctx, input.Keyspace, input.Keys)
		if err != nil {
			return nil, err
		}
		out := &pb.BatchGetResponse{Results: results}
		if proto.Size(out) > MaxMessageBytes {
			return nil, status(CodeResourceExhausted, "BatchGet response exceeds the encoded budget")
		}
		request := &pb.ApplyRequest{Keyspace: input.Keyspace}
		seen := make(map[string]bool, len(results))
		for i, result := range results {
			key := input.Keys[i]
			if seen[string(key)] {
				continue
			}
			seen[string(key)] = true
			check := &pb.Check{Key: key, Condition: &pb.Check_Existence{Existence: pb.Existence_EXISTENCE_ABSENT}}
			if record := result.GetRecord(); record != nil {
				if !bytes.Equal(record.Key, key) || len(record.Revision) == 0 {
					return nil, status(CodeInternal, "Store returned an uncertifiable record")
				}
				check.Condition = &pb.Check_Revision{Revision: record.Revision}
			}
			request.Checks = append(request.Checks, check)
		}
		result, err := h.Apply(ctx, request)
		if err != nil {
			return nil, err
		}
		if result.GetApplied() != nil {
			return out, nil
		}
		if result.GetConditionFailed() == nil {
			return nil, status(CodeInternal, "missing read validation result")
		}
		if err := ctx.Err(); err != nil {
			return nil, unavailable(ctx)
		}
	}
	return nil, detail(CodeAborted, pb.ErrorReason_ERROR_REASON_READ_VIEW_CHANGED, "BatchGet changed during validation")
}

func (h *Coordinator) batchGetShard(ctx context.Context, input *pb.BatchGetRequest) (*pb.BatchGetResponse, error) {
	if err := validateRequest(input.GetKeyspace(), input); err != nil {
		return nil, err
	}
	if len(input.Keys) > maxOperations {
		return nil, status(CodeResourceExhausted, "BatchGet key count exceeds 128")
	}
	if len(input.Keys) == 0 {
		return nil, status(CodeInvalidArgument, "BatchGet requires one to 128 keys")
	}
	physicalKeys := make([][]byte, len(input.Keys))
	for i, key := range input.Keys {
		if !validKey(key) {
			return nil, status(CodeInvalidArgument, "invalid logical key")
		}
		physicalKeys[i] = physicalPosition(input.Keyspace, key)
	}
	if err := validateReadView(input.ReadView); err != nil {
		return nil, err
	}
	return readReplica(ctx, h.routes, physicalKeys[0],
		func(ctx context.Context, route *cluster.ShardRoute, store Replica) (*pb.BatchGetResponse, error) {
			for _, physicalKey := range physicalKeys {
				if !contains(route.Range, physicalKey) {
					return nil, detail(CodeFailedPrecondition, pb.ErrorReason_ERROR_REASON_CROSS_SHARD, "BatchGet spans shards")
				}
			}
			reply, err := store.BatchGet(ctx, &cluster.BatchGetRequest{Target: route.Target, Request: input})
			if err != nil {
				return nil, err
			}
			result := reply.GetResponse()
			if len(result.GetResults()) != len(input.Keys) {
				return nil, status(CodeInternal, "Store returned incomplete batch results")
			}
			return result, nil
		})
}

func readReplica[R any](ctx context.Context, routes routes, position []byte,
	call func(context.Context, *cluster.ShardRoute, Replica) (*R, error),
) (*R, error) {
	var initialBudget time.Duration
	if deadline, ok := ctx.Deadline(); ok {
		initialBudget = time.Until(deadline)
	}
	lookup := routes.Lookup
	var retry bool
	var calls StoreRPCSeries
	var lastValidRoute *cluster.ShardRoute
	for attempt := 0; ctx.Err() == nil; attempt++ {
		sawTransient := false
		route, err := lookup(ctx, position)
		lookup = routes.Refresh
		if err != nil {
			if effectFreeApplyError(err) {
				return nil, err
			}
			sawTransient = true
			if lastValidRoute != nil {
				route, err = fallbackLeaderlessRoute(lastValidRoute), nil
			}
		} else if route != nil {
			lastValidRoute = route
		}
		if err == nil && route != nil {
			for _, replica := range candidateReplicas(route) {
				if ctx.Err() != nil {
					return nil, unavailable(ctx)
				}
				store, err := routes.Replica(replica)
				if err != nil {
					continue
				}
				hop, cancel := context.WithTimeout(ctx, replicaDeadline)
				answer, err := call(withWorkloadAttempt(calls.Next(hop), retry), route, store)
				cancel()
				if err == nil {
					if answer == nil {
						return nil, status(CodeInternal, "Store returned an empty response")
					}
					if message, ok := any(answer).(proto.Message); ok && proto.Size(message) > MaxMessageBytes {
						return nil, status(CodeResourceExhausted, "response exceeds the encoded budget")
					}
					routes.ObserveLeaderHint(route, replica.ReplicaId)
					return answer, nil
				}
				if failure := failureOf(err); failure != nil {
					if routing := failure.Routing; routing != nil {
						routes.ObserveRouteHint(routing.RouteHint)
						sawTransient = true
						if routing.Reason == cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER {
							continue
						}
						break
					}
					if failure.Code == CodeUnavailable || failure.Code == CodeDeadlineExceeded {
						sawTransient = true
						retry = true
						continue
					}
					if failure.Code == CodeFailedPrecondition && failure.Reason == pb.ErrorReason_ERROR_REASON_UNSPECIFIED {
						retry = true
						break
					}
				}
				return nil, err
			}
		}
		if attempt+1 >= maxAttempts && (!sawTransient || !electionRetryAllowed(ctx, initialBudget, 100*time.Millisecond)) {
			break
		}
		if err := pause(ctx, min(attempt, 2)); err != nil {
			break
		}
	}
	return nil, unavailable(ctx)
}

func pause(ctx context.Context, attempt int) error {
	timer := time.NewTimer(time.Duration(1<<attempt) * 25 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func upperBound(a, b []byte) []byte {
	if a == nil || (b != nil && bytes.Compare(a, b) > 0) {
		return b
	}
	return a
}
