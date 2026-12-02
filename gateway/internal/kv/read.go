package kv

import (
	"bytes"
	"context"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/gateway/internal/routing"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func (h *Handler) Get(ctx context.Context, req *connect.Request[pb.GetRequest]) (*connect.Response[pb.GetResponse], error) {
	ctx, cancel := context.WithTimeout(ctx, callDeadline)
	defer cancel()
	input := req.Msg
	if err := validateRequest(input.GetKeyspaceId(), input); err != nil {
		return nil, err
	}
	if !validKey(input.Key) {
		return nil, status(connect.CodeInvalidArgument, "invalid logical key")
	}
	if err := validateReadView(input.ReadView); err != nil {
		return nil, err
	}
	return readReplica(ctx, h.routes, physicalPosition(input.KeyspaceId, input.Key),
		func(ctx context.Context, route *cluster.ShardRoute, client clusterv1connect.StoreKVServiceClient) (*pb.GetResponse, error) {
			reply, err := client.Get(ctx, connect.NewRequest(&cluster.GetRequest{Target: route.Target, Request: input}))
			if err != nil {
				return nil, err
			}
			return reply.Msg.GetResponse(), nil
		})
}

func (h *Handler) BatchGet(ctx context.Context, req *connect.Request[pb.BatchGetRequest]) (*connect.Response[pb.BatchGetResponse], error) {
	ctx, cancel := context.WithTimeout(ctx, callDeadline)
	defer cancel()
	input := req.Msg
	if err := validateRequest(input.GetKeyspaceId(), input); err != nil {
		return nil, err
	}
	if len(input.Keys) > maxOperations {
		return nil, status(connect.CodeResourceExhausted, "BatchGet key count exceeds 128")
	}
	if len(input.Keys) == 0 {
		return nil, status(connect.CodeInvalidArgument, "BatchGet requires one to 128 keys")
	}
	physicalKeys := make([][]byte, len(input.Keys))
	for i, key := range input.Keys {
		if !validKey(key) {
			return nil, status(connect.CodeInvalidArgument, "invalid logical key")
		}
		physicalKeys[i] = physicalPosition(input.KeyspaceId, key)
	}
	if err := validateReadView(input.ReadView); err != nil {
		return nil, err
	}
	return readReplica(ctx, h.routes, physicalKeys[0],
		func(ctx context.Context, route *cluster.ShardRoute, client clusterv1connect.StoreKVServiceClient) (*pb.BatchGetResponse, error) {
			for _, physicalKey := range physicalKeys {
				if !contains(route.Range, physicalKey) {
					return nil, detail(connect.CodeFailedPrecondition, pb.ErrorReason_ERROR_REASON_CROSS_SHARD, "BatchGet spans shards")
				}
			}
			reply, err := client.BatchGet(ctx, connect.NewRequest(&cluster.BatchGetRequest{Target: route.Target, Request: input}))
			if err != nil {
				return nil, err
			}
			result := reply.Msg.GetResponse()
			if len(result.GetResults()) != len(input.Keys) {
				return nil, status(connect.CodeInternal, "Store returned incomplete batch results")
			}
			return result, nil
		})
}

func readReplica[R any](ctx context.Context, routes routes, position []byte,
	call func(context.Context, *cluster.ShardRoute, clusterv1connect.StoreKVServiceClient) (*R, error),
) (*connect.Response[R], error) {
	lookup := routes.Lookup
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		route, err := lookup(ctx, position)
		lookup = routes.Refresh
		if err != nil {
			continue
		}
		for _, replica := range routing.CandidateReplicas(route) {
			if ctx.Err() != nil {
				return nil, unavailable(ctx)
			}
			client, err := routes.StoreKVClient(replica)
			if err != nil {
				continue
			}
			hop, cancel := context.WithTimeout(ctx, replicaDeadline)
			answer, err := call(hop, route, client)
			cancel()
			if err == nil {
				if answer == nil {
					return nil, status(connect.CodeInternal, "Store returned an empty response")
				}
				if message, ok := any(answer).(proto.Message); ok && proto.Size(message) > MaxMessageBytes {
					return nil, status(connect.CodeResourceExhausted, "response exceeds the encoded budget")
				}
				routes.ObserveLeaderHint(route, replica.ReplicaId)
				return connect.NewResponse(answer), nil
			}
			if failure := routeFailure(err); failure != nil {
				routes.ObserveRouteHint(failure.RouteHint)
				if failure.Reason != cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER {
					break
				}
			}
			if !retryableRead(err) {
				if connect.CodeOf(err) == connect.CodeFailedPrecondition && publicReason(err) == pb.ErrorReason_ERROR_REASON_UNSPECIFIED {
					break
				}
				return nil, err
			}
		}
		if err := pause(ctx, attempt); err != nil {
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
