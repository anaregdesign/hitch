package routing

import (
	"context"
	"errors"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
)

func (r *Router) Replica(replica *cluster.ShardReplica) (kv.Replica, error) {
	key, err := parseStoreEndpoint(replica.GetStore())
	if err != nil {
		return nil, err
	}
	client, err := r.getStoreClients(key)
	if err != nil {
		return nil, err
	}
	return client, nil
}

func (s storeClients) Get(ctx context.Context, req *cluster.GetRequest) (*cluster.GetResponse, error) {
	return callReplica(ctx, s.storeKV.Get, req)
}

func (s storeClients) BatchGet(ctx context.Context, req *cluster.BatchGetRequest) (*cluster.BatchGetResponse, error) {
	return callReplica(ctx, s.storeKV.BatchGet, req)
}

func (s storeClients) Scan(ctx context.Context, req *cluster.ScanRequest) (*cluster.ScanResponse, error) {
	return callReplica(ctx, s.storeKV.Scan, req)
}

func (s storeClients) GetRaw(ctx context.Context, req *cluster.GetRequest) (*kv.RawBuffer, error) {
	return callReplicaRaw(ctx, s.rawGet, req)
}

func (s storeClients) BatchGetRaw(ctx context.Context, req *cluster.BatchGetRequest) (*kv.RawBuffer, error) {
	return callReplicaRaw(ctx, s.rawBatchGet, req)
}

func (s storeClients) ScanRaw(ctx context.Context, req *cluster.ScanRequest) (*kv.RawBuffer, error) {
	return callReplicaRaw(ctx, s.rawScan, req)
}

func (s storeClients) Apply(ctx context.Context, req *cluster.ApplyRequest) (*cluster.ApplyResponse, error) {
	return callReplica(ctx, s.storeKV.Apply, req)
}

func (s storeClients) Prewrite(ctx context.Context, req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
	return callReplica(ctx, s.transactions.Prewrite, req)
}

func (s storeClients) FinishPrimary(ctx context.Context, req *cluster.FinishPrimaryRequest) (*cluster.FinishPrimaryResponse, error) {
	return callReplica(ctx, s.transactions.FinishPrimary, req)
}

func (s storeClients) GetPrimaryStatus(ctx context.Context, req *cluster.GetPrimaryStatusRequest) (*cluster.GetPrimaryStatusResponse, error) {
	return callReplica(ctx, s.transactions.GetPrimaryStatus, req)
}

func (s storeClients) ResolveLocks(ctx context.Context, req *cluster.ResolveLocksRequest) (*cluster.ResolveLocksResponse, error) {
	return callReplica(ctx, s.transactions.ResolveLocks, req)
}

func callReplica[Req, Resp any](ctx context.Context,
	call func(context.Context, *connect.Request[Req]) (*connect.Response[Resp], error), req *Req,
) (*Resp, error) {
	request := connect.NewRequest(req)
	if retry, ok := kv.WorkloadAttempt(ctx); ok {
		attempt := "first"
		if retry {
			attempt = "retry"
		}
		request.Header().Set("Hitch-Workload-Attempt", attempt)
	}
	reply, err := call(ctx, request)
	if err != nil {
		return nil, storeFailure(err)
	}
	return reply.Msg, nil
}

func callReplicaRaw[Req any](ctx context.Context,
	client *connect.Client[Req, kv.RawBufferSlot], req *Req,
) (*kv.RawBuffer, error) {
	request := connect.NewRequest(req)
	if retry, ok := kv.WorkloadAttempt(ctx); ok {
		attempt := "first"
		if retry {
			attempt = "retry"
		}
		request.Header().Set("Hitch-Workload-Attempt", attempt)
	}
	reply, err := client.CallUnary(ctx, request)
	if err != nil {
		return nil, storeFailure(err)
	}
	if reply.Msg.Buf == nil {
		return kv.AcquireRawBuffer(0), nil
	}
	return reply.Msg.Buf, nil
}

func storeFailure(err error) error {
	var wire *connect.Error
	if !errors.As(err, &wire) {
		return err
	}
	failure := &kv.Failure{
		Code: storeCode(wire.Code()), StoreReplied: connect.IsWireError(err), Cause: err,
	}
	foundReason := false
	for _, detail := range wire.Details() {
		message, err := detail.Value()
		if err != nil {
			continue
		}
		switch message := message.(type) {
		case *pb.ErrorDetail:
			if !foundReason {
				failure.Reason = message.Reason
				foundReason = true
			}
		case *cluster.RoutingFailure:
			if failure.Routing == nil {
				failure.Routing = message
			}
		}
		if foundReason && failure.Routing != nil {
			break
		}
	}
	return failure
}

func storeCode(code connect.Code) kv.Code {
	switch code {
	case connect.CodePermissionDenied:
		return kv.CodePermissionDenied
	case connect.CodeInvalidArgument:
		return kv.CodeInvalidArgument
	case connect.CodeResourceExhausted:
		return kv.CodeResourceExhausted
	case connect.CodeAborted:
		return kv.CodeAborted
	case connect.CodeFailedPrecondition:
		return kv.CodeFailedPrecondition
	case connect.CodeInternal:
		return kv.CodeInternal
	case connect.CodeUnavailable:
		return kv.CodeUnavailable
	case connect.CodeDeadlineExceeded:
		return kv.CodeDeadlineExceeded
	case connect.CodeCanceled:
		return kv.CodeCanceled
	default:
		return kv.CodeUnknown
	}
}
