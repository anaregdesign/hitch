package kv

import (
	"context"
	"encoding/binary"
	"time"

	"github.com/anaregdesign/hitch/pb/contract"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func (h *Coordinator) PrepareApply(ctx context.Context, in *pb.ApplyRequest) (*pb.ApplyRequest, error) {
	if err := validateRequest(in.GetKeyspace(), in); err != nil {
		return nil, err
	}
	if len(in.OperationId) != 0 {
		return nil, status(CodeInvalidArgument, "operation is already prepared")
	}
	keys, err := applyKeys(in)
	if err != nil {
		return nil, err
	}
	route, err := h.resolvePartitionRoute(ctx, physicalPosition(in.Keyspace, keys[0]), false)
	if err != nil {
		return nil, err
	}
	var start uint64
	if !contains(route.Range, physicalPosition(in.Keyspace, keys[len(keys)-1])) {
		ref, primary, err := h.beginTwoPhase(ctx, in.Keyspace, keys[0])
		if err != nil {
			return nil, err
		}
		start, route = ref.StartTs, primary
	}
	out := proto.CloneOf(in)
	out.OperationId, err = contract.NewOperationID(in, h.coordinatorID, route.Target.ClusterIncarnation, uint64(time.Now().UnixMilli()), start)
	if err != nil {
		return nil, status(CodeInternal, "create operation ID")
	}
	if err = validateRequest(in.Keyspace, out); err != nil {
		return nil, err
	}
	return out, nil
}

func (h *Coordinator) operationRef(in *pb.ApplyRequest, primary, incarnation []byte) (*cluster.TxnRef, error) {
	id := in.OperationId
	if len(id) == 0 {
		var err error
		id, err = contract.NewOperationID(in, h.coordinatorID, incarnation, uint64(time.Now().UnixMilli()), 0)
		if err != nil {
			return nil, status(CodeInternal, "create operation ID")
		}
	} else if !contract.CheckOperationID(in, h.coordinatorID, incarnation, id) {
		return nil, status(CodeInvalidArgument, "operation ID does not match caller, incarnation or request")
	}
	ref := &cluster.TxnRef{Keyspace: in.Keyspace, CoordinatorId: h.coordinatorID, ClusterIncarnation: incarnation, PrimaryKey: primary, OperationId: id, StartTs: binary.BigEndian.Uint64(id[8:])}
	if ref.StartTs == 0 {
		ref.AttemptId = id[32:48]
	}
	return ref, nil
}

// LookupApply only reads the primary. Lack of evidence never certifies abort.
func (h *Coordinator) LookupApply(ctx context.Context, in *pb.ApplyRequest) (*pb.ApplyResponse, error) {
	if err := validateRequest(in.GetKeyspace(), in); err != nil {
		return nil, err
	}
	if len(in.OperationId) == 0 {
		return nil, status(CodeInvalidArgument, "missing operation ID")
	}
	keys, err := applyKeys(in)
	if err != nil {
		return nil, err
	}
	route, err := h.resolvePartitionRoute(ctx, physicalPosition(in.Keyspace, keys[0]), false)
	if err != nil {
		return nil, err
	}
	ref, err := h.operationRef(in, keys[0], route.Target.ClusterIncarnation)
	if err != nil {
		return nil, err
	}
	answer := h.primaryStatus(ctx, ref)
	if ref.StartTs != 0 && terminalPrimaryDecision(answer) {
		return twoPhaseResult(in, ref, answer, nil, nil)
	}
	if result := answer.GetOnePhaseResult(); validApplyResult(result, len(in.Checks)) {
		return result, nil
	}
	if answer.GetRolledBack() != nil {
		return nil, detail(CodeAborted, pb.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT, "operation was rolled back")
	}
	if answer.GetUnknown().GetExpired() {
		return nil, detail(CodeFailedPrecondition, pb.ErrorReason_ERROR_REASON_OPERATION_EXPIRED, "operation ID expired; outcome unavailable")
	}
	return nil, detail(CodeUnavailable, pb.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT, "operation has no certified result")
}
