package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/gateway/internal/routing"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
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
	callDeadline     = 10 * time.Second
	replicaDeadline  = time.Second
)

type routes interface {
	Lookup(context.Context, []byte) (*cluster.ShardRoute, error)
	Refresh(context.Context, []byte) (*cluster.ShardRoute, error)
	AllocateTimestamp(context.Context, []byte) (uint64, error)
	AllocateOnePhaseTimestamps(context.Context, []byte) (start, commit uint64, err error)
	StoreKVClient(*cluster.ShardReplica) (clusterv1connect.StoreKVServiceClient, error)
	TransactionClient(*cluster.ShardReplica) (clusterv1connect.TransactionServiceClient, error)
	ObserveLeaderHint(*cluster.ShardRoute, uint64)
	ObserveRouteHint(*cluster.ShardRoute)
}

// twoPhaseApply coordinates two-phase commit for a public Apply request.
type twoPhaseApply func(context.Context, *pb.ApplyRequest) (*pb.ApplyResponse, error)

type Handler struct {
	routes        routes
	coordinatorID string
	applyTwoPhase twoPhaseApply
	observeApply  func(string, time.Duration, *pb.ApplyResponse, error)
	observePhase  func(string, time.Duration, string, error)
}

func (h *Handler) SetApplyObserver(observe func(string, time.Duration, *pb.ApplyResponse, error)) {
	h.observeApply = observe
}

// SetPhaseObserver configures transaction timing before the handler serves requests.
func (h *Handler) SetPhaseObserver(observe func(phase string, duration time.Duration, outcome string, err error)) {
	h.observePhase = observe
}

func New(router *routing.Router, coordinatorID string) *Handler {
	handler := &Handler{routes: router, coordinatorID: coordinatorID}
	handler.applyTwoPhase = handler.coordinateTwoPhaseApply
	return handler
}

func status(code connect.Code, message string) error {
	return connect.NewError(code, errors.New(message))
}

func detail(code connect.Code, reason pb.ErrorReason, message string) error {
	response := connect.NewError(code, errors.New(message))
	if details, err := connect.NewErrorDetail(&pb.ErrorDetail{Reason: reason}); err == nil {
		response.AddDetail(details)
	}
	return response
}

func validateRequest(id uint32, message proto.Message) error {
	if id == 0 {
		return status(connect.CodeInvalidArgument, "a nonzero Keyspace ID is required")
	}
	if proto.Size(message) > MaxMessageBytes {
		return status(connect.CodeResourceExhausted, "encoded request is larger than 4 MiB")
	}
	return nil
}

func validKey(key []byte) bool { return len(key) != 0 && len(key) <= maxKeyBytes }

func validateReadView(view []byte) error {
	if len(view) > maxReadViewBytes {
		return detail(connect.CodeAborted, pb.ErrorReason_ERROR_REASON_READ_VIEW_CHANGED, "read view is invalid")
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
		return nil, nil, status(connect.CodeInvalidArgument, "invalid half-open range")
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

func routeFailure(err error) *cluster.RoutingFailure {
	var envelope *connect.Error
	if !errors.As(err, &envelope) {
		return nil
	}
	for _, detail := range envelope.Details() {
		message, err := detail.Value()
		if err != nil {
			continue
		}
		if failure, ok := message.(*cluster.RoutingFailure); ok {
			return failure
		}
	}
	return nil
}

func publicReason(err error) pb.ErrorReason {
	var envelope *connect.Error
	if !errors.As(err, &envelope) {
		return pb.ErrorReason_ERROR_REASON_UNSPECIFIED
	}
	for _, detail := range envelope.Details() {
		message, err := detail.Value()
		if err != nil {
			continue
		}
		if public, ok := message.(*pb.ErrorDetail); ok {
			return public.Reason
		}
	}
	return pb.ErrorReason_ERROR_REASON_UNSPECIFIED
}

func retryableRead(err error) bool {
	return routeFailure(err) != nil || connect.CodeOf(err) == connect.CodeUnavailable ||
		connect.CodeOf(err) == connect.CodeDeadlineExceeded
}

func unavailable(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return connect.NewError(connect.CodeDeadlineExceeded, err)
		}
		return connect.NewError(connect.CodeCanceled, err)
	}
	return status(connect.CodeUnavailable, "no Store could serve the requested shard")
}
