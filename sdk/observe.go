package sdk

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
	"github.com/anaregdesign/hitch/sdk/internal/routing"
)

// EventKind identifies the boundary or action measured by an SDK event.
type EventKind string

const (
	EventStoreRPC     EventKind = "store_rpc"
	EventCatalog      EventKind = "catalog"
	EventApply        EventKind = "apply"
	EventPhase        EventKind = "phase"
	EventRouteCache   EventKind = "route_cache"
	EventRouteRefresh EventKind = "route_refresh"

	// EventTransactionRetry counts a new Apply attempt after any backoff.
	// Operation is its mode (1pc or 2pc). Outcome is the reason for restarting
	// (restart_1pc, conflict or failover_rollback). A Store Apply response
	// with outcome "retry" is advice and need not lead to another attempt.
	EventTransactionRetry EventKind = "transaction_retry"

	// EventStoreRPCRetry repeats an EventStoreRPC only for a redispatch
	// within a routed call, including redirects and seed failover. A new
	// transaction attempt or another shard starts a separate call.
	// Only the coordinating Direct client can observe these retries.
	// A Gateway client cannot observe Store traffic behind the Gateway.
	EventStoreRPCRetry EventKind = "store_rpc_retry"
)

// Event reports a bounded operation and outcome for telemetry. Cache events use
// hit or miss as their outcome. Refresh events count attempts.
type Event struct {
	Kind      EventKind
	Operation string
	Outcome   string
	Duration  time.Duration
}

func configureObservers(router *routing.Router, coordinator *kv.Coordinator, observe func(Event)) {
	router.SetObservers(routing.Observers{
		InterceptStore: connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
			return func(ctx context.Context, request connect.AnyRequest) (connect.AnyResponse, error) {
				start := time.Now()
				response, err := next(ctx, request)
				if operation := storeOperation(request); operation != "" {
					event := Event{Kind: EventStoreRPC, Operation: operation, Outcome: outcome(err, response), Duration: time.Since(start)}
					observe(event)
					if kv.StoreRPCRetry(ctx) {
						event.Kind = EventStoreRPCRetry
						observe(event)
					}
				}
				return response, err
			}
		}),
		Catalog: func(operation string, duration time.Duration, result string) {
			observe(Event{Kind: EventCatalog, Operation: operation, Outcome: result, Duration: duration})
		},
		RouteCache: func(result string) {
			observe(Event{Kind: EventRouteCache, Outcome: result})
		},
		RouteRefresh: func() {
			observe(Event{Kind: EventRouteRefresh})
		},
	})
	if coordinator == nil {
		return
	}
	coordinator.SetTransactionRetryObserver(func(mode, reason string) {
		observe(Event{Kind: EventTransactionRetry, Operation: mode, Outcome: reason})
	})
	coordinator.SetApplyObserver(func(mode string, duration time.Duration, result *ApplyResponse, err error) {
		if mode == "" {
			return
		}
		code := outcome(connectError(err), nil)
		if err == nil && result.GetConditionFailed() != nil {
			code = "condition_failed"
		}
		observe(Event{Kind: EventApply, Operation: mode, Outcome: code, Duration: duration})
	})
	coordinator.SetPhaseObserver(func(phase string, duration time.Duration, result string, err error) {
		if result == "" {
			result = outcome(connectError(err), nil)
		}
		observe(Event{Kind: EventPhase, Operation: phase, Outcome: result, Duration: duration})
	})
}

func storeOperation(request connect.AnyRequest) string {
	switch request.Spec().Procedure {
	case clusterv1connect.PlacementServiceLookupShardProcedure:
		return "lookup_shard"
	case clusterv1connect.PlacementServiceAllocateTimestampProcedure:
		return "allocate_timestamp"
	case clusterv1connect.StoreKVServiceGetProcedure:
		return "get"
	case clusterv1connect.StoreKVServiceBatchGetProcedure:
		return "batch_get"
	case clusterv1connect.StoreKVServiceScanProcedure:
		return "scan"
	case clusterv1connect.StoreKVServiceApplyProcedure:
		return "apply"
	case clusterv1connect.MessagingServiceInspectProcedure:
		return "inspect"
	case clusterv1connect.MessagingServiceControlProcedure:
		return "control"
	case clusterv1connect.MessagingServiceAckProcedure:
		return "ack"
	case clusterv1connect.MessagingServiceNackProcedure:
		return "nack"
	case clusterv1connect.TransactionServicePrewriteProcedure:
		if prewrite, ok := request.Any().(*cluster.PrewriteRequest); ok {
			if prewrite.GetPrimary() != nil {
				return "prewrite_primary"
			}
			return "prewrite_secondary"
		}
	case clusterv1connect.TransactionServiceFinishPrimaryProcedure:
		if finish, ok := request.Any().(*cluster.FinishPrimaryRequest); ok {
			switch {
			case finish.GetCommit() != nil:
				return "commit_primary"
			case finish.GetRollback() != nil:
				return "rollback_primary"
			}
		}
	case clusterv1connect.TransactionServiceGetPrimaryStatusProcedure:
		return "get_primary_status"
	case clusterv1connect.TransactionServiceResolveLocksProcedure:
		return "resolve_locks"
	}
	return ""
}

func outcome(err error, response connect.AnyResponse) string {
	if err == nil {
		if response != nil {
			switch result := response.Any().(type) {
			case *ApplyResponse:
				if result.GetConditionFailed() != nil {
					return "condition_failed"
				}
			case *cluster.ApplyResponse:
				if result.GetResponse().GetConditionFailed() != nil {
					return "condition_failed"
				}
				if result.GetRetry() != nil {
					return "retry"
				}
			case *cluster.PrewriteResponse:
				if result.GetConditionFailed() != nil {
					return "condition_failed"
				}
			case *cluster.FinishPrimaryResponse:
				return primaryOutcome(result.GetStatus())
			case *cluster.GetPrimaryStatusResponse:
				return primaryOutcome(result.GetStatus())
			}
		}
		return "ok"
	}
	var wire *connect.Error
	if errors.As(err, &wire) {
		for _, detail := range wire.Details() {
			message, detailErr := detail.Value()
			if detailErr != nil {
				continue
			}
			switch message := message.(type) {
			case *ErrorDetail:
				switch message.Reason {
				case ErrorReason_ERROR_REASON_UNKNOWN_COMMIT:
					return "unknown_commit"
				case ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT:
					return "transaction_conflict"
				case ErrorReason_ERROR_REASON_READ_VIEW_CHANGED:
					return "read_view_changed"
				}
			case *cluster.RoutingFailure:
				switch message.Reason {
				case cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER:
					return "not_leader"
				case cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET:
					return "stale_shard_target"
				case cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_WRONG_SHARD:
					return "wrong_shard"
				}
			}
		}
		return wire.Code().String()
	}
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	default:
		return "unknown"
	}
}

func primaryOutcome(status *cluster.PrimaryStatus) string {
	switch {
	case status.GetCommitted() != nil:
		return "committed"
	case status.GetRolledBack() != nil:
		return "rolled_back"
	case status.GetPending() != nil:
		return "pending"
	default:
		return "unknown"
	}
}
