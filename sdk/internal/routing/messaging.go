package routing

import (
	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
)

// MessageClient routes delivery and conditional lease operations together.
type MessageClient struct {
	clusterv1connect.MessagingServiceClient
	clusterv1connect.AssignmentServiceClient
	clusterv1connect.SubscriptionSetServiceClient
}

// Messages uses the same pinned mTLS connection pool as Store transactions.
func (r *Router) Messages(endpoint *cluster.StoreEndpoint) (*MessageClient, error) {
	key, err := parseStoreEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	c, err := r.getStoreClients(key)
	if err != nil {
		return nil, err
	}
	return c.messages, nil
}

// IsMessageRedirect distinguishes a certified routing rejection from a
// failed KV condition or a nonlocal effect, both terminal for this attempt.
func IsMessageRedirect(err error) bool {
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		return false
	}
	f, ok := storeFailure(err).(*kv.Failure)
	if !ok {
		return false
	}
	switch f.Routing.GetReason() {
	case cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER,
		cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET,
		cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_WRONG_SHARD:
		return true
	}
	return false
}
