package routing

import (
	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
)

// Messages uses the same pinned mTLS connection pool as Store transactions.
func (r *Router) Messages(endpoint *cluster.StoreEndpoint) (clusterv1connect.MessagingServiceClient, error) {
	key, err := parseStoreEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	c, err := r.getStoreClients(key)
	if err != nil {
		return nil, err
	}
	return clusterv1connect.NewMessagingServiceClient(c.http, key.origin, connect.WithReadMaxBytes(maxMessageBytes), connect.WithSendMaxBytes(maxMessageBytes)), nil
}
