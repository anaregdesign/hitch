package routing

import (
	"bytes"
	"context"
	"errors"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
)

var ErrSnapshotExpired = errors.New("snapshot expired or closed")

func (r *Router) OpenSnapshot(ctx context.Context, input *cluster.OpenSnapshotRequest) (*cluster.OpenSnapshotResponse, error) {
	var opened *cluster.OpenSnapshotResponse
	err := r.callSeed(ctx, "open_snapshot", func(hop context.Context, c storeClients) error {
		response, err := c.snapshot.OpenSnapshot(hop, connect.NewRequest(input))
		if err == nil {
			opened = response.Msg
		}
		return err
	})
	return opened, err
}

func (r *Router) CloseSnapshot(ctx context.Context, lease *cluster.SnapshotLease) error {
	return r.callSeed(ctx, "close_snapshot", func(hop context.Context, c storeClients) error {
		_, err := c.snapshot.CloseSnapshot(hop, connect.NewRequest(&cluster.CloseSnapshotRequest{Lease: lease}))
		return err
	})
}

// The caller uses only the read methods of this coordinator. It never runs a
// guard-only Apply at a newer timestamp to validate historical observations.
func (r *Router) SnapshotReader(lease *cluster.SnapshotLease) *kv.Coordinator {
	return kv.NewSnapshotReader(snapshotRoutes{r, lease})
}

type snapshotRoutes struct {
	*Router
	lease *cluster.SnapshotLease
}

func (s snapshotRoutes) Replica(replica *cluster.ShardReplica) (kv.Replica, error) {
	key, err := parseStoreEndpoint(replica.GetStore())
	if err != nil {
		return nil, err
	}
	c, err := s.getStoreClients(key)
	if err != nil {
		return nil, err
	}
	return snapshotReplica{c, s.lease}, nil
}

type snapshotReplica struct {
	storeClients
	lease *cluster.SnapshotLease
}

func (s snapshotReplica) read(ctx context.Context, target *cluster.ShardTarget, q *cluster.ReadSnapshotRequest) (*cluster.ReadSnapshotResponse, error) {
	if !bytes.Equal(target.GetClusterIncarnation(), s.lease.ClusterIncarnation) {
		return nil, ErrClusterIncarnationChanged
	}
	q.Lease = s.lease
	response, err := s.snapshot.ReadSnapshot(ctx, connect.NewRequest(q))
	if err != nil {
		var wire *connect.Error
		if errors.As(err, &wire) {
			for _, detail := range wire.Details() {
				value, _ := detail.Value()
				if _, expired := value.(*cluster.SnapshotExpired); expired {
					return nil, ErrSnapshotExpired
				}
			}
		}
		return nil, storeFailure(err)
	}
	return response.Msg, nil
}

func (s snapshotReplica) Get(ctx context.Context, q *cluster.GetRequest) (*cluster.GetResponse, error) {
	r, err := s.read(ctx, q.Target, &cluster.ReadSnapshotRequest{Operation: &cluster.ReadSnapshotRequest_Get{Get: q}})
	return r.GetGet(), err
}

func (s snapshotReplica) BatchGet(ctx context.Context, q *cluster.BatchGetRequest) (*cluster.BatchGetResponse, error) {
	r, err := s.read(ctx, q.Target, &cluster.ReadSnapshotRequest{Operation: &cluster.ReadSnapshotRequest_BatchGet{BatchGet: q}})
	return r.GetBatchGet(), err
}

func (s snapshotReplica) Scan(ctx context.Context, q *cluster.ScanRequest) (*cluster.ScanResponse, error) {
	r, err := s.read(ctx, q.Target, &cluster.ReadSnapshotRequest{Operation: &cluster.ReadSnapshotRequest_Scan{Scan: q}})
	if err == nil && r.GetScan() == nil {
		return nil, errors.New("missing snapshot scan response")
	}
	return r.GetScan(), err
}
