package node

import (
	"bytes"
	"context"
	"net/http"
	"sync"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const (
	readCutPath    = "/internal/v1/snapshot/fence"
	readCutWorkers = 8
)

type readCutRequest struct {
	Pin    snapshotCheck
	Target *cluster.ShardTarget
	Bounds *cluster.PhysicalKeyRange
}

// Backup covers the entire cluster. A reader needs only the shards
// intersecting its physical Keyspace, including gaps between live keys.
func cutOwners(routes []*cluster.ShardRoute, pin snapshotCheck) []*cluster.ShardRoute {
	if pin.Backup != nil {
		return routes
	}
	keyspace := pin.Lease.GetKeyspace()
	lower, upper := mvcc.PhysicalPosition(keyspace, nil), mvcc.KeyspaceEnd(keyspace)
	out := routes[:0]
	for _, r := range routes {
		if bytes.Compare(r.Range.Start, upper) < 0 && (len(r.Range.End) == 0 || bytes.Compare(r.Range.End, lower) > 0) {
			out = append(out, r)
		}
	}
	return out
}

func sameCutOwners(a, b []*cluster.ShardRoute) bool {
	if len(a) == 0 || len(a) != len(b) {
		return false
	}
	for i, r := range a {
		if !proto.Equal(r.Target, b[i].Target) || !proto.Equal(r.Range, b[i].Range) {
			return false
		}
	}
	return true
}

// A Catalog pin retains history but does not order an already allocated
// write on a data shard. Complete every affected fence before publishing
// the cut. Retrying the same ID can safely repeat partially applied fences.
func (n *Node) publishReadCut(ctx context.Context, pin snapshotCheck) (uint64, error) {
	deadline, err := n.pinDeadline(ctx, pin)
	if err != nil {
		return 0, err
	}
	ctx, stop := context.WithDeadline(ctx, deadline)
	defer stop()
	owners := cutOwners(n.catalog.Routes(), pin)
	work, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var mu sync.Mutex
	var next int
	var wg sync.WaitGroup
	for range min(readCutWorkers, len(owners)) {
		wg.Go(func() {
			for work.Err() == nil {
				mu.Lock()
				if next == len(owners) {
					mu.Unlock()
					return
				}
				route := owners[next]
				next++
				mu.Unlock()
				if err := n.orderReadCut(work, pin, route); err != nil {
					cancel(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if err := context.Cause(work); err != nil {
		return 0, err
	}
	if err := n.catalogBarrier(ctx); err != nil {
		return 0, err
	}
	if !sameCutOwners(owners, cutOwners(n.catalog.Routes(), pin)) {
		return 0, rpcError(connect.CodeUnavailable, "routing changed while fencing read cut")
	}
	remaining := n.pinRemaining(pin)
	if remaining == 0 || !time.Now().Before(deadline) {
		if pin.Backup != nil {
			return 0, topologyError(catalog.ErrBackupPinExpired)
		}
		return 0, snapshotExpired()
	}
	return remaining, nil
}

func (n *Node) orderReadCut(ctx context.Context, pin snapshotCheck, r *cluster.ShardRoute) error {
	payload := readCutRequest{Pin: pin, Target: r.Target, Bounds: r.Range}
	for _, replica := range n.txnReplicas(r) {
		if err := ctx.Err(); err != nil {
			return proposalError(err)
		}
		peer, ok := n.txnPeer(replica)
		if !ok {
			continue
		}
		hop, cancel := context.WithTimeout(ctx, 3*catalogControlHop)
		var success bool
		if peer == nil {
			success = n.applyReadCut(hop, payload) == nil
		} else if err := postControl(hop, peer.client, peer.origin, readCutPath, payload, &success); err != nil {
			success = false
		}
		cancel()
		if success {
			return nil
		}
	}
	return rpcError(connect.CodeUnavailable, "could not confirm read cut on every owner")
}

func (n *Node) serveReadCut(w http.ResponseWriter, r *http.Request) {
	if _, err := permit(r.Context(), identity.StoreRole); err != nil {
		http.Error(w, "Store role required", http.StatusForbidden)
		return
	}
	var input readCutRequest
	if !readSplitInspection(w, r, &input) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*catalogControlHop)
	defer cancel()
	if err := n.applyReadCut(ctx, input); err != nil {
		http.Error(w, "read cut unavailable", http.StatusServiceUnavailable)
		return
	}
	writeInspection(w, true)
}

// Derive the timestamp exclusively from a live Catalog pin. The same
// ordered command protects all keys on an owner, including absent ones.
func (n *Node) applyReadCut(ctx context.Context, input readCutRequest) error {
	current, err := n.routeTarget(input.Target)
	if err != nil {
		return err
	}
	if input.Bounds == nil || !proto.Equal(current.shardState.Bounds(), input.Bounds) {
		return rpcError(connect.CodeUnavailable, "read cut range changed")
	}
	deadline, err := n.pinDeadline(ctx, input.Pin)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	ts, id := input.Pin.Lease.GetReadTs(), input.Pin.Lease.GetSnapshotId()
	if b := input.Pin.Backup; b != nil {
		ts, id = b.Cut, b.ID
	}
	cmd, err := mvcc.BackupReadFenceCommand(&cluster.ExportBackupRangeRequest{
		Target: input.Target, PhysicalRange: input.Bounds, BackupId: id, BackupTs: ts,
	})
	if err != nil {
		return stateError(err, current)
	}
	result, err := current.raft.Propose(ctx, cmd)
	if err != nil {
		return proposalError(err)
	}
	if err := mvcc.CheckOutcome(result); err != nil {
		return stateError(err, current)
	}
	return n.validateExactReadReplica(current, input.Target)
}
