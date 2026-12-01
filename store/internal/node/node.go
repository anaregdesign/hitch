package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	catalogID   = 1
	maxKey      = 16 * 1024
	maxPublic   = 4 * 1024 * 1024
	maxInternal = 8 * 1024 * 1024
)

type shard struct {
	group *consensus.Group
	data  *mvcc.Machine
	route *cluster.ShardRoute
}

type Node struct {
	clusterv1connect.UnimplementedPlacementServiceHandler
	clusterv1connect.UnimplementedTransactionServiceHandler

	cfg       config.Config
	clock     *catalog.Clock
	groups    map[uint64]*shard
	routes    []*shard
	peers     map[uint64]*peer
	ctx       context.Context
	cancel    context.CancelFunc
	worker    sync.WaitGroup
	ready     atomic.Bool
	snapSlots chan struct{}
}

func Open(cfg config.Config, credentials *identity.Credentials) (_ *Node, err error) {
	if !cfg.Bootstrap {
		return nil, errors.New("this Store requires provisioned bootstrap membership")
	}
	if err := os.MkdirAll(cfg.DataDir, 0700); err != nil {
		return nil, err
	}
	markerPath := filepath.Join(cfg.DataDir, "INITIALIZED")
	_, markerErr := os.Stat(markerPath)
	marked := markerErr == nil
	if !marked && !errors.Is(markerErr, os.ErrNotExist) {
		return nil, markerErr
	}
	bootstrap, err := json.Marshal(struct {
		StoreID     uint64
		Incarnation []byte
		Seeds       map[uint64]string
		Splits      [][]byte
	}{cfg.StoreID, cfg.Incarnation, cfg.Seeds, cfg.InitialSplits})
	if err != nil {
		return nil, err
	}
	clock, err := catalog.Open(filepath.Join(cfg.DataDir, "catalog"), bootstrap, marked)
	if err != nil {
		return nil, fmt.Errorf("open catalog: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	node := &Node{
		cfg: cfg, clock: clock, ctx: ctx, cancel: cancel,
		groups: make(map[uint64]*shard), peers: make(map[uint64]*peer), snapSlots: make(chan struct{}, 2),
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, node.Close())
		}
	}()

	var voters []uint64
	var replicas []*cluster.ShardReplica
	for id := range cfg.Seeds {
		voters = append(voters, id)
	}
	slices.Sort(voters)
	for _, id := range voters {
		origin := cfg.Seeds[id]
		replicas = append(replicas, &cluster.ShardReplica{
			ReplicaId: id, Store: &cluster.StoreEndpoint{StoreId: id, Origin: origin},
		})
		if id != cfg.StoreID {
			node.peers[id] = newPeer(credentials, id, origin)
		}
	}
	reopening, err := clock.Bootstrapped()
	if err != nil {
		return nil, err
	}
	if marked && !reopening {
		return nil, errors.New("initialized Store has no catalog bootstrap marker")
	}
	for index := -1; index <= len(cfg.InitialSplits); index++ {
		id := uint64(index + 2)
		r := &cluster.ShardRoute{
			Target: &cluster.ShardTarget{
				ShardId: id, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: cfg.Incarnation,
			},
			Replicas: replicas,
		}
		local := &shard{route: r}
		node.groups[id] = local
		groupDir := filepath.Join(cfg.DataDir, fmt.Sprintf("raft-%d", id))
		if reopening {
			if err := requireDir(groupDir); err != nil {
				return nil, err
			}
		}
		groupConfig := consensus.Config{
			ID: cfg.StoreID, Peers: voters, Dir: groupDir, RequireExisting: reopening,
			Send:  func(messages []*raftpb.Message) { node.enqueue(id, messages) },
			Apply: clock.Apply, Snapshot: clock.Snapshot, Restore: clock.Restore, RecoverApplied: clock.Applied,
		}
		if id != catalogID {
			r.Range = new(cluster.PhysicalKeyRange)
			if index > 0 {
				r.Range.Start = cfg.InitialSplits[index-1]
			}
			if index < len(cfg.InitialSplits) {
				r.Range.End = cfg.InitialSplits[index]
			}
			dataDir := filepath.Join(cfg.DataDir, fmt.Sprintf("state-%d", id))
			if reopening {
				if err := requireDir(dataDir); err != nil {
					return nil, err
				}
			}
			local.data, err = mvcc.Open(dataDir, r.Target, r.Range)
			if err != nil {
				return nil, fmt.Errorf("open shard %d: %w", id, err)
			}
			groupConfig.Apply = local.data.Apply
			groupConfig.Snapshot = local.data.Snapshot
			groupConfig.Restore = local.data.Restore
			groupConfig.RecoverApplied = func() (uint64, error) { return local.data.Applied(), nil }
			node.routes = append(node.routes, local)
		}
		local.group, err = consensus.Open(groupConfig)
		if err != nil {
			return nil, fmt.Errorf("open Raft group %d: %w", id, err)
		}
	}
	if !reopening {
		if err := clock.MarkBootstrapped(); err != nil {
			return nil, err
		}
	}
	if !marked {
		if err := markInitialized(markerPath); err != nil {
			return nil, err
		}
	}
	node.ready.Store(true)
	for _, peer := range node.peers {
		node.startPeer(peer)
	}
	return node, nil
}

func markInitialized(path string) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err := errors.Join(file.Sync(), file.Close()); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func requireDir(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("open existing replica %s: %w", path, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("existing replica %s must be a directory", path)
	}
	return nil
}

func (n *Node) Handler() http.Handler {
	mux := http.NewServeMux()
	limits := []connect.HandlerOption{connect.WithReadMaxBytes(maxInternal), connect.WithSendMaxBytes(maxInternal)}
	mux.Handle(clusterv1connect.NewPlacementServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewStoreKVServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewTransactionServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewRaftTransportServiceHandler(n, limits...))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, err := identity.Peer(r.TLS)
		if err != nil {
			http.Error(w, "authenticated Hitch identity required", http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), peerKey{}, peer)))
	})
}

func (n *Node) Close() error {
	n.cancel()
	n.worker.Wait()
	var failures []error
	for _, shard := range n.groups {
		if shard.group != nil {
			failures = append(failures, shard.group.Close())
		}
		if shard.data != nil {
			failures = append(failures, shard.data.Close())
		}
	}
	return errors.Join(append(failures, n.clock.Close())...)
}

type peerKey struct{}

func permit(ctx context.Context, roles ...string) (identity.Identity, error) {
	peer, ok := ctx.Value(peerKey{}).(identity.Identity)
	if !ok || !slices.Contains(roles, string(peer.Role)) {
		return identity.Identity{}, connect.NewError(connect.CodePermissionDenied, errors.New("caller role is not permitted"))
	}
	return peer, nil
}

func rpcError(code connect.Code, message string) error {
	return connect.NewError(code, errors.New(message))
}

func proposalError(err error) error {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, err)
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, err)
	default:
		return connect.NewError(connect.CodeUnavailable, err)
	}
}

func routeFor(shard *shard) *cluster.ShardRoute {
	route := proto.CloneOf(shard.route)
	route.LeaderReplicaId = shard.group.Leader()
	return route
}

func (n *Node) lookup(key []byte) *shard {
	index, _ := slices.BinarySearchFunc(n.routes, key, func(s *shard, k []byte) int {
		if s.route.Range.End != nil && bytes.Compare(k, s.route.Range.End) >= 0 {
			return -1
		}
		if s.route.Range.Start != nil && bytes.Compare(k, s.route.Range.Start) < 0 {
			return 1
		}
		return 0
	})
	return n.routes[index]
}

func validAddress(key []byte) bool {
	return len(key) >= 4 && len(key) <= 4+maxKey && binary.BigEndian.Uint32(key) != 0
}

func (n *Node) LookupShard(ctx context.Context, req *connect.Request[cluster.LookupShardRequest]) (*connect.Response[cluster.LookupShardResponse], error) {
	if _, err := permit(ctx, "gateway", "store", "operator"); err != nil {
		return nil, err
	}
	if !validAddress(req.Msg.PhysicalKey) {
		return nil, rpcError(connect.CodeInvalidArgument, "invalid physical key")
	}
	if _, err := n.groups[catalogID].group.Propose(ctx, []byte{catalog.BarrierCommand}); err != nil {
		return nil, proposalError(err)
	}
	return connect.NewResponse(&cluster.LookupShardResponse{Route: routeFor(n.lookup(req.Msg.PhysicalKey))}), nil
}

func (n *Node) allocate(ctx context.Context) (uint64, error) {
	// A data shard can have a different leader from the catalog.
	local := n.groups[catalogID].group
	if local.Leader() == n.cfg.StoreID {
		return n.allocateLocal(ctx)
	}
	var failure error
	leader := local.Leader()
	if peer := n.peers[leader]; peer != nil {
		ts, err := n.allocatePeer(ctx, peer)
		if err == nil {
			return ts, nil
		}
		failure = err
	}
	for id, peer := range n.peers {
		if id == leader {
			continue
		}
		ts, err := n.allocatePeer(ctx, peer)
		if err == nil {
			return ts, nil
		}
		failure = errors.Join(failure, err)
	}
	return 0, proposalError(failure)
}

func (n *Node) allocatePeer(ctx context.Context, peer *peer) (uint64, error) {
	resp, err := peer.catalog.AllocateTimestamp(ctx, connect.NewRequest(&cluster.AllocateTimestampRequest{}))
	if err != nil {
		return 0, err
	}
	if !bytes.Equal(resp.Msg.ClusterIncarnation, n.cfg.Incarnation) || resp.Msg.Timestamp == 0 {
		return 0, errors.New("invalid timestamp allocation")
	}
	return resp.Msg.Timestamp, nil
}

func (n *Node) allocateLocal(ctx context.Context) (uint64, error) {
	result, err := n.groups[catalogID].group.Propose(ctx, []byte{catalog.AllocateCommand})
	if err != nil {
		return 0, proposalError(err)
	}
	ts, err := catalog.Timestamp(result)
	if err != nil {
		return 0, connect.NewError(connect.CodeResourceExhausted, err)
	}
	return ts, nil
}

func (n *Node) AllocateTimestamp(ctx context.Context, _ *connect.Request[cluster.AllocateTimestampRequest]) (*connect.Response[cluster.AllocateTimestampResponse], error) {
	if _, err := permit(ctx, "gateway", "store"); err != nil {
		return nil, err
	}
	ts, err := n.allocateLocal(ctx)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.AllocateTimestampResponse{
		Timestamp: ts, ClusterIncarnation: bytes.Clone(n.cfg.Incarnation),
	}), nil
}
