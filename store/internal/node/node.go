package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/pb/hitch/admin/v1/adminv1connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"github.com/anaregdesign/tarp"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	catalogID        = 1
	maxKey           = 16 * 1024
	maxPublic        = 4 * 1024 * 1024
	maxInternal      = 8 * 1024 * 1024
	assignmentFormat = 1
)

type shard struct {
	group     *consensus.Group
	data      *mvcc.Machine
	replicaID uint64
	joining   bool
	route     atomic.Pointer[cluster.ShardRoute]

	peersMu sync.RWMutex
	stores  map[uint64]uint64 // Raft replica ID to Store ID.
}

func (s *shard) Route() *cluster.ShardRoute {
	route := proto.CloneOf(s.route.Load())
	if s.data != nil {
		applied := s.data.Route()
		route.Target = applied.Target
		route.Range = applied.Range
	}
	route.LeaderReplicaId = s.group.Leader()
	return route
}

func (s *shard) storeFor(replica uint64) uint64 {
	s.peersMu.RLock()
	defer s.peersMu.RUnlock()
	return s.stores[replica]
}

type Node struct {
	clusterv1connect.UnimplementedPlacementServiceHandler
	clusterv1connect.UnimplementedTransactionServiceHandler

	cfg            config.Config
	clock          *catalog.Clock
	credentials    *identity.Credentials
	txnRecovery    recoveryState
	ctx            context.Context
	cancel         context.CancelFunc
	worker         sync.WaitGroup
	snapSlots      chan struct{}
	operations     *Operations
	raftMetrics    raftProposalMetrics
	raftCheckpoint raftCheckpointMetrics
	raftTransport  raftTransportMetrics
	tarpMetrics    telemetry.Tarp
	restoring      *backup.Verified
	backupReady    bool

	mu     sync.RWMutex
	groups map[uint64]*shard
	peers  map[uint64]*peer
	seeds  []*peer
	closed bool

	lifecycle   sync.Mutex
	assignments *tarp.DB
}

type storeIdentity struct {
	Format      int
	StoreID     uint64
	Incarnation []byte
	Bootstrap   bool
}

type replicaAssignment struct {
	Format    int
	ReplicaID uint64
	Initial   *cluster.ShardRoute
	Observed  *cluster.ShardRoute
	Seed      []byte // SHA-256 of staged child state.
	Bootstrap bool   // True for replicas provisioned at cluster creation.
	Joining   bool
	Ready     bool
	Retired   bool
}

var storeIdentityKey = []byte("identity")
var replicaAssignmentPrefix = []byte("replica/")

func Open(cfg config.Config, credentials *identity.Credentials) (*Node, error) {
	return OpenContext(context.Background(), cfg, credentials)
}

func OpenContext(startup context.Context, cfg config.Config, credentials *identity.Credentials) (_ *Node, err error) {
	restore, err := prepareBootstrap(&cfg)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.DataDir, 0700); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	node := &Node{
		cfg: cfg, credentials: credentials, ctx: ctx, cancel: cancel,
		groups: make(map[uint64]*shard), peers: make(map[uint64]*peer), snapSlots: make(chan struct{}, 2),
		restoring: restore,
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, node.Close())
		}
	}()
	for _, id := range sortedIDs(cfg.Seeds) {
		if err := node.RegisterPeer(&cluster.StoreEndpoint{StoreId: id, Origin: cfg.Seeds[id]}); err != nil {
			return nil, err
		}
		if peer := node.Peer(id); peer != nil {
			node.seeds = append(node.seeds, peer)
		}
	}
	node.assignments, err = tarp.Open(filepath.Join(cfg.DataDir, "assignments"), tarp.Options{})
	if err != nil {
		return nil, fmt.Errorf("open replica assignments: %w", err)
	}
	if err := backup.ClearSeal(cfg.DataDir); err != nil {
		return nil, err
	}
	if err := node.bindIdentity(startup); err != nil {
		return nil, err
	}
	if cfg.Bootstrap {
		if err := node.bootstrap(); err != nil {
			return nil, err
		}
	}
	node.restoring = nil
	for item, err := range node.assignments.ScanPrefix(startup, replicaAssignmentPrefix) {
		if err != nil {
			return nil, err
		}
		record, err := decodeAssignment(item.Value)
		if err != nil {
			return nil, err
		}
		if !record.Retired && node.Group(record.Initial.Target.ShardId) == nil {
			if _, err := node.openReplica(record); err != nil {
				return nil, err
			}
		}
	}
	node.operations = node.StartMaintenance(MaintenanceOptions{
		Suspended: func() bool { return cfg.BackupCutID != "" },
	})
	node.startTopology()
	node.startRecovery()
	node.backupReady = true
	return node, nil
}

func (n *Node) bindIdentity(ctx context.Context) error {
	raw, err := n.assignments.Get(storeIdentityKey)
	if err == nil {
		var stored storeIdentity
		if err := json.Unmarshal(raw, &stored); err != nil {
			return err
		}
		if stored.Format != assignmentFormat || stored.StoreID != n.cfg.StoreID ||
			stored.Bootstrap != n.cfg.Bootstrap || len(stored.Incarnation) != 16 ||
			(n.cfg.Bootstrap && !bytes.Equal(stored.Incarnation, n.cfg.Incarnation)) {
			return errors.New("Store startup identity disagrees with the data directory")
		}
		n.cfg.Incarnation = stored.Incarnation
		return nil
	}
	if !errors.Is(err, tarp.ErrNotFound) {
		return err
	}
	if !n.cfg.Bootstrap {
		items, err := os.ReadDir(n.cfg.DataDir)
		if err != nil {
			return err
		}
		for _, item := range items {
			if name := item.Name(); name == initializedName || name == "catalog" ||
				strings.HasPrefix(name, "state-") || strings.HasPrefix(name, "raft-") {
				return errors.New("an initialized Store cannot discover a new cluster identity")
			}
		}
		incarnation, err := n.discoverIncarnation(ctx)
		if err != nil {
			return err
		}
		n.cfg.Incarnation = incarnation
	}
	record := storeIdentity{
		Format: assignmentFormat, StoreID: n.cfg.StoreID,
		Incarnation: n.cfg.Incarnation, Bootstrap: n.cfg.Bootstrap,
	}
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return n.assignments.Put(storeIdentityKey, data)
}

func (n *Node) discoverIncarnation(ctx context.Context) ([]byte, error) {
	for _, peer := range n.seeds {
		query, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := peer.catalog.LookupShard(query, connect.NewRequest(&cluster.LookupShardRequest{
			PhysicalKey: []byte{0, 0, 0, 1},
		}))
		cancel()
		if err == nil && len(resp.Msg.GetRoute().GetTarget().GetClusterIncarnation()) == 16 {
			return bytes.Clone(resp.Msg.Route.Target.ClusterIncarnation), nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	return nil, errors.New("no authenticated catalog seed returned a cluster incarnation")
}

func (n *Node) bootstrap() error {
	markerPath := filepath.Join(n.cfg.DataDir, initializedName)
	_, markerErr := os.Stat(markerPath)
	marked := markerErr == nil
	if !marked && !errors.Is(markerErr, os.ErrNotExist) {
		return markerErr
	}
	identity, err := json.Marshal(struct {
		StoreID     uint64
		Incarnation []byte
		Seeds       map[uint64]string
		Splits      [][]byte
	}{n.cfg.StoreID, n.cfg.Incarnation, n.cfg.Seeds, n.cfg.InitialSplits})
	if err != nil {
		return err
	}
	n.clock, err = catalog.Open(filepath.Join(n.cfg.DataDir, "catalog"), identity, marked, n.tarpMetrics.Database("catalog", "state"))
	if err != nil {
		return fmt.Errorf("open catalog: %w", err)
	}
	reopening, err := n.clock.Bootstrapped()
	if err != nil {
		return err
	}
	if marked && !reopening {
		return errors.New("initialized Store has no catalog bootstrap marker")
	}
	voters := sortedIDs(n.cfg.Seeds)
	endpoints := make([]*cluster.StoreEndpoint, 0, len(voters))
	replicas := make([]*cluster.ShardReplica, 0, len(voters))
	for _, id := range voters {
		endpoint := &cluster.StoreEndpoint{StoreId: id, Origin: n.cfg.Seeds[id]}
		endpoints = append(endpoints, endpoint)
		replicas = append(replicas, &cluster.ShardReplica{ReplicaId: id, Store: endpoint})
	}
	var routes []*cluster.ShardRoute
	for i := 0; i <= len(n.cfg.InitialSplits); i++ {
		bounds := &cluster.PhysicalKeyRange{}
		if i > 0 {
			bounds.Start = n.cfg.InitialSplits[i-1]
		}
		if i < len(n.cfg.InitialSplits) {
			bounds.End = n.cfg.InitialSplits[i]
		}
		routes = append(routes, n.initialRoute(uint64(i+2), bounds, replicas))
	}
	if err := n.clock.BootstrapTopology(n.cfg.Incarnation, routes, endpoints); err != nil {
		return err
	}
	if n.restoring != nil && !reopening {
		if err := n.clock.BootstrapTimestamp(n.restoring.Manifest.Timestamp); err != nil {
			return err
		}
	}

	catalogRoute := n.initialRoute(catalogID, nil, replicas)
	local := &shard{replicaID: n.cfg.StoreID, stores: make(map[uint64]uint64)}
	local.route.Store(catalogRoute)
	if err := n.updateShardPeers(local, catalogRoute); err != nil {
		return err
	}
	local.group, err = consensus.Open(consensus.Config{
		ID: n.cfg.StoreID, Peers: voters, Dir: filepath.Join(n.cfg.DataDir, "raft-1"), RequireExisting: reopening,
		Send:  func(messages []*raftpb.Message) { n.enqueue(catalogID, messages) },
		Apply: n.clock.Apply, Snapshot: n.clock.Snapshot, Restore: n.clock.Restore, RecoverApplied: n.clock.Applied,
		ProposalTiming:   n.raftMetrics.observer(raftCatalog),
		CheckpointTiming: n.raftCheckpoint.observer(raftCatalog),
		JournalMetrics:   n.tarpMetrics.Database("catalog", "journal"),
	})
	if err != nil {
		return fmt.Errorf("open catalog Raft: %w", err)
	}
	n.mu.Lock()
	n.groups[catalogID] = local
	n.mu.Unlock()
	for index, route := range routes {
		id := route.Target.ShardId
		record, err := n.loadAssignment(id)
		if err != nil {
			return err
		}
		if record == nil {
			record = &replicaAssignment{
				Format: assignmentFormat, ReplicaID: n.cfg.StoreID,
				Initial: route, Observed: route, Bootstrap: true, Ready: reopening,
			}
			if err := n.seedRestoredReplica(index, record); err != nil {
				return fmt.Errorf("seed restored shard %d: %w", id, err)
			}
			if err := n.saveAssignment(record); err != nil {
				return err
			}
		}
		if !record.Retired {
			if _, err := n.openReplica(record); err != nil {
				return err
			}
		}
	}
	if !reopening {
		if err := n.clock.MarkBootstrapped(); err != nil {
			return err
		}
	}
	if !marked {
		return markInitialized(markerPath)
	}
	return nil
}

func (n *Node) initialRoute(id uint64, bounds *cluster.PhysicalKeyRange, replicas []*cluster.ShardReplica) *cluster.ShardRoute {
	return &cluster.ShardRoute{
		Target: &cluster.ShardTarget{
			ShardId: id, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: n.cfg.Incarnation,
		},
		Range: bounds, Replicas: replicas,
	}
}

func sortedIDs[V any](values map[uint64]V) []uint64 {
	ids := make([]uint64, 0, len(values))
	for id := range values {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (n *Node) Group(id uint64) *shard {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.groups[id]
}

func (n *Node) LocalGroups() []*shard {
	n.mu.RLock()
	defer n.mu.RUnlock()
	groups := make([]*shard, 0, len(n.groups))
	for _, id := range sortedIDs(n.groups) {
		groups = append(groups, n.groups[id])
	}
	return groups
}

func (n *Node) Peer(id uint64) *peer {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.peers[id]
}

func (n *Node) CatalogPeers() []*peer {
	return slices.Clone(n.seeds)
}

func (n *Node) RegisterPeer(endpoint *cluster.StoreEndpoint) error {
	if endpoint.GetStoreId() == 0 {
		return errors.New("nonzero Store endpoint ID is required")
	}
	origin, err := config.CanonicalOrigin(endpoint.Origin)
	if err != nil {
		return err
	}
	if endpoint.StoreId == n.cfg.StoreID {
		return nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return consensus.ErrClosed
	}
	if existing := n.peers[endpoint.StoreId]; existing != nil {
		if existing.origin != origin {
			return fmt.Errorf("Store %d already has a different origin", endpoint.StoreId)
		}
		return nil
	}
	peer := newPeer(n.credentials, endpoint.StoreId, origin)
	n.peers[endpoint.StoreId] = peer
	n.startPeer(peer)
	return nil
}

func (n *Node) UpdatePeers(route *cluster.ShardRoute) error {
	if err := n.validateRoute(route); err != nil {
		return err
	}
	for _, replica := range route.Replicas {
		if err := n.RegisterPeer(replica.Store); err != nil {
			return err
		}
	}
	if local := n.Group(route.Target.ShardId); local != nil {
		return n.updateShardPeers(local, route)
	}
	return nil
}

func (n *Node) validateRoute(route *cluster.ShardRoute) error {
	target := route.GetTarget()
	if target.GetShardId() == 0 || target.GetRangeEpoch() == 0 || target.GetMembershipVersion() == 0 ||
		!bytes.Equal(target.GetClusterIncarnation(), n.cfg.Incarnation) || len(route.GetReplicas()) == 0 {
		return errors.New("invalid local group assignment")
	}
	if target.ShardId != catalogID {
		bounds := route.GetRange()
		if bounds == nil || (bounds.Start != nil && !validAddress(bounds.Start)) ||
			(bounds.End != nil && !validAddress(bounds.End)) ||
			(bounds.Start != nil && bounds.End != nil && bytes.Compare(bounds.Start, bounds.End) >= 0) {
			return errors.New("invalid shard range assignment")
		}
	}
	replicaIDs, storeIDs := make(map[uint64]bool), make(map[uint64]bool)
	for _, replica := range route.Replicas {
		id, store := replica.GetReplicaId(), replica.GetStore().GetStoreId()
		if id == 0 || store == 0 || replicaIDs[id] || storeIDs[store] {
			return errors.New("replica and Store IDs must be distinct nonzero IDs within a group")
		}
		replicaIDs[id], storeIDs[store] = true, true
	}
	return nil
}

func (n *Node) updateShardPeers(local *shard, route *cluster.ShardRoute) error {
	local.peersMu.Lock()
	defer local.peersMu.Unlock()
	for _, replica := range route.Replicas {
		old := local.stores[replica.ReplicaId]
		if old != 0 && old != replica.Store.StoreId {
			return fmt.Errorf("replica %d cannot change its assigned Store", replica.ReplicaId)
		}
	}
	for _, replica := range route.Replicas {
		local.stores[replica.ReplicaId] = replica.Store.StoreId
	}
	return nil
}

func localReplica(route *cluster.ShardRoute, storeID uint64) *cluster.ShardReplica {
	for _, replica := range route.GetReplicas() {
		if replica.GetStore().GetStoreId() == storeID {
			return replica
		}
	}
	return nil
}

func (n *Node) OpenDataReplica(route *cluster.ShardRoute, seeded []byte, joining bool) (*shard, error) {
	n.lifecycle.Lock()
	defer n.lifecycle.Unlock()
	if err := n.UpdatePeers(route); err != nil {
		return nil, err
	}
	id := route.Target.ShardId
	replica := localReplica(route, n.cfg.StoreID)
	if id == catalogID || replica == nil || joining != replica.Learner ||
		(joining && len(seeded) != 0) || (!joining && len(seeded) == 0) {
		return nil, errors.New("replica is not assigned as a joining learner or seeded child")
	}
	if !joining {
		if len(seeded) > maxSnapshot {
			return nil, errors.New("child seed exceeds the snapshot limit")
		}
		seedRoute, err := mvcc.SnapshotRoute(seeded)
		if err != nil || !proto.Equal(seedRoute.Target, route.Target) || !proto.Equal(seedRoute.Range, route.Range) {
			return nil, errors.New("child seed does not match the assigned range")
		}
	}
	digest := sha256.Sum256(seeded)
	record, err := n.loadAssignment(id)
	if err != nil {
		return nil, err
	}
	switch {
	case record != nil && record.Retired && replica.ReplicaId <= record.ReplicaID:
		return nil, errors.New("replica assignment is retired")
	case record != nil && !record.Retired:
		if record.ReplicaID != replica.ReplicaId || record.Joining != joining ||
			(!joining && !bytes.Equal(record.Seed, digest[:])) {
			return nil, errors.New("replica has a different durable assignment")
		}
		if live := n.Group(id); live != nil {
			return live, nil
		}
		return n.openReplica(record)
	default:
		record = &replicaAssignment{
			Format: assignmentFormat, ReplicaID: replica.ReplicaId,
			Initial: proto.CloneOf(route), Observed: proto.CloneOf(route), Joining: joining,
		}
		if len(seeded) != 0 {
			record.Seed = digest[:]
			if err := stageFile(n.seedPath(record), seeded); err != nil {
				return nil, err
			}
		}
		if err := n.saveAssignment(record); err != nil {
			return nil, err
		}
		return n.openReplica(record)
	}
}

func (n *Node) openReplica(record *replicaAssignment) (_ *shard, err error) {
	route := record.Initial
	id := route.Target.ShardId
	if err := n.UpdatePeers(route); err != nil {
		return nil, err
	}
	if err := n.UpdatePeers(record.Observed); err != nil {
		return nil, err
	}
	assigned := localReplica(route, n.cfg.StoreID)
	if assigned == nil || assigned.ReplicaId != record.ReplicaID {
		return nil, errors.New("replica assignment does not belong to the local Store")
	}
	name := fmt.Sprint(id)
	if !record.Bootstrap {
		name = fmt.Sprintf("%d-replica-%d", id, record.ReplicaID)
	}
	dataDir := filepath.Join(n.cfg.DataDir, "state-"+name)
	if record.Ready {
		if err := requireDir(dataDir); err != nil {
			return nil, err
		}
	}
	data, err := mvcc.Open(dataDir, route.Target, route.Range, n.tarpMetrics.Database("data", "state"))
	if err != nil {
		return nil, fmt.Errorf("open shard %d data: %w", id, err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, data.Close())
		}
	}()
	if len(record.Seed) != 0 && !record.Ready {
		seed, err := os.ReadFile(n.seedPath(record))
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(seed)
		if !bytes.Equal(sum[:], record.Seed) {
			return nil, errors.New("bootstrap seed does not match the durable child assignment")
		}
		if err := data.Restore(0, seed); err != nil {
			return nil, fmt.Errorf("restore child shard seed: %w", err)
		}
	}

	var voters []uint64
	if !record.Joining {
		for _, replica := range route.Replicas {
			voters = append(voters, replica.ReplicaId)
		}
	}
	local := &shard{data: data, replicaID: record.ReplicaID, joining: record.Joining, stores: make(map[uint64]uint64)}
	local.route.Store(proto.CloneOf(record.Observed))
	if err := n.updateShardPeers(local, route); err != nil {
		return nil, err
	}
	if err := n.updateShardPeers(local, record.Observed); err != nil {
		return nil, err
	}
	local.group, err = consensus.Open(consensus.Config{
		ID: record.ReplicaID, Peers: voters, Dir: filepath.Join(n.cfg.DataDir, "raft-"+name),
		RequireExisting: record.Ready, Send: func(messages []*raftpb.Message) { n.enqueue(id, messages) },
		Apply: data.Apply, Snapshot: data.Snapshot, Restore: data.Restore,
		RecoverApplied:   func() (uint64, error) { return data.Applied(), nil },
		ProposalTiming:   n.raftMetrics.observer(raftData),
		CheckpointTiming: n.raftCheckpoint.observer(raftData),
		JournalMetrics:   n.tarpMetrics.Database("data", "journal"),
	})
	if err != nil {
		return nil, fmt.Errorf("open Raft group %d: %w", id, err)
	}
	if !record.Ready {
		record.Ready = true
		if err := n.saveAssignment(record); err != nil {
			return nil, errors.Join(err, local.group.Close())
		}
	}
	if len(record.Seed) != 0 {
		// The initialized application and journal now own the durable seed.
		_ = os.Remove(n.seedPath(record))
	}
	n.mu.Lock()
	n.groups[id] = local
	n.mu.Unlock()
	return local, nil
}

func (n *Node) ObserveRoute(route *cluster.ShardRoute) error {
	n.lifecycle.Lock()
	defer n.lifecycle.Unlock()
	if err := n.UpdatePeers(route); err != nil {
		return err
	}
	id := route.Target.ShardId
	current := n.Group(id)
	if id == catalogID || current == nil {
		return nil
	}
	record, err := n.loadAssignment(id)
	if err != nil || record == nil || record.Retired {
		return err
	}
	prior := record.Observed.Target
	if route.Target.RangeEpoch < prior.RangeEpoch || route.Target.MembershipVersion < prior.MembershipVersion {
		return nil
	}
	replica := localReplica(route, n.cfg.StoreID)
	if replica == nil || replica.ReplicaId != current.replicaID {
		// A catalog read from before learner addition omits the joining replica.
		if route.Target.MembershipVersion <= prior.MembershipVersion {
			return nil
		}
		return n.retireReplica(id, current.replicaID, record)
	}
	next := proto.CloneOf(route)
	next.LeaderReplicaId = 0
	if proto.Equal(record.Observed, next) {
		return nil
	}
	record.Observed = next
	if err := n.saveAssignment(record); err != nil {
		return err
	}
	current.route.Store(next)
	return nil
}

func (n *Node) RetireReplica(id, replicaID uint64) error {
	n.lifecycle.Lock()
	defer n.lifecycle.Unlock()
	record, err := n.loadAssignment(id)
	if err != nil || record == nil {
		return err
	}
	return n.retireReplica(id, replicaID, record)
}

func (n *Node) retireReplica(id, replicaID uint64, record *replicaAssignment) error {
	if id == catalogID || record.ReplicaID != replicaID || record.Retired {
		return nil
	}
	record.Retired = true
	if err := n.saveAssignment(record); err != nil {
		return err
	}
	n.mu.Lock()
	local := n.groups[id]
	delete(n.groups, id)
	n.mu.Unlock()
	if local != nil {
		return errors.Join(local.group.Close(), local.data.Close())
	}
	return nil
}

func (n *Node) seedPath(record *replicaAssignment) string {
	return filepath.Join(n.cfg.DataDir, fmt.Sprintf("seed-%d-%d", record.Initial.Target.ShardId, record.ReplicaID))
}

func (n *Node) saveAssignment(record *replicaAssignment) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	key := binary.BigEndian.AppendUint64(bytes.Clone(replicaAssignmentPrefix), record.Initial.Target.ShardId)
	return n.assignments.Put(key, data)
}

func (n *Node) loadAssignment(id uint64) (*replicaAssignment, error) {
	key := binary.BigEndian.AppendUint64(bytes.Clone(replicaAssignmentPrefix), id)
	data, err := n.assignments.Get(key)
	if errors.Is(err, tarp.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return decodeAssignment(data)
}

func decodeAssignment(data []byte) (*replicaAssignment, error) {
	var record replicaAssignment
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, err
	}
	if record.Format != assignmentFormat || record.ReplicaID == 0 || record.Initial.GetTarget().GetShardId() <= catalogID ||
		record.Observed.GetTarget().GetShardId() != record.Initial.Target.ShardId || (len(record.Seed) != 0 && len(record.Seed) != sha256.Size) {
		return nil, errors.New("invalid replica assignment record")
	}
	return &record, nil
}

func stageFile(path string, payload []byte) error {
	return publishFile(path, payload, os.Rename)
}

func publishFile(path string, payload []byte, publish func(string, string) error) error {
	file, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".pending-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err := file.Write(payload); err != nil {
		return errors.Join(err, file.Close())
	}
	if err := errors.Join(file.Sync(), file.Close()); err != nil {
		return err
	}
	if err := publish(file.Name(), path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func markInitialized(path string) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err := errors.Join(file.Sync(), file.Close()); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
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
	if n.operations != nil {
		limits = append(limits, connect.WithInterceptors(n.operations.Interceptor()))
		mux.Handle("/metrics", n.operations.MetricsHandler())
	}
	mux.Handle(clusterv1connect.NewPlacementServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewTopologyAdminServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewStoreKVServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewTransactionServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewRaftTransportServiceHandler(n, limits...))
	mux.Handle(adminv1connect.NewCredentialAdminServiceHandler(n, limits...))
	errorWriter := connect.NewErrorWriter()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, err := identity.Peer(r.TLS)
		if err != nil {
			http.Error(w, "authenticated Hitch identity required", http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/metrics" && peer.Role != identity.OperatorRole {
			http.Error(w, "operator role required", http.StatusForbidden)
			return
		}
		if n.blocksBackupRPC(peer.Role, r.URL.Path) {
			_ = errorWriter.Write(w, r, rpcError(connect.CodeUnavailable, "Store is quiescing a cluster backup"))
			return
		}
		mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), peerKey{}, peer)))
	})
}

func (n *Node) Close() error {
	n.mu.Lock()
	n.closed = true
	n.mu.Unlock()
	n.cancel()
	n.worker.Wait()
	n.lifecycle.Lock()
	defer n.lifecycle.Unlock()
	var failures []error
	for _, shard := range n.LocalGroups() {
		if shard.group != nil {
			failures = append(failures, shard.group.Close())
		}
		if shard.data != nil {
			failures = append(failures, shard.data.Close())
		}
	}
	if n.clock != nil {
		failures = append(failures, n.clock.Close())
	}
	if n.assignments != nil {
		if errors.Join(failures...) == nil {
			failures = append(failures, n.sealBackup())
		}
		failures = append(failures, n.assignments.Close())
	}
	return errors.Join(failures...)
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

func routeFor(local *shard) *cluster.ShardRoute {
	return local.Route()
}

func validAddress(key []byte) bool {
	return len(key) >= 4 && len(key) <= 4+maxKey && binary.BigEndian.Uint32(key) != 0
}

func (n *Node) allocate(ctx context.Context) (uint64, error) {
	local := n.Group(catalogID)
	var leaderStore uint64
	if local != nil {
		if local.group.IsLeader() {
			return n.allocateLocal(ctx)
		}
		leaderStore = local.storeFor(local.group.Leader())
	}
	var failure error
	if peer := n.Peer(leaderStore); peer != nil {
		ts, err := n.allocatePeer(ctx, peer)
		if err == nil {
			return ts, nil
		}
		failure = err
	}
	for _, peer := range n.CatalogPeers() {
		if peer.id == leaderStore {
			continue
		}
		ts, err := n.allocatePeer(ctx, peer)
		if err == nil {
			return ts, nil
		}
		failure = errors.Join(failure, err)
	}
	if failure == nil {
		failure = errors.New("catalog is unavailable")
	}
	return 0, proposalError(failure)
}

func (n *Node) allocatePeer(ctx context.Context, peer *peer) (_ uint64, err error) {
	finish := n.operations.startTimestampRequest("peer")
	defer func() { finish(err) }()
	resp, err := peer.catalog.AllocateTimestamp(ctx, connect.NewRequest(&cluster.AllocateTimestampRequest{}))
	if err != nil {
		return 0, err
	}
	if !bytes.Equal(resp.Msg.ClusterIncarnation, n.cfg.Incarnation) || resp.Msg.Timestamp == 0 {
		return 0, errors.New("invalid timestamp allocation")
	}
	return resp.Msg.Timestamp, nil
}

func (n *Node) allocateLocal(ctx context.Context) (_ uint64, err error) {
	finish := n.operations.startTimestampRequest("local")
	defer func() { finish(err) }()
	result, err := n.proposeTimestamp(ctx, catalog.AllocateCommand)
	if err != nil {
		return 0, err
	}
	ts, err := catalog.Timestamp(result)
	if err != nil {
		return 0, connect.NewError(connect.CodeResourceExhausted, err)
	}
	return ts, nil
}

func (n *Node) proposeTimestamp(ctx context.Context, command byte) ([]byte, error) {
	current := n.Group(catalogID)
	if current == nil {
		return nil, rpcError(connect.CodeUnavailable, "this Store is not a catalog voter")
	}
	result, err := current.group.Propose(ctx, []byte{command})
	if err != nil {
		return nil, proposalError(err)
	}
	return result, nil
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

func (n *Node) AllocateOnePhaseTimestamps(ctx context.Context, _ *connect.Request[cluster.AllocateOnePhaseTimestampsRequest]) (_ *connect.Response[cluster.AllocateOnePhaseTimestampsResponse], err error) {
	if _, err := permit(ctx, "gateway"); err != nil {
		return nil, err
	}
	finish := n.operations.startTimestampRequest("local")
	defer func() { finish(err) }()
	result, err := n.proposeTimestamp(ctx, catalog.AllocateOnePhaseCommand)
	if err != nil {
		return nil, err
	}
	start, commit, err := catalog.OnePhaseTimestamps(result)
	if err != nil {
		return nil, connect.NewError(connect.CodeResourceExhausted, err)
	}
	return connect.NewResponse(&cluster.AllocateOnePhaseTimestampsResponse{
		StartTimestamp: start, CommitTimestamp: commit, ClusterIncarnation: bytes.Clone(n.cfg.Incarnation),
	}), nil
}
