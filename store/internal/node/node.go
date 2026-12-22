package node

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"github.com/anaregdesign/tarp"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"
)

const (
	catalogGroupID   = 1
	maxPublic        = 4 * 1024 * 1024
	maxInternal      = 8 * 1024 * 1024
	assignmentFormat = storeCompatibility
)

// raftReplica is a local member of a Raft group. Only shard replicas have MVCC state.
type raftReplica struct {
	raft            *consensus.Replica
	shardState      *mvcc.Machine
	onePhase        onePhaseBatcher
	recoveryScanDue atomic.Bool
	prewriteLatches keyLatchTable
	replicaID       uint64
	joining         bool
	route           atomic.Pointer[cluster.ShardRoute]

	replicaStoresMu sync.RWMutex
	replicaStores   map[uint64]uint64 // Raft replica ID to Store ID.
}

func (r *raftReplica) Route() *cluster.ShardRoute {
	route := proto.CloneOf(r.route.Load())
	if r.shardState != nil {
		applied := r.shardState.Route()
		route.Target = applied.Target
		route.Range = applied.Range
	}
	route.LeaderReplicaId = r.raft.Leader()
	return route
}

func (r *raftReplica) storeForReplica(replica uint64) uint64 {
	r.replicaStoresMu.RLock()
	defer r.replicaStoresMu.RUnlock()
	return r.replicaStores[replica]
}

func (r *raftReplica) hasStore(storeID uint64) bool {
	r.replicaStoresMu.RLock()
	defer r.replicaStoresMu.RUnlock()
	for _, assigned := range r.replicaStores {
		if assigned == storeID {
			return true
		}
	}
	return false
}

// Node runs a Store and serves its internal RPCs.
type Node struct {
	topicAdmin topicAdmin
	admission  writeAdmission
	clusterv1connect.UnimplementedPlacementServiceHandler
	clusterv1connect.UnimplementedTopologyAdminServiceHandler
	clusterv1connect.UnimplementedBackupAdminServiceHandler
	clusterv1connect.UnimplementedStoreBackupServiceHandler
	clusterv1connect.UnimplementedTransactionServiceHandler
	clusterv1connect.UnimplementedRaftTransportServiceHandler
	clusterv1connect.UnimplementedStoreMergeServiceHandler

	cfg                           config.Config
	catalog                       *catalog.Machine
	credentials                   *identity.Credentials
	txnRecovery                   recoveryState
	relayFailures                 atomic.Uint64
	relayHandoffs                 atomic.Uint64
	relayOldest                   atomic.Uint64
	messages                      messageSignals
	timestamps                    timestampWindow
	terminalResolutions           terminalResolutionSet
	privateAppliedTrial           *appliedTrialConfig
	storeJournal                  *consensus.StoreJournal
	ctx                           context.Context
	cancel                        context.CancelFunc
	fgCtx                         context.Context
	cancelFG                      context.CancelFunc
	worker                        sync.WaitGroup
	snapSlots                     chan struct{}
	snapSendSlots                 chan struct{}
	captureSlots                  chan struct{}
	snapshotStaging               string
	snapshotResume                *checkpoint.ResumeStore
	operations                    *Operations
	raftMetrics                   raftProposalMetrics
	raftReadyPersist              raftReadyPersistMetrics
	raftJournalWrites             raftJournalWriteMetrics
	storeWALMetrics               storeWALMetrics
	raftCheckpoint                raftCheckpointMetrics
	raftTransport                 raftTransportMetrics
	tarpMetrics                   telemetry.Tarp
	cachePool                     *tarp.CachePool
	appliedBackupHoldTs           atomic.Uint64
	inspection                    atomic.Bool
	forceLowSplitSpace            atomic.Bool
	splitSampler                  *splitSampler
	splitAssessing                atomic.Bool
	splitProbeBusy                atomic.Bool
	automaticBusy                 atomic.Bool
	automaticPlacementCursor      int
	automaticSplitCursor          int
	automaticNext                 time.Time
	leaderBalancing               atomic.Bool
	leaderBalanceTickOverride     time.Duration
	leaderBalanceHoldOverride     time.Duration
	leaderBalanceCooldownOverride time.Duration
	prewriteIntentWaitOverride    time.Duration
	shuttingDown                  atomic.Bool
	shutdownOnce                  sync.Once
	observedProtocolVersion       atomic.Uint32
	forceRemoteMergeExport        atomic.Bool
	mergeQuiesceBudgetOverride    time.Duration

	mergeQuiesceMu        sync.Mutex
	mergeQuiesceDeadlines map[string]time.Time
	automaticAges         automaticAges

	storeContactsMu sync.RWMutex
	storeContacts   map[uint64]time.Time

	mu                sync.RWMutex
	replicas          map[uint64]*raftReplica
	storePeers        map[uint64]*storePeer
	seedStores        []*storePeer
	catalogLeaderPeer atomic.Pointer[storePeer]
	closed            bool

	lifecycle   sync.Mutex
	assignments *tarp.DB
}

type storeIdentity struct {
	ClockUncertaintyMicros uint64
	Messaging              []byte
	Format                 int
	StoreID                uint64
	Incarnation            []byte
	Bootstrap              bool
}

type replicaAssignment struct {
	Format        int
	ReplicaID     uint64
	Initial       *cluster.ShardRoute
	Observed      *cluster.ShardRoute
	Seed          []byte // SHA-256 of the staged seed file or co-located seek seed, when present.
	SeededInPlace bool   // True when initialized directly via local Tarp seek without a flat seed file.
	Bootstrap     bool   // True for replicas provisioned at cluster creation.
	Joining       bool
	Ready         bool
	Retired       bool
}

var storeIdentityKey = []byte("identity")
var replicaAssignmentPrefix = []byte("replica/")

func Open(cfg config.Config, credentials *identity.Credentials) (*Node, error) {
	return OpenContext(context.Background(), cfg, credentials)
}

func OpenContext(startup context.Context, cfg config.Config, credentials *identity.Credentials) (_ *Node, err error) {
	return openNodeContext(startup, cfg, credentials, nil)
}

func openNodeContext(startup context.Context, cfg config.Config, credentials *identity.Credentials, trial *appliedTrialConfig) (_ *Node, err error) {
	var controller *identity.Credentials
	if cfg.SplitControllerTLS.CertFile != "" {
		controller, err = identity.Load(cfg.SplitControllerTLS, identity.SplitController(cfg.StoreID))
		if err != nil {
			return nil, fmt.Errorf("load automatic split controller credentials: %w", err)
		}
	}
	restore, err := prepareBootstrap(startup, &cfg)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.DataDir, 0700); err != nil {
		return nil, err
	}
	if cfg.TarpMemoryBudgetBytes < 0 {
		return nil, errors.New("HITCH_STORE_TARP_MEMORY_BUDGET_BYTES must be positive")
	}
	tarpBudget := cfg.TarpMemoryBudgetBytes
	if tarpBudget == 0 {
		tarpBudget = config.DefaultTarpMemoryBudgetBytes
	}
	cfg.TarpMemoryBudgetBytes = tarpBudget
	cachePool, err := tarp.NewCachePool(tarp.CachePoolOptions{
		TotalBudgetBytes: tarpBudget,
	})
	if err != nil {
		return nil, fmt.Errorf("create Tarp cache pool: %w", err)
	}
	staging := filepath.Join(cfg.DataDir, "checkpoint-staging")
	resumeStaging := filepath.Join(cfg.DataDir, "checkpoint-resume")
	ctx, cancel := context.WithCancel(context.Background())
	fgCtx, cancelFG := context.WithCancel(ctx)
	node := &Node{
		cfg: cfg, credentials: credentials, ctx: ctx, cancel: cancel, fgCtx: fgCtx, cancelFG: cancelFG, privateAppliedTrial: trial,
		cachePool: cachePool,
		replicas:  make(map[uint64]*raftReplica), storePeers: make(map[uint64]*storePeer), snapSlots: make(chan struct{}, 2),
		snapSendSlots: make(chan struct{}, 2), captureSlots: make(chan struct{}, 2), snapshotStaging: staging,
		snapshotResume: checkpoint.NewResumeStore(resumeStaging, checkpoint.DefaultMaxResumeSessions),
		storeContacts:  make(map[uint64]time.Time),
	}
	node.observedProtocolVersion.Store(catalog.DefaultProtocolVersion)
	if cfg.Messaging != nil {
		node.messages.init()
		node.messages.budget.init(cfg.Subscriptions)
	}
	node.tarpMetrics.SetSyncDelay(cfg.BenchmarkWALSyncDelay)
	node.tarpMetrics.SetCachePool(cachePool)
	if cfg.RecommendSplits {
		node.splitSampler = newSplitSampler(time.Now, splitWindowDuration)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, node.Close())
		}
	}()
	for _, id := range sortedIDs(cfg.SeedStores) {
		if err := node.registerStorePeer(&cluster.StoreEndpoint{StoreId: id, Origin: cfg.SeedStores[id]}); err != nil {
			return nil, err
		}
		if peer := node.storePeer(id); peer != nil {
			node.seedStores = append(node.seedStores, peer)
		}
	}
	assignmentsMetrics := node.tarpMetrics.Database("store", "assignments")
	node.assignments, err = tarp.Open(filepath.Join(cfg.DataDir, "assignments"), assignmentsMetrics.Options(tarp.Options{}))
	if err != nil {
		return nil, fmt.Errorf("open replica assignments: %w", err)
	}
	assignmentsMetrics.Track(node.assignments)
	if err := node.bindIdentity(startup); err != nil {
		return nil, err
	}
	node.storeJournal, err = consensus.OpenStoreJournalStriped(cfg.DataDir, cfg.SharedStoreJournal, cfg.StoreJournalStripes, node.tarpMetrics.Database("store", "journal"))
	if err != nil {
		return nil, err
	}
	node.storeJournal.SetObserver(node.storeWALMetrics.observer())
	if err := cleanCheckpointStages(staging); err != nil {
		return nil, err
	}
	if err := cleanCheckpointStages(resumeStaging); err != nil {
		return nil, err
	}
	if cfg.Bootstrap {
		if err := node.bootstrap(startup, restore); err != nil {
			return nil, err
		}
	}
	for item, err := range node.assignments.ScanPrefix(startup, replicaAssignmentPrefix) {
		if err != nil {
			return nil, err
		}
		record, err := decodeAssignment(item.Value)
		if err != nil {
			return nil, err
		}
		if !record.Retired && node.localReplica(record.Initial.Target.ShardId) == nil {
			if _, err := node.openShardReplica(record); err != nil {
				return nil, err
			}
		}
	}
	maintOpts := MaintenanceOptions{
		Suspended: func() bool {
			return node.inspection.Load() || node.isShuttingDown()
		},
	}
	if trial != nil && trial.maintenance != nil {
		override := *trial.maintenance
		if override.Suspended == nil {
			override.Suspended = maintOpts.Suspended
		}
		maintOpts = override
	}
	if trial != nil && trial.leaderBalance != nil {
		node.leaderBalanceTickOverride = trial.leaderBalance.Tick
		node.leaderBalanceHoldOverride = trial.leaderBalance.Hold
		node.leaderBalanceCooldownOverride = trial.leaderBalance.Cooldown
	}
	node.operations = node.StartMaintenance(maintOpts)
	node.startTopology()
	node.startRecovery()
	if node.cfg.Messaging != nil && node.cfg.RestoreBackupDir == "" {
		node.worker.Go(node.runRelay)
	}
	node.startLeaderBalancer()
	if controller != nil {
		node.startAutomaticController(controller)
	}
	return node, nil
}

func (n *Node) bindIdentity(ctx context.Context) error {
	raw, err := n.assignments.Get(storeIdentityKey)
	if err == nil {
		var stored storeIdentity
		if err := json.Unmarshal(raw, &stored); err != nil {
			return err
		}
		if stored.ClockUncertaintyMicros != n.cfg.ClockUncertaintyMicros || stored.Format != storeCompatibility || !bytes.Equal(stored.Messaging, n.cfg.Messaging.Fingerprint()) || stored.StoreID != n.cfg.StoreID ||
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
		ClockUncertaintyMicros: n.cfg.ClockUncertaintyMicros,
		Messaging:              n.cfg.Messaging.Fingerprint(),
		Format:                 storeCompatibility, StoreID: n.cfg.StoreID,
		Incarnation: n.cfg.Incarnation, Bootstrap: n.cfg.Bootstrap,
	}
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return n.assignments.Put(storeIdentityKey, data)
}

func (n *Node) discoverIncarnation(ctx context.Context) ([]byte, error) {
	for _, peer := range n.seedStores {
		query, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := peer.placement.LookupShard(query, connect.NewRequest(&cluster.LookupShardRequest{
			PhysicalKey: bytes.Clone(mvcc.MinPhysicalPosition),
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

func (n *Node) bootstrap(ctx context.Context, restore *backup.Verified) error {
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
	}{n.cfg.StoreID, n.cfg.Incarnation, n.cfg.SeedStores, n.cfg.InitialSplits})
	if err != nil {
		return err
	}
	voters := sortedIDs(n.cfg.SeedStores)
	endpoints := make([]*cluster.StoreEndpoint, 0, len(voters))
	replicas := make([]*cluster.ShardReplica, 0, len(voters))
	for _, id := range voters {
		endpoint := &cluster.StoreEndpoint{StoreId: id, Origin: n.cfg.SeedStores[id]}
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
	if restore != nil && !marked {
		if err := n.stageRestore(ctx, restore, routes); err != nil {
			return err
		}
	}
	n.catalog, err = catalog.Open(filepath.Join(n.cfg.DataDir, "catalog"), identity, marked, n.tarpMetrics.Database("catalog", "state"))
	if err != nil {
		return fmt.Errorf("open catalog: %w", err)
	}
	reopening, err := n.catalog.Bootstrapped()
	if err != nil {
		return err
	}
	if marked && !reopening {
		return errors.New("initialized Store has no catalog bootstrap marker")
	}
	n.catalog.ConfigureMessaging(n.cfg.Messaging)
	if err := n.catalog.BootstrapTopology(n.cfg.Incarnation, routes, endpoints); err != nil {
		return err
	}
	if restore != nil && !reopening {
		if err := n.catalog.BootstrapCut(restore.Manifest.Timestamp, restore.Topics.Registry); err != nil {
			return err
		}
	}

	catalogRoute := n.initialRoute(catalogGroupID, nil, replicas)
	local := &raftReplica{replicaID: n.cfg.StoreID, replicaStores: make(map[uint64]uint64)}
	local.route.Store(catalogRoute)
	if err := n.updateReplicaStores(local, catalogRoute); err != nil {
		return err
	}
	local.raft, err = consensus.Open(consensus.Config{
		ID: n.cfg.StoreID, InitialVoters: voters, Dir: filepath.Join(n.cfg.DataDir, "raft-1"), RequireExisting: reopening,
		Send:  func(messages []*raftpb.Message) { n.enqueue(catalogGroupID, messages) },
		Apply: n.privateAppliedTrial.apply(catalogGroupID, n.catalog.Apply),
		ApplyBatch: n.privateAppliedTrial.applyBatch(catalogGroupID, func(entries []consensus.CommittedEntry) ([][]byte, error) {
			batch := make([]catalog.BatchEntry, len(entries))
			for i, entry := range entries {
				batch[i] = catalog.BatchEntry{Index: entry.Index, Data: entry.Command}
			}
			return n.catalog.ApplyBatch(batch)
		}),
		Snapshot: n.catalog.Snapshot, Restore: n.catalog.Restore, RecoverApplied: n.catalog.Applied,
		SnapshotLimit:      maxCatalogSnapshot,
		ProposalTiming:     n.raftMetrics.observer(raftCatalog),
		ReadyPersistTiming: n.raftReadyPersist.observer(raftCatalog),
		JournalWriteTiming: n.raftJournalWrites.observer(raftCatalog),
		CheckpointTiming:   n.raftCheckpoint.observer(raftCatalog),
		JournalMetrics:     n.tarpMetrics.Database("catalog", "journal"),
		StoreJournal:       n.storeJournal,
	})
	if err != nil {
		return fmt.Errorf("open catalog Raft replica: %w", err)
	}
	n.mu.Lock()
	n.replicas[catalogGroupID] = local
	n.mu.Unlock()
	for _, route := range routes {
		id := route.Target.ShardId
		record, err := n.loadAssignment(id)
		if err != nil {
			return err
		}
		if record == nil {
			record = &replicaAssignment{
				Format: storeCompatibility, ReplicaID: n.cfg.StoreID,
				Initial: route, Observed: route, Bootstrap: true, Ready: reopening,
			}
			if err := n.saveAssignment(record); err != nil {
				return err
			}
		}
		if !record.Retired {
			if _, err := n.openShardReplica(record); err != nil {
				return err
			}
		}
	}
	if !reopening {
		if err := n.catalog.MarkBootstrapped(); err != nil {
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

func (n *Node) localReplica(groupID uint64) *raftReplica {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.replicas[groupID]
}

func (n *Node) localReplicas() []*raftReplica {
	n.mu.RLock()
	defer n.mu.RUnlock()
	replicas := make([]*raftReplica, 0, len(n.replicas))
	for _, id := range sortedIDs(n.replicas) {
		replicas = append(replicas, n.replicas[id])
	}
	return replicas
}

func (n *Node) storePeer(storeID uint64) *storePeer {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.storePeers[storeID]
}

func (n *Node) catalogSeedStores() []*storePeer {
	return slices.Clone(n.seedStores)
}

func (n *Node) registerStorePeer(endpoint *cluster.StoreEndpoint) error {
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
	if existing := n.storePeers[endpoint.StoreId]; existing != nil {
		if existing.origin != origin {
			return fmt.Errorf("Store %d already has a different origin", endpoint.StoreId)
		}
		return nil
	}
	peer := newStorePeer(n.credentials, endpoint.StoreId, origin, n.cfg.BenchmarkNetworkRTT, n.cfg.PeerPolicy())
	n.storePeers[endpoint.StoreId] = peer
	n.startStorePeer(peer)
	return nil
}

func (n *Node) updateRoutePeers(route *cluster.ShardRoute) error {
	if err := n.validateRoute(route); err != nil {
		return err
	}
	for _, replica := range route.Replicas {
		if err := n.registerStorePeer(replica.Store); err != nil {
			return err
		}
	}
	if local := n.localReplica(route.Target.ShardId); local != nil {
		return n.updateReplicaStores(local, route)
	}
	return nil
}

func (n *Node) validateRoute(route *cluster.ShardRoute) error {
	target := route.GetTarget()
	if target.GetShardId() == 0 || target.GetRangeEpoch() == 0 || target.GetMembershipVersion() == 0 ||
		!bytes.Equal(target.GetClusterIncarnation(), n.cfg.Incarnation) || len(route.GetReplicas()) == 0 {
		return errors.New("invalid local Raft replica assignment")
	}
	if target.ShardId != catalogGroupID {
		bounds := route.GetRange()
		if bounds == nil || (bounds.Start != nil && !mvcc.ValidPhysicalPosition(bounds.Start)) ||
			(bounds.End != nil && !mvcc.ValidPhysicalPosition(bounds.End)) ||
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

func (n *Node) updateReplicaStores(local *raftReplica, route *cluster.ShardRoute) error {
	local.replicaStoresMu.Lock()
	defer local.replicaStoresMu.Unlock()
	for _, replica := range route.Replicas {
		old := local.replicaStores[replica.ReplicaId]
		if old != 0 && old != replica.Store.StoreId {
			return fmt.Errorf("replica %d cannot change its assigned Store", replica.ReplicaId)
		}
	}
	for _, replica := range route.Replicas {
		local.replicaStores[replica.ReplicaId] = replica.Store.StoreId
	}
	return nil
}

func findReplicaAssignment(route *cluster.ShardRoute, storeID uint64) *cluster.ShardReplica {
	for _, replica := range route.GetReplicas() {
		if replica.GetStore().GetStoreId() == storeID {
			return replica
		}
	}
	return nil
}

func (n *Node) assignShardReplicaSeeded(parent *raftReplica, route *cluster.ShardRoute) (*raftReplica, uint64, error) {
	n.lifecycle.Lock()
	defer n.lifecycle.Unlock()
	if parent == nil || parent.shardState == nil {
		return nil, 0, errors.New("co-located parent replica is not available")
	}
	if err := n.updateRoutePeers(route); err != nil {
		return nil, 0, err
	}
	id := route.GetTarget().GetShardId()
	replica := findReplicaAssignment(route, n.cfg.StoreID)
	if id <= catalogGroupID || replica == nil || replica.Learner {
		return nil, 0, errors.New("replica is not assigned as a seeded split child")
	}
	record, err := n.loadAssignment(id)
	if err != nil {
		return nil, 0, err
	}
	switch {
	case record != nil && record.Retired && replica.ReplicaId <= record.ReplicaID:
		return nil, 0, errors.New("replica assignment is retired")
	case record != nil && !record.Retired:
		if record.ReplicaID != replica.ReplicaId || record.Joining || len(record.Seed) != sha256.Size {
			return nil, 0, errors.New("replica has a different durable assignment")
		}
		if live := n.localReplica(id); live != nil {
			return live, 0, nil
		}
		local, err := n.openShardReplica(record)
		return local, 0, err
	}

	dataDir := filepath.Join(n.cfg.DataDir, fmt.Sprintf("state-%d-replica-%d", id, replica.ReplicaId))
	if err := os.RemoveAll(dataDir); err != nil {
		return nil, 0, err
	}
	data, err := mvcc.Open(dataDir, route.Target, route.Range, n.tarpMetrics.Database("data", "state"))
	if err != nil {
		return nil, 0, fmt.Errorf("open shard %d data: %w", id, err)
	}
	digest, seedBytes, err := parent.shardState.SeedSplitChild(n.ctx, route, data, func(w io.Writer) io.Writer {
		return n.paceWriter(n.ctx, w)
	})
	closeErr := data.Close()
	if err = errors.Join(err, closeErr); err != nil {
		_ = os.RemoveAll(dataDir)
		return nil, 0, err
	}
	if err := n.checkSplitSpace(seedBytes); err != nil {
		_ = os.RemoveAll(dataDir)
		return nil, 0, err
	}
	record = &replicaAssignment{
		Format:        storeCompatibility,
		ReplicaID:     replica.ReplicaId,
		Initial:       proto.CloneOf(route),
		Observed:      proto.CloneOf(route),
		Seed:          digest[:],
		SeededInPlace: true,
	}
	if err := n.saveAssignment(record); err != nil {
		_ = os.RemoveAll(dataDir)
		return nil, 0, err
	}
	local, err := n.openShardReplica(record)
	return local, seedBytes, err
}

func (n *Node) assignShardReplica(route *cluster.ShardRoute, seeded *checkpoint.Artifact, joining bool) (*raftReplica, error) {
	n.lifecycle.Lock()
	defer n.lifecycle.Unlock()
	if err := n.updateRoutePeers(route); err != nil {
		return nil, err
	}
	id := route.Target.ShardId
	replica := findReplicaAssignment(route, n.cfg.StoreID)
	if id == catalogGroupID || replica == nil || joining != replica.Learner ||
		(joining && seeded != nil) || (!joining && seeded == nil) {
		return nil, errors.New("replica is not assigned as a joining learner or seeded child")
	}
	var digest [32]byte
	if seeded != nil {
		if seeded.Size > mvcc.MaxSplitSeedBytes {
			return nil, mvcc.ErrSplitSeedTooLarge
		}
		file, err := seeded.Open()
		if err != nil {
			return nil, err
		}
		seedRoute, err := mvcc.SnapshotRouteFrom(file)
		if err = errors.Join(err, file.Close()); err != nil {
			return nil, err
		}
		if !proto.Equal(seedRoute.Target, route.Target) || !proto.Equal(seedRoute.Range, route.Range) {
			return nil, errors.New("split seed does not match the assigned range")
		}
		digest = seeded.Sum
	}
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
		if live := n.localReplica(id); live != nil {
			return live, nil
		}
		return n.openShardReplica(record)
	default:
		record = &replicaAssignment{
			Format: storeCompatibility, ReplicaID: replica.ReplicaId,
			Initial: proto.CloneOf(route), Observed: proto.CloneOf(route), Joining: joining,
		}
		if seeded != nil {
			record.Seed = digest[:]
			if err := seeded.Commit(n.seedPath(record)); err != nil {
				return nil, err
			}
		}
		if err := n.saveAssignment(record); err != nil {
			return nil, err
		}
		return n.openShardReplica(record)
	}
}

func (n *Node) openShardReplica(record *replicaAssignment) (_ *raftReplica, err error) {
	route := record.Initial
	id := route.Target.ShardId
	if err := n.updateRoutePeers(route); err != nil {
		return nil, err
	}
	if err := n.updateRoutePeers(record.Observed); err != nil {
		return nil, err
	}
	assigned := findReplicaAssignment(route, n.cfg.StoreID)
	if assigned == nil || assigned.ReplicaId != record.ReplicaID {
		return nil, errors.New("replica assignment does not belong to the local Store")
	}
	name := fmt.Sprint(id)
	if !record.Bootstrap {
		name = fmt.Sprintf("%d-replica-%d", id, record.ReplicaID)
	}
	dataDir := filepath.Join(n.cfg.DataDir, "state-"+name)
	openState := mvcc.Open
	if record.Ready || record.SeededInPlace {
		openState = mvcc.OpenExisting
	}
	data, err := openState(dataDir, route.Target, route.Range, n.tarpMetrics.Database("data", "state"))
	if err != nil {
		return nil, fmt.Errorf("open shard %d data: %w", id, err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, data.Close())
		}
	}()
	if err := data.ConfigureMessaging(n.cfg.Messaging); err != nil {
		return nil, err
	}
	var leadershipChanged func()
	if n.cfg.Messaging != nil {
		data.ObserveMessages(n.messages.applied)
		data.ObserveTopics(n.messages.changedTopic)
		leadershipChanged = func() { n.messages.leadershipChanged(id) }
	}
	if len(record.Seed) != 0 && !record.Ready {
		if record.SeededInPlace {
			ok, err := data.HasSeedDigest([32]byte(record.Seed))
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, errors.New("co-located split child seed digest is missing")
			}
		} else {
			seed, err := os.Open(n.seedPath(record))
			if err != nil {
				return nil, err
			}
			err = data.RestoreFrom(n.ctx, 0, n.paceReader(n.ctx, seed), [32]byte(record.Seed))
			if err = errors.Join(err, seed.Close()); err != nil {
				return nil, fmt.Errorf("restore staged shard seed: %w", err)
			}
		}
	}

	var voters []uint64
	if !record.Joining {
		for _, replica := range route.Replicas {
			voters = append(voters, replica.ReplicaId)
		}
	}
	local := &raftReplica{shardState: data, replicaID: record.ReplicaID, joining: record.Joining, replicaStores: make(map[uint64]uint64)}
	data.EnablePersistence()
	local.onePhase.init(n, local)
	local.route.Store(proto.CloneOf(record.Observed))
	if err := n.updateReplicaStores(local, route); err != nil {
		return nil, err
	}
	if err := n.updateReplicaStores(local, record.Observed); err != nil {
		return nil, err
	}
	local.raft, err = consensus.Open(consensus.Config{
		LeadershipChanged: leadershipChanged,
		ID:                record.ReplicaID, InitialVoters: voters, Dir: filepath.Join(n.cfg.DataDir, "raft-"+name),
		RequireExisting: record.Ready, Send: func(messages []*raftpb.Message) { n.enqueue(id, messages) },
		Apply: n.privateAppliedTrial.apply(id, data.Apply),
		ApplyBatch: n.privateAppliedTrial.applyBatch(id, func(entries []consensus.CommittedEntry) ([][]byte, error) {
			batch := make([]mvcc.BatchEntry, len(entries))
			for i, entry := range entries {
				batch[i] = mvcc.BatchEntry{Index: entry.Index, Data: entry.Command}
			}
			return data.ApplyBatch(batch)
		}),
		CaptureSlots: n.captureSlots,
		PinCheckpoint: func(index uint64) (consensus.CheckpointPin, error) {
			pin, err := data.PinCheckpoint(index)
			if err != nil {
				return nil, err
			}
			return pacedCheckpointPin{node: n, pin: pin}, nil
		},
		PrepareRestore: func(ctx context.Context, index uint64, r io.Reader, digest [32]byte) (consensus.PreparedRestore, error) {
			staged, err := data.PrepareRestore(ctx, index, n.paceReader(ctx, r), digest)
			if err != nil {
				return nil, err
			}
			return staged, nil
		},
		FlushApplied:       data.FlushApplied,
		RecoverApplied:     func() (uint64, error) { return data.Applied(), nil },
		ProposalTiming:     n.raftMetrics.observer(raftShard),
		ReadyPersistTiming: n.raftReadyPersist.observer(raftShard),
		JournalWriteTiming: n.raftJournalWrites.observer(raftShard),
		CheckpointTiming:   n.raftCheckpoint.observer(raftShard),
		CheckpointSize:     func(size uint64) { n.raftCheckpoint.size(raftShard, consensus.CheckpointCapture, size) },
		JournalMetrics:     n.tarpMetrics.Database("data", "journal"),
		StoreJournal:       n.storeJournal,
	})
	if err != nil {
		return nil, fmt.Errorf("open Raft replica for shard %d: %w", id, err)
	}
	if !record.Ready {
		record.Ready = true
		if err := n.saveAssignment(record); err != nil {
			return nil, errors.Join(err, local.raft.Close())
		}
	}
	if len(record.Seed) != 0 {
		// The initialized application and journal now own the durable seed.
		_ = os.Remove(n.seedPath(record))
	}
	n.mu.Lock()
	n.replicas[id] = local
	n.mu.Unlock()
	return local, nil
}

type pacedCheckpointPin struct {
	node *Node
	pin  *mvcc.CheckpointPin
}

func (p pacedCheckpointPin) Write(ctx context.Context, w io.Writer) error {
	return p.pin.Write(ctx, p.node.paceWriter(ctx, w))
}

func (p pacedCheckpointPin) Close() error { return p.pin.Close() }

func (n *Node) paceWriter(ctx context.Context, w io.Writer) io.Writer {
	if n == nil || n.operations == nil {
		return w
	}
	return n.operations.paceWriter(ctx, w)
}

func (n *Node) paceReader(ctx context.Context, r io.Reader) io.Reader {
	if n == nil || n.operations == nil {
		return r
	}
	return n.operations.paceReader(ctx, r)
}

func (n *Node) ObserveRoute(route *cluster.ShardRoute) error {
	n.lifecycle.Lock()
	defer n.lifecycle.Unlock()
	if err := n.updateRoutePeers(route); err != nil {
		return err
	}
	id := route.Target.ShardId
	current := n.localReplica(id)
	if id == catalogGroupID || current == nil {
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
	replica := findReplicaAssignment(route, n.cfg.StoreID)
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
	if id == catalogGroupID || record.ReplicaID != replicaID || record.Retired {
		return nil
	}
	record.Retired = true
	if err := n.saveAssignment(record); err != nil {
		return err
	}
	n.mu.Lock()
	local := n.replicas[id]
	delete(n.replicas, id)
	n.mu.Unlock()
	if local != nil {
		local.onePhase.stop()
		_ = n.snapshotResume.PruneShard(id)
		return errors.Join(local.raft.Close(), local.shardState.Close())
	}
	_ = n.snapshotResume.PruneShard(id)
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
	if record.Format != assignmentFormat || record.ReplicaID == 0 || record.Initial.GetTarget().GetShardId() <= catalogGroupID ||
		record.Observed.GetTarget().GetShardId() != record.Initial.Target.ShardId || (len(record.Seed) != 0 && len(record.Seed) != sha256.Size) {
		return nil, errors.New("invalid replica assignment record")
	}
	return &record, nil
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

type nodeShutdownInterceptor struct {
	node *Node
}

func (n *Node) shutdownInterceptor() connect.Interceptor {
	return nodeShutdownInterceptor{node: n}
}

func (i nodeShutdownInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		n := i.node
		isRaft := strings.HasPrefix(req.Spec().Procedure, "/"+clusterv1connect.RaftTransportServiceName+"/")
		watchCtx := n.fgCtx
		if watchCtx == nil || isRaft {
			watchCtx = n.ctx
		}
		if (!isRaft && n.isShuttingDown()) || (watchCtx != nil && watchCtx.Err() != nil) {
			return nil, rpcError(connect.CodeUnavailable, "Store is shutting down")
		}
		if watchCtx == nil {
			return next(ctx, req)
		}
		reqCtx, reqCancel := context.WithCancel(ctx)
		stop := context.AfterFunc(watchCtx, reqCancel)
		defer func() {
			stop()
			reqCancel()
		}()
		resp, err := next(reqCtx, req)
		if err != nil && ctx.Err() == nil && n.isShuttingDown() && connect.CodeOf(err) == connect.CodeCanceled {
			return nil, rpcError(connect.CodeUnavailable, "Store is shutting down")
		}
		return resp, err
	}
}

func (i nodeShutdownInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

func (i nodeShutdownInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		n := i.node
		isRaft := strings.HasPrefix(conn.Spec().Procedure, "/"+clusterv1connect.RaftTransportServiceName+"/")
		watchCtx := n.fgCtx
		if watchCtx == nil || isRaft {
			watchCtx = n.ctx
		}
		if (!isRaft && n.isShuttingDown()) || (watchCtx != nil && watchCtx.Err() != nil) {
			return rpcError(connect.CodeUnavailable, "Store is shutting down")
		}
		if watchCtx == nil {
			return next(ctx, conn)
		}
		reqCtx, reqCancel := context.WithCancel(ctx)
		stop := context.AfterFunc(watchCtx, reqCancel)
		defer func() {
			stop()
			reqCancel()
		}()
		err := next(reqCtx, conn)
		if err != nil && ctx.Err() == nil && n.isShuttingDown() && connect.CodeOf(err) == connect.CodeCanceled {
			return rpcError(connect.CodeUnavailable, "Store is shutting down")
		}
		return err
	}
}

func (n *Node) Handler() http.Handler {
	mux := http.NewServeMux()
	var interceptors []connect.Interceptor
	if n.operations != nil {
		interceptors = append(interceptors, n.operations.Interceptor())
		mux.Handle("/metrics", n.operations.MetricsHandler())
	}
	interceptors = append(interceptors, n.shutdownInterceptor())
	limits := []connect.HandlerOption{
		connect.WithCodec(pooledProtoCodec{}),
		connect.WithCompressMinBytes(minCompressResponseBytes),
		connect.WithReadMaxBytes(maxInternal),
		connect.WithSendMaxBytes(maxInternal),
		connect.WithInterceptors(interceptors...),
	}
	mux.Handle(clusterv1connect.NewPlacementServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewTopologyAdminServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewSnapshotServiceHandler(n, limits...))
	mux.HandleFunc("POST "+snapshotCheckPath, n.serveSnapshotCheck)
	mux.HandleFunc("POST "+readCutPath, n.serveReadCut)
	mux.Handle(clusterv1connect.NewBackupAdminServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewStoreBackupServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewStoreKVServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewMessagingServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewAssignmentServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewTopicAdminServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewTopicMetadataServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewAssignmentWatchServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewAssignmentBatchServiceHandler(n, append(limits, connect.WithSendMaxBytes(assignmentReplyBytes))...))
	mux.Handle(clusterv1connect.NewSubscriptionSetServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewStoreMergeServiceHandler(n, limits...))
	mux.Handle(clusterv1connect.NewTransactionServiceHandler(n, limits...))
	raftLimits := append(slices.Clone(limits), connect.WithConditionalHandlerOptions(func(spec connect.Spec) []connect.HandlerOption {
		if spec.Procedure == clusterv1connect.RaftTransportServiceInstallSnapshotProcedure {
			return []connect.HandlerOption{connect.WithReadMaxBytes(snapshotFrame)}
		}
		return nil
	}))
	mux.Handle(clusterv1connect.NewRaftTransportServiceHandler(n, raftLimits...))
	mux.Handle(adminv1connect.NewCredentialAdminServiceHandler(n, limits...))
	mux.HandleFunc("POST "+splitCapacityPath, n.serveSplitCapacity)
	mux.HandleFunc("GET "+backup.InspectionLayoutPath, n.inspectRestoreLayout)
	mux.HandleFunc("POST "+backup.InspectionDigestPath, n.inspectRestoreDigest)
	mux.HandleFunc("POST "+splitRecommendationPath, n.inspectSplitRecommendation)
	mux.HandleFunc("POST "+splitProbePath, n.inspectSplitProbe)
	mux.HandleFunc("GET "+automaticPolicyPath, n.serveAutomaticPolicy)
	mux.HandleFunc("POST "+automaticPolicyPath, n.serveAutomaticPolicy)
	mux.HandleFunc("POST "+automaticStatusPath, n.serveAutomaticStatus)
	mux.HandleFunc("GET "+automaticStatusPath, n.serveAutomaticStatus)
	mux.HandleFunc("POST "+automaticTickPath, n.serveAutomaticTick)
	mux.HandleFunc("POST "+automaticAssessmentPath, n.serveAutomaticAssessment)
	mux.HandleFunc("POST "+automaticMergeTelemetryPath, n.serveAutomaticMergeTelemetry)
	mux.HandleFunc("POST "+automaticFencePath, n.serveAutomaticFence)
	mux.HandleFunc("POST "+phaseFloorPath, n.servePhaseFloor)
	mux.HandleFunc("GET "+leaderBalancePath, n.serveOperatorBalanceLeaders)
	mux.HandleFunc("POST "+leaderBalancePath, n.serveOperatorBalanceLeaders)
	mux.HandleFunc("POST "+internalLeaderBalancePath, n.serveInternalLeaderBalance)
	policy := n.cfg.PeerPolicy()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		caller, err := identity.Peer(r.TLS)
		if err != nil {
			http.Error(w, "authenticated Hitch identity required", http.StatusUnauthorized)
			return
		}
		// Peers must run the same deterministic publication policy before
		// exchanging replicated commands or proving a source retirement.
		if caller.Role == identity.StoreRole && r.Header.Get(policyHeader) != policy {
			http.Error(w, "Store policy mismatch", http.StatusForbidden)
			return
		}
		if r.URL.Path == "/metrics" && caller.Role != identity.OperatorRole {
			http.Error(w, "operator role required", http.StatusForbidden)
			return
		}
		ctx := context.WithValue(r.Context(), callerIdentityKey{}, caller)
		if r.URL.Path == clusterv1connect.AssignmentWatchServiceWatchAssignmentsProcedure || r.URL.Path == clusterv1connect.MessagingServiceSubscribeProcedure || r.URL.Path == clusterv1connect.SubscriptionSetServiceSubscribeManyProcedure {
			ctx = context.WithValue(ctx, streamWriterKey{}, http.NewResponseController(w))
		}
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
}

// AcceptingRPCs reports local foreground admission independently of Raft
// leadership, quorum, or the availability of any particular shard.
func (n *Node) AcceptingRPCs() bool {
	return !n.isShuttingDown() && (n.fgCtx == nil || n.fgCtx.Err() == nil)
}

func (n *Node) isShuttingDown() bool {
	return n.shuttingDown.Load() || (n.ctx != nil && n.ctx.Err() != nil)
}

const maxBalancedShutdownLag = 64

type shutdownCandidate struct {
	replicaID     uint64
	storeID       uint64
	replicate     bool
	caughtUp      bool
	match         uint64
	dataAssigned  int
	totalAssigned int
}

func replicaGroupID(r *raftReplica) uint64 {
	if r == nil {
		return 0
	}
	if r.shardState == nil {
		return catalogGroupID
	}
	return r.route.Load().GetTarget().GetShardId()
}

func replicaStoreID(r *raftReplica, replicaID uint64) uint64 {
	if r != nil {
		if storeID := r.storeForReplica(replicaID); storeID != 0 {
			return storeID
		}
	}
	return replicaID
}

func selectShutdownTransferee(state raft.Status, r *raftReplica, localReplicaID, localStoreID uint64, dataAssignedByStore, totalAssignedByStore map[uint64]int) (uint64, uint64) {
	voters := state.Config.Voters.IDs()
	var maxMatch uint64
	for id := range voters {
		if id == 0 || id == localReplicaID {
			continue
		}
		pr, ok := state.Progress[id]
		if !ok || pr.IsLearner || !pr.RecentActive {
			continue
		}
		if pr.Match > maxMatch {
			maxMatch = pr.Match
		}
	}
	var candidates []shutdownCandidate
	for id := range voters {
		if id == 0 || id == localReplicaID {
			continue
		}
		pr, ok := state.Progress[id]
		if !ok || pr.IsLearner || !pr.RecentActive {
			continue
		}
		storeID := replicaStoreID(r, id)
		replicate := pr.State == tracker.StateReplicate
		caughtUp := replicate && (maxMatch-pr.Match <= maxBalancedShutdownLag)
		candidates = append(candidates, shutdownCandidate{
			replicaID:     id,
			storeID:       storeID,
			replicate:     replicate,
			caughtUp:      caughtUp,
			match:         pr.Match,
			dataAssigned:  dataAssignedByStore[storeID],
			totalAssigned: totalAssignedByStore[storeID],
		})
	}
	if len(candidates) == 0 {
		return 0, 0
	}
	slices.SortFunc(candidates, func(a, b shutdownCandidate) int {
		if a.storeID != b.storeID {
			return cmp.Compare(a.storeID, b.storeID)
		}
		return cmp.Compare(a.replicaID, b.replicaID)
	})
	groupID := replicaGroupID(r)
	isCatalog := groupID == catalogGroupID
	start := int((groupID + localStoreID) % uint64(len(candidates)))
	best := candidates[start]
	for i := 1; i < len(candidates); i++ {
		cand := candidates[(start+i)%len(candidates)]
		if shutdownCandidateBetter(cand, best, isCatalog) {
			best = cand
		}
	}
	return best.replicaID, best.storeID
}

func shutdownCandidateBetter(cand, best shutdownCandidate, isCatalog bool) bool {
	compareLoad := func() bool {
		if !isCatalog && cand.dataAssigned != best.dataAssigned {
			return cand.dataAssigned < best.dataAssigned
		}
		if cand.totalAssigned != best.totalAssigned {
			return cand.totalAssigned < best.totalAssigned
		}
		return cand.dataAssigned < best.dataAssigned
	}
	if cand.caughtUp != best.caughtUp {
		return cand.caughtUp
	}
	if cand.caughtUp {
		return compareLoad()
	}
	if cand.replicate != best.replicate {
		return cand.replicate
	}
	if cand.match != best.match {
		return cand.match > best.match
	}
	return compareLoad()
}

func (n *Node) evacuateLeadership(budget time.Duration) {
	if n.ctx == nil || n.ctx.Err() != nil || budget <= 0 {
		return
	}
	ctx, cancel := context.WithTimeout(n.ctx, budget)
	defer cancel()
	replicas := n.localReplicas()
	slices.SortFunc(replicas, func(a, b *raftReplica) int {
		aID := replicaGroupID(a)
		bID := replicaGroupID(b)
		aCatalog := aID == catalogGroupID
		bCatalog := bID == catalogGroupID
		if aCatalog != bCatalog {
			if aCatalog {
				return 1
			}
			return -1
		}
		return cmp.Compare(aID, bID)
	})
	dataAssignedByStore := make(map[uint64]int)
	totalAssignedByStore := make(map[uint64]int)
	for _, r := range replicas {
		if r == nil || r.raft == nil {
			continue
		}
		if lead := r.raft.Leader(); lead != 0 && lead != r.replicaID {
			if storeID := replicaStoreID(r, lead); storeID != 0 {
				totalAssignedByStore[storeID]++
				if replicaGroupID(r) != catalogGroupID {
					dataAssignedByStore[storeID]++
				}
			}
		}
	}
	var leaders []*raftReplica
	for _, r := range replicas {
		if r == nil || r.raft == nil || !r.raft.IsLeader() {
			continue
		}
		state, err := r.raft.Status(ctx)
		if err != nil {
			continue
		}
		targetReplicaID, targetStoreID := selectShutdownTransferee(state, r, r.replicaID, n.cfg.StoreID, dataAssignedByStore, totalAssignedByStore)
		if targetReplicaID == 0 {
			continue
		}
		if err := r.raft.TransferLeader(ctx, targetReplicaID); err == nil {
			totalAssignedByStore[targetStoreID]++
			if replicaGroupID(r) != catalogGroupID {
				dataAssignedByStore[targetStoreID]++
			}
			leaders = append(leaders, r)
		}
	}
	if len(leaders) == 0 {
		return
	}
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		handedOff := true
		for _, r := range leaders {
			lead := r.raft.Leader()
			if lead == 0 || lead == r.replicaID {
				handedOff = false
				break
			}
		}
		if handedOff {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (n *Node) stopServing() {
	n.shuttingDown.Store(true)
	n.mu.Lock()
	n.closed = true
	n.mu.Unlock()
	if n.cancelFG != nil {
		n.cancelFG()
	}
	n.cancel()
}

// BeginShutdown evacuates local Raft leadership to live peers, stops outbound
// Raft heartbeats, and unblocks in-flight RPCs before HTTP server drain closes
// inbound Raft transport.
func (n *Node) BeginShutdown() {
	n.shutdownOnce.Do(func() {
		n.shuttingDown.Store(true)
		fgTimer := time.AfterFunc(120*time.Millisecond, func() {
			if n.cancelFG != nil {
				n.cancelFG()
			}
		})
		n.evacuateLeadership(450 * time.Millisecond)
		fgTimer.Stop()
		if n.cancelFG != nil {
			n.cancelFG()
		}
		n.stopServing()
		n.timestamps.stop()
		for _, replica := range n.localReplicas() {
			replica.onePhase.stop()
		}
		if n.cfg.ResolveTerminalIntentsOnRead || n.cfg.BatchTerminalResolution {
			n.terminalResolutions.stop()
		}
	})
}

func (n *Node) Close() error {
	n.stopServing()
	n.timestamps.stop()
	for _, replica := range n.localReplicas() {
		replica.onePhase.stop()
	}
	if n.cfg.ResolveTerminalIntentsOnRead || n.cfg.BatchTerminalResolution {
		n.terminalResolutions.stop()
	}
	n.worker.Wait()
	n.lifecycle.Lock()
	defer n.lifecycle.Unlock()
	var failures []error
	if n.snapshotResume != nil {
		failures = append(failures, n.snapshotResume.Close())
	}
	for _, replica := range n.localReplicas() {
		if replica.raft != nil {
			failures = append(failures, replica.raft.Close())
		}
		if replica.shardState != nil {
			failures = append(failures, replica.shardState.Close())
		}
	}
	if n.storeJournal != nil {
		failures = append(failures, n.storeJournal.Close())
	}
	if n.catalog != nil {
		failures = append(failures, n.catalog.Close())
	}
	if n.assignments != nil {
		failures = append(failures, n.tarpMetrics.Database("store", "assignments").Close(n.assignments))
		n.assignments = nil
	}
	if n.cachePool != nil {
		n.cachePool.Close()
	}
	return errors.Join(failures...)
}

// CachePoolMetrics returns a point-in-time snapshot of this Store's shared Tarp
// clean value and B+tree page cache pool.
func (n *Node) CachePoolMetrics() tarp.CachePoolMetrics {
	if n == nil || n.cachePool == nil {
		return tarp.CachePoolMetrics{}
	}
	return n.cachePool.Metrics()
}

type callerIdentityKey struct{}

// Bind authorization to the verified TLS peer before routing, pinning or
// proposing a command. Never derive the caller from a transaction or token.
func (n *Node) permitSpace(ctx context.Context, name string, roles ...identity.Role) (identity.Identity, error) {
	who, err := permit(ctx, roles...)
	if err != nil {
		return identity.Identity{}, err
	}
	if !mvcc.ValidKeyspace(name) {
		return identity.Identity{}, rpcError(connect.CodeInvalidArgument, "invalid Keyspace")
	}
	if !n.cfg.KeyspaceGrants.Allows(who, name) {
		return identity.Identity{}, rpcError(connect.CodePermissionDenied, "Keyspace access denied")
	}
	return who, nil
}

func permit(ctx context.Context, roles ...identity.Role) (identity.Identity, error) {
	caller, ok := ctx.Value(callerIdentityKey{}).(identity.Identity)
	if !ok || !slices.Contains(roles, caller.Role) {
		return identity.Identity{}, connect.NewError(connect.CodePermissionDenied, errors.New("caller role is not permitted"))
	}
	return caller, nil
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
	case errors.Is(err, consensus.ErrBusy), errors.Is(err, errPrewriteLatchFull):
		return connect.NewError(connect.CodeResourceExhausted, err)
	default:
		return connect.NewError(connect.CodeUnavailable, err)
	}
}

func routeFor(local *raftReplica) *cluster.ShardRoute {
	return local.Route()
}

func (n *Node) allocate(ctx context.Context) (uint64, error) {
	return n.allocateRange(ctx, 1, 0)
}

func (n *Node) allocateRange(ctx context.Context, count uint32, minAfter uint64) (uint64, error) {
	if count == 0 {
		count = 1
	}
	local := n.localReplica(catalogGroupID)
	var leaderStoreID uint64
	if local != nil {
		if local.raft.IsLeader() {
			first, err := n.allocateLocalRange(ctx, uint64(count), minAfter)
			if err == nil || connect.CodeOf(err) == connect.CodeInvalidArgument || connect.CodeOf(err) == connect.CodeResourceExhausted {
				return first, err
			}
			if ctx.Err() != nil {
				return 0, err
			}
		}
		leaderStoreID = local.storeForReplica(local.raft.Leader())
	}
	var failure error
	var triedPeer *storePeer
	if peer := n.storePeer(leaderStoreID); peer != nil && leaderStoreID != n.cfg.StoreID {
		triedPeer = peer
		ts, err := n.allocatePeerRange(ctx, peer, count, minAfter)
		if err == nil {
			n.catalogLeaderPeer.Store(peer)
			return ts, nil
		}
		if connect.CodeOf(err) == connect.CodeInvalidArgument || connect.CodeOf(err) == connect.CodeResourceExhausted {
			return 0, err
		}
		failure = err
	}
	if cached := n.catalogLeaderPeer.Load(); cached != nil && cached != triedPeer && cached.storeID != n.cfg.StoreID {
		ts, err := n.allocatePeerRange(ctx, cached, count, minAfter)
		if err == nil {
			return ts, nil
		}
		n.catalogLeaderPeer.CompareAndSwap(cached, nil)
		if connect.CodeOf(err) == connect.CodeInvalidArgument || connect.CodeOf(err) == connect.CodeResourceExhausted {
			return 0, err
		}
		failure = errors.Join(failure, err)
		triedPeer = cached
	}
	for _, peer := range n.catalogSeedStores() {
		if peer == triedPeer || peer.storeID == leaderStoreID || peer.storeID == n.cfg.StoreID {
			continue
		}
		ts, err := n.allocatePeerRange(ctx, peer, count, minAfter)
		if err == nil {
			n.catalogLeaderPeer.Store(peer)
			return ts, nil
		}
		if connect.CodeOf(err) == connect.CodeInvalidArgument || connect.CodeOf(err) == connect.CodeResourceExhausted {
			return 0, err
		}
		failure = errors.Join(failure, err)
	}
	if local != nil && failure == nil {
		first, err := n.allocateLocalRange(ctx, uint64(count), minAfter)
		if err == nil || connect.CodeOf(err) == connect.CodeInvalidArgument || connect.CodeOf(err) == connect.CodeResourceExhausted {
			return first, err
		}
		failure = err
	}
	if failure == nil {
		failure = errors.New("catalog is unavailable")
	}
	return 0, proposalError(failure)
}

func (n *Node) allocatePeer(ctx context.Context, peer *storePeer) (uint64, error) {
	return n.allocatePeerRange(ctx, peer, 1, 0)
}

func (n *Node) allocatePeerRange(ctx context.Context, peer *storePeer, count uint32, minAfter uint64) (_ uint64, err error) {
	if count == 0 {
		count = 1
	}
	finish := n.operations.startTimestampRequest(ctx, "peer")
	defer func() { finish(err) }()
	req := &cluster.AllocateTimestampRequest{MinAfterTs: minAfter}
	if count > 1 {
		req.Count = count
	}
	resp, err := peer.placement.AllocateTimestamp(ctx, connect.NewRequest(req))
	if err != nil {
		return 0, err
	}
	first, last := resp.Msg.GetFirstTimestamp(), resp.Msg.GetLastTimestamp()
	if !bytes.Equal(resp.Msg.ClusterIncarnation, n.cfg.Incarnation) || first == 0 || first <= minAfter ||
		last < first || last-first+1 != uint64(count) {
		return 0, errors.New("invalid timestamp allocation")
	}
	return first, nil
}

func (n *Node) allocateLocal(ctx context.Context) (uint64, error) {
	return n.allocateLocalRange(ctx, 1, 0)
}

func (n *Node) allocateLocalRange(ctx context.Context, count, minAfter uint64) (_ uint64, err error) {
	if count == 0 {
		count = 1
	}
	finish := n.operations.startTimestampRequest(ctx, "local")
	defer func() { finish(err) }()
	return n.allocateTimestamps(ctx, count, minAfter)
}

func (n *Node) AllocateTimestamp(ctx context.Context, req *connect.Request[cluster.AllocateTimestampRequest]) (*connect.Response[cluster.AllocateTimestampResponse], error) {
	if _, err := permit(ctx, identity.CoordinatorRole, identity.StoreRole); err != nil {
		return nil, err
	}
	count := uint64(req.Msg.GetCount())
	if count == 0 {
		count = 1
	}
	first, err := n.allocateLocalRange(ctx, count, req.Msg.GetMinAfterTs())
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&cluster.AllocateTimestampResponse{
		FirstTimestamp:     first,
		LastTimestamp:      first + count - 1,
		ClusterIncarnation: bytes.Clone(n.cfg.Incarnation),
	}), nil
}
