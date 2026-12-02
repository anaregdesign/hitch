// Package routing discovers and caches authoritative shard routes. Store
// requests still validate the target at ordered application.
package routing

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"google.golang.org/protobuf/proto"
)

const (
	maxPositionBytes = 4 + (16 << 10)
	maxMessageBytes  = 8 << 20
	maxCachedRoutes  = 4096
	cacheTTL         = 15 * time.Second
	seedTimeout      = 1500 * time.Millisecond
)

var (
	ErrInvalidRoute = errors.New("invalid shard route")
	ErrIncarnation  = errors.New("cluster incarnation changed")
	ErrUnavailable  = errors.New("placement unavailable")
)

type endpointKey struct {
	id     uint64
	origin string
}

type clients struct {
	http         *http.Client
	placement    clusterv1connect.PlacementServiceClient
	kv           clusterv1connect.StoreKVServiceClient
	transactions clusterv1connect.TransactionServiceClient
}

type cachedRoute struct {
	route    *cluster.ShardRoute
	expires  time.Time
	sequence uint64
}

type Router struct {
	seeds          []endpointKey
	factory        func(uint64, string) (*http.Client, error)
	interceptor    connect.Interceptor
	observeCatalog func(string, time.Duration, string)

	clientsMu sync.Mutex
	clients   map[endpointKey]clients
	closed    bool

	routesMu         sync.RWMutex
	routes           []cachedRoute
	lastIncarnation  []byte
	lastAcceptedRead uint64
	lookupSequence   atomic.Uint64
	preferredSeed    atomic.Uint32
	cacheHits        atomic.Uint64
	cacheMisses      atomic.Uint64
}

func New(seeds []*cluster.StoreEndpoint, factory func(uint64, string) (*http.Client, error)) (*Router, error) {
	if len(seeds) == 0 || factory == nil {
		return nil, errors.New("placement seeds and Store HTTP client factory are required")
	}
	router := &Router{factory: factory, clients: make(map[endpointKey]clients)}
	ids := make(map[uint64]bool, len(seeds))
	origins := make(map[string]bool, len(seeds))
	for _, seed := range seeds {
		key, err := parseEndpoint(seed)
		if err != nil {
			return nil, err
		}
		if ids[key.id] || origins[key.origin] {
			return nil, errors.New("placement seeds require distinct Store IDs and origins")
		}
		ids[key.id], origins[key.origin] = true, true
		router.seeds = append(router.seeds, key)
	}
	return router, nil
}

// SetObservers configures metrics before the router serves any requests.
func (r *Router) SetObservers(interceptor connect.Interceptor, catalog func(string, time.Duration, string)) {
	r.interceptor = interceptor
	r.observeCatalog = catalog
}

func parseEndpoint(endpoint *cluster.StoreEndpoint) (endpointKey, error) {
	value := endpoint.GetOrigin()
	origin, err := url.Parse(value)
	if endpoint.GetStoreId() == 0 || err != nil || origin.Scheme != "https" || origin.Hostname() == "" ||
		origin.User != nil || origin.Path != "" || origin.RawQuery != "" || origin.ForceQuery || origin.Fragment != "" {
		return endpointKey{}, errors.New("Store endpoint requires a nonzero ID and HTTPS origin")
	}
	return endpointKey{id: endpoint.StoreId, origin: origin.String()}, nil
}

func (r *Router) getClients(key endpointKey) (clients, error) {
	r.clientsMu.Lock()
	defer r.clientsMu.Unlock()
	if r.closed {
		return clients{}, errors.New("router closed")
	}
	if existing, ok := r.clients[key]; ok {
		return existing, nil
	}
	client, err := r.factory(key.id, key.origin)
	if err != nil {
		return clients{}, err
	}
	if client == nil {
		return clients{}, errors.New("Store HTTP client factory returned nil")
	}
	direct := *client
	direct.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	opts := []connect.ClientOption{connect.WithReadMaxBytes(maxMessageBytes), connect.WithSendMaxBytes(maxMessageBytes)}
	if r.interceptor != nil {
		opts = append(opts, connect.WithInterceptors(r.interceptor))
	}
	result := clients{
		http:         &direct,
		placement:    clusterv1connect.NewPlacementServiceClient(&direct, key.origin, opts...),
		kv:           clusterv1connect.NewStoreKVServiceClient(&direct, key.origin, opts...),
		transactions: clusterv1connect.NewTransactionServiceClient(&direct, key.origin, opts...),
	}
	r.clients[key] = result
	return result, nil
}

func (r *Router) Close() {
	r.clientsMu.Lock()
	defer r.clientsMu.Unlock()
	for _, client := range r.clients {
		client.http.CloseIdleConnections()
	}
	clear(r.clients)
	r.closed = true
}

// DrainIdleConnections drops idle connections without retiring cached routes
// or clients. The next connection uses the active credential generation.
func (r *Router) DrainIdleConnections() {
	r.clientsMu.Lock()
	defer r.clientsMu.Unlock()
	for _, client := range r.clients {
		client.http.CloseIdleConnections()
	}
}

func (r *Router) KV(replica *cluster.ShardReplica) (clusterv1connect.StoreKVServiceClient, error) {
	key, err := parseEndpoint(replica.GetStore())
	if err != nil {
		return nil, err
	}
	client, err := r.getClients(key)
	return client.kv, err
}

func (r *Router) Transactions(replica *cluster.ShardReplica) (clusterv1connect.TransactionServiceClient, error) {
	key, err := parseEndpoint(replica.GetStore())
	if err != nil {
		return nil, err
	}
	client, err := r.getClients(key)
	return client.transactions, err
}

func (r *Router) Lookup(ctx context.Context, physical []byte) (*cluster.ShardRoute, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !validPosition(physical) {
		return nil, ErrInvalidRoute
	}
	r.routesMu.RLock()
	index := sort.Search(len(r.routes), func(i int) bool {
		return bytes.Compare(r.routes[i].route.Range.Start, physical) > 0
	}) - 1
	if index >= 0 {
		entry := r.routes[index]
		if time.Now().Before(entry.expires) && contains(entry.route.Range, physical) {
			route := proto.CloneOf(entry.route)
			r.routesMu.RUnlock()
			r.cacheHits.Add(1)
			return route, nil
		}
	}
	r.routesMu.RUnlock()
	r.cacheMisses.Add(1)
	return r.Refresh(ctx, physical)
}

func (r *Router) Refresh(ctx context.Context, physical []byte) (*cluster.ShardRoute, error) {
	if !validPosition(physical) {
		return nil, ErrInvalidRoute
	}
	sequence := r.lookupSequence.Add(1)
	var route *cluster.ShardRoute
	err := r.callCatalog(ctx, "lookup_shard", func(attempt context.Context, client clusterv1connect.PlacementServiceClient) error {
		reply, err := client.LookupShard(attempt, connect.NewRequest(&cluster.LookupShardRequest{PhysicalKey: physical}))
		if err != nil {
			return err
		}
		if err := validateRoute(reply.Msg.GetRoute(), physical); err != nil {
			return err
		}
		route = reply.Msg.Route
		if !validLeader(route, route.LeaderReplicaId) {
			route.LeaderReplicaId = 0
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	r.remember(route, sequence)
	return route, nil
}

func (r *Router) RouteRefreshes() uint64 {
	return r.lookupSequence.Load()
}

func (r *Router) RouteCacheLookups() (hits, misses uint64) {
	return r.cacheHits.Load(), r.cacheMisses.Load()
}

func (r *Router) AllocateTimestamp(ctx context.Context, expectedIncarnation []byte) (uint64, error) {
	var value uint64
	err := r.callCatalog(ctx, "allocate_timestamp", func(attempt context.Context, client clusterv1connect.PlacementServiceClient) error {
		reply, err := client.AllocateTimestamp(attempt, connect.NewRequest(&cluster.AllocateTimestampRequest{}))
		if err != nil {
			return err
		}
		if reply.Msg.GetTimestamp() == 0 {
			return ErrInvalidRoute
		}
		if err := validateClockIncarnation(expectedIncarnation, reply.Msg.GetClusterIncarnation()); err != nil {
			return err
		}
		value = reply.Msg.Timestamp
		return nil
	})
	return value, err
}

func (r *Router) AllocateOnePhaseTimestamps(ctx context.Context, expectedIncarnation []byte) (start, commit uint64, err error) {
	err = r.callCatalog(ctx, "allocate_one_phase_timestamps", func(attempt context.Context, client clusterv1connect.PlacementServiceClient) error {
		reply, err := client.AllocateOnePhaseTimestamps(attempt, connect.NewRequest(&cluster.AllocateOnePhaseTimestampsRequest{}))
		if err != nil {
			return err
		}
		first, last := reply.Msg.GetStartTimestamp(), reply.Msg.GetCommitTimestamp()
		if first == 0 || last <= first || last-first != 1 || last == math.MaxUint64 {
			return ErrInvalidRoute
		}
		if err := validateClockIncarnation(expectedIncarnation, reply.Msg.GetClusterIncarnation()); err != nil {
			return err
		}
		start, commit = first, last
		return nil
	})
	return start, commit, err
}

func validateClockIncarnation(expected, received []byte) error {
	if !validIncarnation(received) {
		return ErrInvalidRoute
	}
	if len(expected) != 0 && !bytes.Equal(expected, received) {
		return ErrIncarnation
	}
	return nil
}

func (r *Router) callCatalog(ctx context.Context, operation string, invoke func(context.Context, clusterv1connect.PlacementServiceClient) error) (err error) {
	if r.observeCatalog != nil {
		start := time.Now()
		defer func() {
			result := "ok"
			switch {
			case err == nil:
			case errors.Is(err, ErrUnavailable):
				result = "unavailable"
			case errors.Is(err, ErrIncarnation):
				result = "incarnation_changed"
			case errors.Is(err, context.Canceled):
				result = "canceled"
			case errors.Is(err, context.DeadlineExceeded):
				result = "deadline_exceeded"
			default:
				result = "unknown"
			}
			r.observeCatalog(operation, time.Since(start), result)
		}()
	}
	var attempted []error
	count := len(r.seeds)
	start := int(r.preferredSeed.Load()) % count
	for offset := range count {
		if err := ctx.Err(); err != nil {
			return err
		}
		index := (start + offset) % count
		seed := r.seeds[index]
		client, err := r.getClients(seed)
		if err == nil {
			timeout := seedTimeout
			if deadline, ok := ctx.Deadline(); ok {
				timeout = min(timeout, time.Until(deadline)/time.Duration(count-offset))
			}
			attempt, cancel := context.WithTimeout(ctx, timeout)
			err = invoke(attempt, client.placement)
			cancel()
		}
		switch {
		case err == nil:
			r.preferredSeed.Store(uint32(index))
			return nil
		case errors.Is(err, ErrIncarnation):
			return err
		default:
			attempted = append(attempted, fmt.Errorf("Store %d: %w", seed.id, err))
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.Join(ErrUnavailable, errors.Join(attempted...))
}

func (r *Router) remember(route *cluster.ShardRoute, sequence uint64) {
	r.routesMu.Lock()
	defer r.routesMu.Unlock()
	incarnation := route.Target.ClusterIncarnation
	if !bytes.Equal(r.lastIncarnation, incarnation) {
		if sequence < r.lastAcceptedRead {
			return
		}
		r.lastIncarnation = bytes.Clone(incarnation)
		r.routes = r.routes[:0]
	}
	for _, existing := range r.routes {
		if existing.route.Target.ShardId == route.Target.ShardId {
			old := existing.route.Target
			if old.RangeEpoch > route.Target.RangeEpoch || old.MembershipVersion > route.Target.MembershipVersion {
				return
			}
		}
		if existing.sequence > sequence && overlaps(existing.route.Range, route.Range) {
			return
		}
	}
	kept := r.routes[:0]
	now := time.Now()
	for _, existing := range r.routes {
		if now.Before(existing.expires) && existing.route.Target.ShardId != route.Target.ShardId &&
			!overlaps(existing.route.Range, route.Range) {
			kept = append(kept, existing)
		}
	}
	clear(r.routes[len(kept):])
	if len(kept) == maxCachedRoutes {
		oldest := 0
		for i := 1; i < len(kept); i++ {
			if kept[i].sequence < kept[oldest].sequence {
				oldest = i
			}
		}
		kept[oldest] = kept[len(kept)-1]
		kept = kept[:len(kept)-1]
	}
	r.routes = append(kept, cachedRoute{route: proto.CloneOf(route), expires: now.Add(cacheTTL), sequence: sequence})
	r.lastAcceptedRead = max(sequence, r.lastAcceptedRead)
	sort.Slice(r.routes, func(i, j int) bool {
		return bytes.Compare(r.routes[i].route.Range.Start, r.routes[j].route.Range.Start) < 0
	})
}

// ObserveLeader updates only a cached authoritative descriptor with the same
// incarnation, epoch, and membership.
func (r *Router) ObserveLeader(route *cluster.ShardRoute, replicaID uint64) {
	r.routesMu.Lock()
	defer r.routesMu.Unlock()
	for _, entry := range r.routes {
		if proto.Equal(entry.route.Target, route.GetTarget()) && proto.Equal(entry.route.Range, route.GetRange()) &&
			validLeader(entry.route, replicaID) {
			entry.route.LeaderReplicaId = replicaID
			return
		}
	}
}

func (r *Router) ObserveHint(route *cluster.ShardRoute) {
	if route != nil {
		r.ObserveLeader(route, route.LeaderReplicaId)
	}
}

func Candidates(route *cluster.ShardRoute) []*cluster.ShardReplica {
	var candidates []*cluster.ShardReplica
	for _, replica := range route.GetReplicas() {
		if replica.GetReplicaId() != 0 && !replica.GetLearner() {
			candidates = append(candidates, replica)
		}
	}
	leader := route.GetLeaderReplicaId()
	sort.Slice(candidates, func(i, j int) bool {
		left, right := candidates[i].ReplicaId, candidates[j].ReplicaId
		if (left == leader) != (right == leader) {
			return left == leader
		}
		return left < right
	})
	return candidates
}

func validLeader(route *cluster.ShardRoute, id uint64) bool {
	if id == 0 {
		return false
	}
	for _, replica := range route.Replicas {
		if replica.GetReplicaId() == id && !replica.GetLearner() {
			return true
		}
	}
	return false
}

func validPosition(value []byte) bool {
	return len(value) >= 4 && len(value) <= maxPositionBytes && binary.BigEndian.Uint32(value) != 0
}

func validIncarnation(value []byte) bool { return len(value) > 0 && len(value) <= 64 }

func validateRoute(route *cluster.ShardRoute, physical []byte) error {
	target, bounds := route.GetTarget(), route.GetRange()
	if target.GetShardId() < 2 || target.GetRangeEpoch() == 0 || target.GetMembershipVersion() == 0 ||
		!validIncarnation(target.GetClusterIncarnation()) || bounds == nil ||
		(bounds.Start != nil && !validPosition(bounds.Start)) || (bounds.End != nil && !validPosition(bounds.End)) ||
		!contains(bounds, physical) {
		return ErrInvalidRoute
	}
	replicas, stores := make(map[uint64]bool), make(map[uint64]bool)
	voters := 0
	for _, replica := range route.Replicas {
		endpoint, err := parseEndpoint(replica.GetStore())
		if err != nil || replica.GetReplicaId() == 0 || replicas[replica.ReplicaId] || stores[endpoint.id] {
			return ErrInvalidRoute
		}
		replicas[replica.ReplicaId], stores[endpoint.id] = true, true
		if !replica.Learner {
			voters++
		}
	}
	if voters == 0 {
		return ErrInvalidRoute
	}
	return nil
}

func contains(bounds *cluster.PhysicalKeyRange, value []byte) bool {
	return bytes.Compare(value, bounds.Start) >= 0 && (bounds.End == nil || bytes.Compare(value, bounds.End) < 0)
}

func overlaps(left, right *cluster.PhysicalKeyRange) bool {
	return (left.End == nil || bytes.Compare(right.Start, left.End) < 0) &&
		(right.End == nil || bytes.Compare(left.Start, right.End) < 0)
}
