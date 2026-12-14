// Package routing discovers and caches authoritative shard routes. Store
// requests still validate the target at ordered application.
package routing

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
	"google.golang.org/protobuf/proto"
)

const (
	maxPositionBytes  = kv.MaxPhysicalPositionBytes
	maxMessageBytes   = 8 << 20
	maxCachedRoutes   = 4096
	maxTimestampBatch = 256
	cacheTTL          = 15 * time.Second
	seedStoreTimeout  = 1500 * time.Millisecond
)

var (
	ErrInvalidRoute              = errors.New("invalid shard route")
	ErrClusterIncarnationChanged = errors.New("cluster incarnation changed")
	ErrCatalogUnavailable        = errors.New("catalog unavailable")
)

type storeEndpointKey struct {
	storeID uint64
	origin  string
}

type storeClients struct {
	http         *http.Client
	placement    clusterv1connect.PlacementServiceClient
	snapshot     clusterv1connect.SnapshotServiceClient
	storeKV      clusterv1connect.StoreKVServiceClient
	transactions clusterv1connect.TransactionServiceClient
	rawGet       *connect.Client[cluster.GetRequest, kv.RawBufferSlot]
	rawBatchGet  *connect.Client[cluster.BatchGetRequest, kv.RawBufferSlot]
	rawScan      *connect.Client[cluster.ScanRequest, kv.RawBufferSlot]
}

type cachedRoute struct {
	route    *cluster.ShardRoute
	expires  time.Time
	sequence uint64
}

type Observers struct {
	InterceptStore connect.Interceptor
	Catalog        func(string, time.Duration, string)
	RouteCache     func(string)
	RouteRefresh   func()
}

type tsWaiter struct {
	pair                bool
	ctx                 context.Context
	expectedIncarnation []byte
	minAfterTs          uint64
	done                chan struct{}
	ts                  uint64
	incarnation         []byte
	err                 error
}

type Router struct {
	seedStores []storeEndpointKey
	factory    func(uint64, string) (*http.Client, error)
	observe    Observers

	clientsMu sync.Mutex
	clients   map[storeEndpointKey]storeClients
	closed    bool

	tsMu       sync.Mutex
	tsInFlight bool
	tsPending  []*tsWaiter

	routesMu              sync.RWMutex
	routes                []cachedRoute
	routeCacheIncarnation []byte
	lastAcceptedRead      uint64
	lookupSequence        atomic.Uint64
	preferredSeedStore    atomic.Uint32
	activeProtocolVersion atomic.Uint32
}

func New(seedStores []*cluster.StoreEndpoint, factory func(uint64, string) (*http.Client, error)) (*Router, error) {
	if len(seedStores) == 0 || factory == nil {
		return nil, errors.New("seed Store endpoints and Store HTTP client factory are required")
	}
	router := &Router{factory: factory, clients: make(map[storeEndpointKey]storeClients)}
	ids := make(map[uint64]bool, len(seedStores))
	origins := make(map[string]bool, len(seedStores))
	for _, seedStore := range seedStores {
		key, err := parseStoreEndpoint(seedStore)
		if err != nil {
			return nil, err
		}
		if ids[key.storeID] || origins[key.origin] {
			return nil, errors.New("seed Store endpoints require distinct Store IDs and origins")
		}
		ids[key.storeID], origins[key.origin] = true, true
		router.seedStores = append(router.seedStores, key)
	}
	return router, nil
}

// SetObservers configures metrics before the router serves any requests.
func (r *Router) SetObservers(observers Observers) {
	r.observe = observers
}

func parseStoreEndpoint(endpoint *cluster.StoreEndpoint) (storeEndpointKey, error) {
	value := endpoint.GetOrigin()
	origin, err := url.Parse(value)
	if endpoint.GetStoreId() == 0 || err != nil || origin.Scheme != "https" || origin.Hostname() == "" ||
		origin.User != nil || (origin.Path != "" && origin.Path != "/") || origin.RawPath != "" ||
		origin.RawQuery != "" || origin.ForceQuery || strings.Contains(value, "#") || strings.HasSuffix(origin.Host, ":") {
		return storeEndpointKey{}, errors.New("Store endpoint requires a nonzero ID and HTTPS origin")
	}
	host := strings.ToLower(origin.Hostname())
	var ipv6 bool
	if strings.Contains(host, ":") {
		addr, err := netip.ParseAddr(host)
		if err != nil || !addr.Is6() || addr.Zone() != "" || origin.Host[0] != '[' {
			return storeEndpointKey{}, errors.New("Store endpoint requires a bracketed IPv6 address without a zone")
		}
		host, ipv6 = addr.String(), true
	}
	if rawPort := origin.Port(); rawPort != "" {
		port, err := strconv.ParseUint(rawPort, 10, 16)
		if err != nil || port == 0 {
			return storeEndpointKey{}, errors.New("Store endpoint port must be in 1..65535")
		}
		if port != 443 {
			return storeEndpointKey{storeID: endpoint.StoreId, origin: "https://" + net.JoinHostPort(host, strconv.FormatUint(port, 10))}, nil
		}
	}
	if ipv6 {
		host = "[" + host + "]"
	}
	return storeEndpointKey{storeID: endpoint.StoreId, origin: "https://" + host}, nil
}

func (r *Router) getStoreClients(key storeEndpointKey) (storeClients, error) {
	r.clientsMu.Lock()
	defer r.clientsMu.Unlock()
	if r.closed {
		return storeClients{}, errors.New("router closed")
	}
	if existing, ok := r.clients[key]; ok {
		return existing, nil
	}
	client, err := r.factory(key.storeID, key.origin)
	if err != nil {
		return storeClients{}, err
	}
	if client == nil {
		return storeClients{}, errors.New("Store HTTP client factory returned nil")
	}
	direct := *client
	direct.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	opts := []connect.ClientOption{
		connect.WithCodec(kv.PooledProtoCodec{}),
		connect.WithAcceptCompression("gzip", nil, nil),
		connect.WithReadMaxBytes(maxMessageBytes),
		connect.WithSendMaxBytes(maxMessageBytes),
	}
	if r.observe.InterceptStore != nil {
		opts = append(opts, connect.WithInterceptors(r.observe.InterceptStore))
	}
	rawOpts := append(slices.Clone(opts), connect.WithResponseInitializer(func(_ connect.Spec, _ any) error {
		return nil
	}))
	result := storeClients{
		http:         &direct,
		placement:    clusterv1connect.NewPlacementServiceClient(&direct, key.origin, opts...),
		snapshot:     clusterv1connect.NewSnapshotServiceClient(&direct, key.origin, opts...),
		storeKV:      clusterv1connect.NewStoreKVServiceClient(&direct, key.origin, opts...),
		transactions: clusterv1connect.NewTransactionServiceClient(&direct, key.origin, opts...),
		rawGet:       connect.NewClient[cluster.GetRequest, kv.RawBufferSlot](&direct, key.origin+clusterv1connect.StoreKVServiceGetProcedure, rawOpts...),
		rawBatchGet:  connect.NewClient[cluster.BatchGetRequest, kv.RawBufferSlot](&direct, key.origin+clusterv1connect.StoreKVServiceBatchGetProcedure, rawOpts...),
		rawScan:      connect.NewClient[cluster.ScanRequest, kv.RawBufferSlot](&direct, key.origin+clusterv1connect.StoreKVServiceScanProcedure, rawOpts...),
	}
	r.clients[key] = result
	return result, nil
}

func (r *Router) Close() {
	r.clientsMu.Lock()
	defer r.clientsMu.Unlock()
	r.drainIdleConnections()
	clear(r.clients)
	r.closed = true
}

// ReplaceClientFactory stops using the old transports for subsequent routed RPCs.
func (r *Router) ReplaceClientFactory(factory func(uint64, string) (*http.Client, error)) error {
	r.clientsMu.Lock()
	defer r.clientsMu.Unlock()
	if r.closed {
		return errors.New("router closed")
	}
	r.drainIdleConnections()
	clear(r.clients)
	r.factory = factory
	return nil
}

// DrainIdleConnections drops idle connections without retiring cached routes or clients.
func (r *Router) DrainIdleConnections() {
	r.clientsMu.Lock()
	defer r.clientsMu.Unlock()
	r.drainIdleConnections()
}

func (r *Router) drainIdleConnections() {
	for _, client := range r.clients {
		client.http.CloseIdleConnections()
	}
}

func (r *Router) Lookup(ctx context.Context, position []byte) (*cluster.ShardRoute, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !validPhysicalPosition(position) {
		return nil, ErrInvalidRoute
	}
	r.routesMu.RLock()
	index := sort.Search(len(r.routes), func(i int) bool {
		return bytes.Compare(r.routes[i].route.Range.Start, position) > 0
	}) - 1
	if index >= 0 {
		entry := r.routes[index]
		if time.Now().Before(entry.expires) && contains(entry.route.Range, position) {
			route := cloneCachedRoute(entry.route)
			r.routesMu.RUnlock()
			if r.observe.RouteCache != nil {
				r.observe.RouteCache("hit")
			}
			return route, nil
		}
	}
	r.routesMu.RUnlock()
	if r.observe.RouteCache != nil {
		r.observe.RouteCache("miss")
	}
	return r.Refresh(ctx, position)
}

func (r *Router) Refresh(ctx context.Context, position []byte) (*cluster.ShardRoute, error) {
	if !validPhysicalPosition(position) {
		return nil, ErrInvalidRoute
	}
	sequence := r.lookupSequence.Add(1)
	if r.observe.RouteRefresh != nil {
		r.observe.RouteRefresh()
	}
	var route *cluster.ShardRoute
	err := r.callCatalog(ctx, "lookup_shard", func(attempt context.Context, client clusterv1connect.PlacementServiceClient) error {
		reply, err := client.LookupShard(attempt, connect.NewRequest(&cluster.LookupShardRequest{PhysicalKey: position}))
		if err != nil {
			return err
		}
		if err := validateRoute(reply.Msg.GetRoute(), position); err != nil {
			return err
		}
		route = reply.Msg.Route
		if !validLeaderReplica(route, route.LeaderReplicaId) {
			route.LeaderReplicaId = 0
		}
		r.observeProtocolVersion(reply.Msg.GetActiveProtocolVersion())
		return nil
	})
	if err != nil {
		return nil, err
	}
	r.remember(route, sequence)
	return route, nil
}

// ActiveProtocolVersion returns the highest cluster active_protocol_version
// observed on LookupShard responses, or 0 before any route lookup succeeds.
func (r *Router) ActiveProtocolVersion() uint32 {
	if r == nil {
		return 0
	}
	return r.activeProtocolVersion.Load()
}

func (r *Router) observeProtocolVersion(version uint32) {
	if version == 0 {
		return
	}
	for {
		cur := r.activeProtocolVersion.Load()
		if version <= cur {
			return
		}
		if r.activeProtocolVersion.CompareAndSwap(cur, version) {
			return
		}
	}
}

// PeekCachedRoute returns a cloned non-expired cached route covering position
// without mutating cache hit/miss metrics.
func (r *Router) PeekCachedRoute(position []byte) (*cluster.ShardRoute, bool) {
	if !validPhysicalPosition(position) {
		return nil, false
	}
	r.routesMu.RLock()
	defer r.routesMu.RUnlock()
	index := sort.Search(len(r.routes), func(i int) bool {
		return bytes.Compare(r.routes[i].route.Range.Start, position) > 0
	}) - 1
	if index < 0 {
		return nil, false
	}
	entry := r.routes[index]
	if !time.Now().Before(entry.expires) || !contains(entry.route.Range, position) {
		return nil, false
	}
	return cloneCachedRoute(entry.route), true
}

// HasCachedRoute reports whether position currently hits a valid non-expired
// cached route without mutating cache metrics.
func (r *Router) HasCachedRoute(position []byte) bool {
	_, ok := r.PeekCachedRoute(position)
	return ok
}

// CachedIncarnation returns the cluster incarnation observed by the route cache,
// or nil when no route has been cached yet.
func (r *Router) CachedIncarnation() []byte {
	r.routesMu.RLock()
	defer r.routesMu.RUnlock()
	return bytes.Clone(r.routeCacheIncarnation)
}

func (r *Router) AllocateTimestamp(ctx context.Context, expectedIncarnation []byte) (uint64, error) {
	ts, _, err := r.AllocateTimestampWithIncarnation(ctx, expectedIncarnation, 0)
	return ts, err
}

func (r *Router) AllocateTimestampAfter(ctx context.Context, expectedIncarnation []byte, minAfterTs uint64) (uint64, error) {
	ts, _, err := r.AllocateTimestampWithIncarnation(ctx, expectedIncarnation, minAfterTs)
	return ts, err
}

func (r *Router) AllocateTimestampWithIncarnation(ctx context.Context, expectedIncarnation []byte, minAfterTs uint64) (uint64, []byte, error) {
	return r.takeTimestamps(ctx, expectedIncarnation, minAfterTs, false)
}

// AllocateTimestampPair gives one request both adjacent positions. An
// unused second position is burned, never returned to the pending queue.
func (r *Router) AllocateTimestampPair(ctx context.Context, incarnation []byte) (uint64, error) {
	first, _, err := r.takeTimestamps(ctx, incarnation, 0, true)
	return first, err
}

func (r *Router) takeTimestamps(ctx context.Context, expectedIncarnation []byte, minAfterTs uint64, pair bool) (uint64, []byte, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if minAfterTs >= math.MaxUint64-1 {
		return 0, nil, ErrInvalidRoute
	}
	waiter := &tsWaiter{
		pair:                pair,
		ctx:                 ctx,
		expectedIncarnation: expectedIncarnation,
		minAfterTs:          minAfterTs,
		done:                make(chan struct{}),
	}
	r.tsMu.Lock()
	if !r.tsInFlight {
		r.tsInFlight = true
		r.tsMu.Unlock()
		r.executeTimestampBatch([]*tsWaiter{waiter})
		r.finishTimestampLeader()
		return waiter.ts, waiter.incarnation, waiter.err
	}
	r.tsPending = append(r.tsPending, waiter)
	r.tsMu.Unlock()

	select {
	case <-waiter.done:
		return waiter.ts, waiter.incarnation, waiter.err
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	}
}

func (r *Router) finishTimestampLeader() {
	r.tsMu.Lock()
	batch := r.popNextTimestampBatchLocked()
	if len(batch) == 0 {
		r.tsInFlight = false
		r.tsMu.Unlock()
		return
	}
	r.tsMu.Unlock()
	go r.drainTimestampBatches(batch)
}

func (r *Router) drainTimestampBatches(batch []*tsWaiter) {
	for {
		r.executeTimestampBatch(batch)
		r.tsMu.Lock()
		batch = r.popNextTimestampBatchLocked()
		if len(batch) == 0 {
			r.tsInFlight = false
			r.tsMu.Unlock()
			return
		}
		r.tsMu.Unlock()
	}
}

func (r *Router) popNextTimestampBatchLocked() []*tsWaiter {
	var batch []*tsWaiter
	i := 0
	for i < len(r.tsPending) && len(batch) < maxTimestampBatch {
		w := r.tsPending[i]
		r.tsPending[i] = nil
		i++
		if err := w.ctx.Err(); err != nil {
			w.err = err
			close(w.done)
			continue
		}
		batch = append(batch, w)
	}
	if i == len(r.tsPending) {
		r.tsPending = r.tsPending[:0]
	} else if i > 0 {
		r.tsPending = slices.Delete(r.tsPending, 0, i)
	}
	return batch
}

func batchTimestampContext(batch []*tsWaiter) (context.Context, context.CancelFunc) {
	if len(batch) == 1 {
		return batch[0].ctx, func() {}
	}
	allHaveDeadlines := true
	var latestDeadline time.Time
	for _, w := range batch {
		d, ok := w.ctx.Deadline()
		if !ok {
			allHaveDeadlines = false
			break
		}
		if latestDeadline.IsZero() || d.After(latestDeadline) {
			latestDeadline = d
		}
	}
	var batchCtx context.Context
	var cancel context.CancelFunc
	if allHaveDeadlines {
		batchCtx, cancel = context.WithDeadline(context.Background(), latestDeadline)
	} else {
		batchCtx, cancel = context.WithCancel(context.Background())
	}
	var canceled atomic.Int32
	stops := make([]func() bool, len(batch))
	for i, w := range batch {
		stops[i] = context.AfterFunc(w.ctx, func() {
			if int(canceled.Add(1)) == len(batch) {
				cancel()
			}
		})
	}
	return batchCtx, func() {
		for _, stop := range stops {
			stop()
		}
		cancel()
	}
}

func (r *Router) executeTimestampBatch(batch []*tsWaiter) {
	batchCtx, cancel := batchTimestampContext(batch)
	defer cancel()

	var maxMinAfter uint64
	wantCount := uint64(len(batch))
	var commonExpected []byte
	uniformExpected := true
	for _, w := range batch {
		if w.pair {
			wantCount++
		}
		if w.minAfterTs > maxMinAfter {
			maxMinAfter = w.minAfterTs
		}
		if len(w.expectedIncarnation) != 0 {
			if commonExpected == nil {
				commonExpected = w.expectedIncarnation
			} else if !bytes.Equal(commonExpected, w.expectedIncarnation) {
				uniformExpected = false
			}
		}
	}
	if !uniformExpected {
		commonExpected = nil
	}
	req := &cluster.AllocateTimestampRequest{MinAfterTs: maxMinAfter}
	if wantCount > 1 {
		req.Count = uint32(wantCount)
	}

	var first uint64
	var receivedIncarnation []byte
	err := r.callCatalog(batchCtx, "allocate_timestamp", func(attempt context.Context, client clusterv1connect.PlacementServiceClient) error {
		reply, err := client.AllocateTimestamp(attempt, connect.NewRequest(req))
		if err != nil {
			return err
		}
		gotFirst, gotLast := reply.Msg.GetFirstTimestamp(), reply.Msg.GetLastTimestamp()
		if gotFirst == 0 || gotFirst <= maxMinAfter || gotLast < gotFirst || gotLast == math.MaxUint64 || gotLast-gotFirst != wantCount-1 {
			return ErrInvalidRoute
		}
		inc := reply.Msg.GetClusterIncarnation()
		if err := validateTimestampIncarnation(commonExpected, inc); err != nil {
			return err
		}
		first = gotFirst
		receivedIncarnation = bytes.Clone(inc)
		return nil
	})
	for _, w := range batch {
		if err != nil {
			if wErr := w.ctx.Err(); wErr != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
				w.err = wErr
			} else {
				w.err = err
			}
		} else if incErr := validateTimestampIncarnation(w.expectedIncarnation, receivedIncarnation); incErr != nil {
			w.err = incErr
		} else {
			w.ts = first
			w.incarnation = receivedIncarnation
		}
		// A failed incarnation check also consumes both positions.
		first++
		if w.pair {
			first++
		}
		close(w.done)
	}
}

func validateTimestampIncarnation(expected, received []byte) error {
	if !validClusterIncarnation(received) {
		return ErrInvalidRoute
	}
	if len(expected) != 0 && !bytes.Equal(expected, received) {
		return ErrClusterIncarnationChanged
	}
	return nil
}

func (r *Router) callCatalog(ctx context.Context, operation string, invoke func(context.Context, clusterv1connect.PlacementServiceClient) error) error {
	return r.callSeed(ctx, operation, func(hop context.Context, c storeClients) error { return invoke(hop, c.placement) })
}
func (r *Router) callSeed(ctx context.Context, operation string, invoke func(context.Context, storeClients) error) (err error) {
	if r.observe.Catalog != nil {
		start := time.Now()
		defer func() {
			result := "ok"
			var failure *kv.Failure
			switch {
			case err == nil:
			case errors.As(err, &failure) && failure.Code == kv.CodeResourceExhausted:
				result = "resource_exhausted"
			case errors.Is(err, ErrCatalogUnavailable):
				result = "unavailable"
			case errors.Is(err, ErrClusterIncarnationChanged):
				result = "incarnation_changed"
			case errors.Is(err, context.Canceled):
				result = "canceled"
			case errors.Is(err, context.DeadlineExceeded):
				result = "deadline_exceeded"
			default:
				result = "unknown"
			}
			r.observe.Catalog(operation, time.Since(start), result)
		}()
	}
	var attempted []error
	count := len(r.seedStores)
	start := int(r.preferredSeedStore.Load()) % count
	preferredUnreachable := false
	firstResponsive := -1
	for offset := range count {
		if err := ctx.Err(); err != nil {
			return err
		}
		index := (start + offset) % count
		seedStore := r.seedStores[index]
		client, err := r.getStoreClients(seedStore)
		if err == nil {
			timeout := seedStoreTimeout
			if deadline, ok := ctx.Deadline(); ok {
				timeout = min(timeout, time.Until(deadline)/time.Duration(count-offset))
			}
			attempt, cancel := context.WithTimeout(ctx, timeout)
			err = invoke(attempt, client)
			cancel()
		}
		switch {
		case err == nil:
			r.preferredSeedStore.Store(uint32(index))
			return nil
		case errors.Is(err, ErrClusterIncarnationChanged):
			return err
		case connect.CodeOf(err) == connect.CodeResourceExhausted && connect.IsWireError(err):
			r.preferredSeedStore.Store(uint32(index))
			return storeFailure(err)
		default:
			if connect.CodeOf(err) == connect.CodeFailedPrecondition && connect.IsWireError(err) {
				if firstResponsive < 0 {
					firstResponsive = index
				}
			} else if offset == 0 && (!connect.IsWireError(err) || connect.CodeOf(err) == connect.CodeUnavailable) {
				preferredUnreachable = true
			}
			attempted = append(attempted, fmt.Errorf("Store %d: %w", seedStore.storeID, err))
		}
	}
	if preferredUnreachable && firstResponsive >= 0 {
		r.preferredSeedStore.Store(uint32(firstResponsive))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.Join(ErrCatalogUnavailable, errors.Join(attempted...))
}

func (r *Router) remember(route *cluster.ShardRoute, sequence uint64) {
	r.routesMu.Lock()
	defer r.routesMu.Unlock()
	incarnation := route.Target.ClusterIncarnation
	if !bytes.Equal(r.routeCacheIncarnation, incarnation) {
		if sequence < r.lastAcceptedRead {
			return
		}
		r.routeCacheIncarnation = bytes.Clone(incarnation)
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

// ObserveLeaderHint updates the leader replica hint on a cached shard route
// with the same target and range.
func (r *Router) ObserveLeaderHint(route *cluster.ShardRoute, replicaID uint64) {
	if route == nil || replicaID == 0 {
		return
	}
	r.routesMu.RLock()
	if idx := r.findCachedRouteIndex(route); idx >= 0 {
		matched := r.routes[idx].route
		if matched.LeaderReplicaId == replicaID || !validLeaderReplica(matched, replicaID) {
			r.routesMu.RUnlock()
			return
		}
	} else {
		r.routesMu.RUnlock()
		return
	}
	r.routesMu.RUnlock()

	r.routesMu.Lock()
	defer r.routesMu.Unlock()
	if idx := r.findCachedRouteIndex(route); idx >= 0 {
		matched := r.routes[idx].route
		if matched.LeaderReplicaId != replicaID && validLeaderReplica(matched, replicaID) {
			updated := cloneCachedRoute(matched)
			updated.LeaderReplicaId = replicaID
			r.routes[idx].route = updated
		}
	}
}

func (r *Router) findCachedRouteIndex(route *cluster.ShardRoute) int {
	target := route.GetTarget()
	bounds := route.GetRange()
	if target == nil || bounds == nil {
		return -1
	}
	index := sort.Search(len(r.routes), func(i int) bool {
		return bytes.Compare(r.routes[i].route.Range.Start, bounds.Start) > 0
	}) - 1
	if index >= 0 && index < len(r.routes) {
		candidate := r.routes[index].route
		if sameTarget(candidate.Target, target) && sameRange(candidate.Range, bounds) {
			return index
		}
	}
	for i := range r.routes {
		candidate := r.routes[i].route
		if sameTarget(candidate.Target, target) && sameRange(candidate.Range, bounds) {
			return i
		}
	}
	return -1
}

func cloneCachedRoute(route *cluster.ShardRoute) *cluster.ShardRoute {
	if route == nil {
		return nil
	}
	return &cluster.ShardRoute{
		Target:          route.Target,
		Range:           route.Range,
		Replicas:        slices.Clone(route.Replicas),
		LeaderReplicaId: route.LeaderReplicaId,
	}
}

func sameTarget(a, b *cluster.ShardTarget) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.ShardId == b.ShardId &&
		a.RangeEpoch == b.RangeEpoch &&
		a.MembershipVersion == b.MembershipVersion &&
		bytes.Equal(a.ClusterIncarnation, b.ClusterIncarnation)
}

func sameRange(a, b *cluster.PhysicalKeyRange) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return bytes.Equal(a.Start, b.Start) && bytes.Equal(a.End, b.End)
}

// ObserveRouteHint uses only the hint's leader replica ID to update a match.
func (r *Router) ObserveRouteHint(route *cluster.ShardRoute) {
	if route != nil {
		r.ObserveLeaderHint(route, route.LeaderReplicaId)
	}
}

func validLeaderReplica(route *cluster.ShardRoute, replicaID uint64) bool {
	if replicaID == 0 {
		return false
	}
	for _, replica := range route.Replicas {
		if replica.GetReplicaId() == replicaID && !replica.GetLearner() {
			return true
		}
	}
	return false
}

func validPhysicalPosition(value []byte) bool {
	return len(value) <= maxPositionBytes && kv.ValidPhysicalPosition(value)
}

func validClusterIncarnation(value []byte) bool { return len(value) > 0 && len(value) <= 64 }

func validateRoute(route *cluster.ShardRoute, position []byte) error {
	target, bounds := route.GetTarget(), route.GetRange()
	if target.GetShardId() < 2 || target.GetRangeEpoch() == 0 || target.GetMembershipVersion() == 0 ||
		!validClusterIncarnation(target.GetClusterIncarnation()) || bounds == nil ||
		(bounds.Start != nil && !validPhysicalPosition(bounds.Start)) || (bounds.End != nil && !validPhysicalPosition(bounds.End)) ||
		!contains(bounds, position) {
		return ErrInvalidRoute
	}
	replicas, stores := make(map[uint64]bool), make(map[uint64]bool)
	voters := 0
	for _, replica := range route.Replicas {
		endpoint, err := parseStoreEndpoint(replica.GetStore())
		if err != nil || replica.GetReplicaId() == 0 || replicas[replica.ReplicaId] || stores[endpoint.storeID] {
			return ErrInvalidRoute
		}
		replicas[replica.ReplicaId], stores[endpoint.storeID] = true, true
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
