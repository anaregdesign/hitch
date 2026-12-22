package backup

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"maps"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const (
	DefaultLeaseTTL     = 60 * time.Second
	minLeaseTTL         = 500 * time.Millisecond
	catalogRPCTimeout   = 5 * time.Second
	maxOnlineRangeCount = 65536
)

// OnlineConfig configures online non-blocking cluster backup capture.
type OnlineConfig struct {
	Seeds         map[uint64]string
	Incarnation   []byte
	Credentials   *identity.Credentials
	Destination   string
	CutID         string
	BackupID      []byte
	LeaseTTL      time.Duration
	MaxChunkBytes uint32
	// OnRangeExported is an optional callback invoked after each physical subrange
	// is durably written and verified, before advancing to the next cursor.
	OnRangeExported func(ctx context.Context, index int, coveredEnd []byte) error
}

type onlineStoreClient struct {
	storeID     uint64
	origin      string
	http        *http.Client
	transport   *http.Transport
	placement   clusterv1connect.PlacementServiceClient
	topology    clusterv1connect.TopologyAdminServiceClient
	backupAdmin clusterv1connect.BackupAdminServiceClient
	storeBackup clusterv1connect.StoreBackupServiceClient
}

type onlinePool struct {
	credentials *identity.Credentials
	mu          sync.Mutex
	seedIDs     []uint64
	leaderHint  uint64
	clients     map[uint64]*onlineStoreClient
}

func newOnlinePool(seeds map[uint64]string, credentials *identity.Credentials) *onlinePool {
	pool := &onlinePool{
		credentials: credentials,
		seedIDs:     slices.Sorted(maps.Keys(seeds)),
		clients:     make(map[uint64]*onlineStoreClient, len(seeds)),
	}
	for _, id := range pool.seedIDs {
		pool.getOrCreateLocked(id, seeds[id])
	}
	return pool
}

func (p *onlinePool) getOrCreate(storeID uint64, origin string) *onlineStoreClient {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.getOrCreateLocked(storeID, origin)
}

func (p *onlinePool) getOrCreateLocked(storeID uint64, origin string) *onlineStoreClient {
	if existing := p.clients[storeID]; existing != nil && (origin == "" || existing.origin == origin) {
		return existing
	}
	transport := p.credentials.ClientTransport(identity.Store(storeID))
	httpClient := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	opts := []connect.ClientOption{
		connect.WithReadMaxBytes(8 << 20),
		connect.WithSendMaxBytes(8 << 20),
	}
	client := &onlineStoreClient{
		storeID:     storeID,
		origin:      origin,
		http:        httpClient,
		transport:   transport,
		placement:   clusterv1connect.NewPlacementServiceClient(httpClient, origin, opts...),
		topology:    clusterv1connect.NewTopologyAdminServiceClient(httpClient, origin, opts...),
		backupAdmin: clusterv1connect.NewBackupAdminServiceClient(httpClient, origin, opts...),
		storeBackup: clusterv1connect.NewStoreBackupServiceClient(httpClient, origin, opts...),
	}
	p.clients[storeID] = client
	return client
}

func (p *onlinePool) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, client := range p.clients {
		client.transport.CloseIdleConnections()
	}
}

func (p *onlinePool) orderedSeeds() []*onlineStoreClient {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]*onlineStoreClient, 0, len(p.seedIDs))
	if p.leaderHint != 0 {
		if leader := p.clients[p.leaderHint]; leader != nil {
			out = append(out, leader)
		}
	}
	for _, id := range p.seedIDs {
		if id == p.leaderHint {
			continue
		}
		if c := p.clients[id]; c != nil {
			out = append(out, c)
		}
	}
	return out
}

func (p *onlinePool) rememberCatalogLeader(storeID uint64) {
	p.mu.Lock()
	p.leaderHint = storeID
	p.mu.Unlock()
}

func isRetryableCatalogErr(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if ctx.Err() != nil {
		return false
	}
	switch connect.CodeOf(err) {
	case connect.CodeInvalidArgument, connect.CodeFailedPrecondition,
		connect.CodePermissionDenied, connect.CodeUnauthenticated,
		connect.CodeNotFound, connect.CodeAlreadyExists, connect.CodeOutOfRange:
		return false
	default:
		return true
	}
}

func isRetryableExportErr(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	var connectErr *connect.Error
	if errors.As(err, &connectErr) {
		for _, detail := range connectErr.Details() {
			msg, detailErr := detail.Value()
			if detailErr == nil {
				if _, ok := msg.(*cluster.RoutingFailure); ok {
					return true
				}
			}
		}
		switch connectErr.Code() {
		case connect.CodeInvalidArgument, connect.CodeFailedPrecondition,
			connect.CodePermissionDenied, connect.CodeUnauthenticated,
			connect.CodeNotFound, connect.CodeOutOfRange, connect.CodeDataLoss:
			return false
		}
	}
	return true
}

func callCatalogLeader[T any](ctx context.Context, pool *onlinePool, invoke func(context.Context, *onlineStoreClient) (T, error)) (T, error) {
	var zero T
	var last error
	for ctx.Err() == nil {
		for _, seed := range pool.orderedSeeds() {
			hop, cancel := context.WithTimeout(ctx, catalogRPCTimeout)
			res, err := invoke(hop, seed)
			cancel()
			if err == nil {
				pool.rememberCatalogLeader(seed.storeID)
				return res, nil
			}
			if !isRetryableCatalogErr(ctx, err) {
				return zero, err
			}
			last = err
		}
		select {
		case <-ctx.Done():
		case <-time.After(50 * time.Millisecond):
		}
	}
	return zero, errors.Join(last, context.Cause(ctx))
}

// A retried Begin returns the original pin without extending it. Schedule
// each renewal from the smaller of the requested TTL and the confirmed
// remaining lease, even when only a few milliseconds remain.
func maintainOnlineLease(ctx context.Context, stop <-chan struct{}, ttlMs, remainingMs uint64, renew func() (uint64, error)) error {
	interval := func() time.Duration {
		return time.Duration(min(ttlMs, remainingMs)) * time.Millisecond / 3
	}
	timer := time.NewTimer(interval())
	defer timer.Stop()
	for {
		select {
		case <-stop:
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-timer.C:
		}
		start := time.Now()
		remaining, err := renew()
		if err != nil {
			return err
		}
		remainingMs = remaining
		// The Catalog starts the lease before replying to Renew.
		timer.Reset(interval() - time.Since(start))
	}
}

// CaptureOnline coordinates a cluster-wide consistent non-blocking backup at an
// allocated backup_ts, streaming ranges dynamically across splits and merges
// while holding MVCC readFloor via a leased Catalog OnlineBackupPin.
func CaptureOnline(ctx context.Context, cfg OnlineConfig) (_ *Manifest, err error) {
	if err := ValidateCutID(cfg.CutID); err != nil {
		return nil, err
	}
	if len(cfg.Seeds) == 0 {
		return nil, errors.New("at least one seed Store is required for online backup")
	}
	if cfg.Credentials == nil {
		return nil, errors.New("operator mTLS credentials are required for online backup")
	}
	if strings.TrimSpace(cfg.Destination) == "" {
		return nil, errors.New("online backup destination directory is required")
	}
	if len(cfg.Incarnation) != 0 && len(cfg.Incarnation) != 16 {
		return nil, errors.New("expected 16-byte cluster incarnation")
	}
	backupID := bytes.Clone(cfg.BackupID)
	if len(backupID) == 0 {
		backupID = make([]byte, 16)
		if _, err := rand.Read(backupID); err != nil {
			return nil, err
		}
	} else if len(backupID) != 16 {
		return nil, errors.New("online backup ID must be 16 bytes")
	}
	leaseTTL := cfg.LeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = DefaultLeaseTTL
	} else if leaseTTL < minLeaseTTL {
		leaseTTL = minLeaseTTL
	}
	ttlMs := uint64(leaseTTL.Milliseconds())

	if err := os.Mkdir(cfg.Destination, 0o700); err != nil {
		return nil, fmt.Errorf("create fresh backup destination: %w", err)
	}
	defer func() {
		if _, statErr := os.Lstat(filepath.Join(cfg.Destination, manifestName)); err != nil && errors.Is(statErr, os.ErrNotExist) {
			err = errors.Join(err, os.RemoveAll(cfg.Destination))
		}
	}()
	if err := syncDirectory(filepath.Dir(cfg.Destination)); err != nil {
		return nil, err
	}
	if err := checkpoint.CheckSpace(cfg.Destination, 1); err != nil {
		return nil, err
	}

	pool := newOnlinePool(cfg.Seeds, cfg.Credentials)
	defer pool.close()

	incarnation := bytes.Clone(cfg.Incarnation)
	if len(incarnation) == 0 {
		protoStatus, err := callCatalogLeader(ctx, pool, func(hop context.Context, c *onlineStoreClient) (*cluster.GetClusterProtocolResponse, error) {
			resp, err := c.topology.GetClusterProtocol(hop, connect.NewRequest(&cluster.GetClusterProtocolRequest{}))
			if err != nil {
				return nil, err
			}
			return resp.Msg, nil
		})
		if err != nil {
			return nil, fmt.Errorf("discover cluster incarnation: %w", err)
		}
		incarnation = bytes.Clone(protoStatus.GetClusterIncarnation())
		if len(incarnation) != 16 {
			return nil, errors.New("catalog returned invalid cluster incarnation")
		}
	}

	beginResp, err := callCatalogLeader(ctx, pool, func(hop context.Context, c *onlineStoreClient) (*cluster.BeginOnlineBackupResponse, error) {
		resp, err := c.backupAdmin.BeginOnlineBackup(hop, connect.NewRequest(&cluster.BeginOnlineBackupRequest{
			ClusterIncarnation: incarnation,
			BackupId:           backupID,
			TtlMs:              ttlMs,
		}))
		if err != nil {
			return nil, err
		}
		return resp.Msg, nil
	})
	if err != nil {
		return nil, fmt.Errorf("begin online backup: %w", err)
	}
	pin := beginResp.GetPin()
	if pin.GetBackupTs() == 0 || pin.GetLeaseRemainingMs() == 0 ||
		!bytes.Equal(pin.GetClusterIncarnation(), incarnation) || !bytes.Equal(pin.GetBackupId(), backupID) {
		return nil, errors.New("catalog returned an invalid online backup pin")
	}

	exportCtx, cancelExport := context.WithCancelCause(ctx)
	renewStop := make(chan struct{})
	var renewWG sync.WaitGroup
	stopRenew := sync.OnceFunc(func() {
		close(renewStop)
		renewWG.Wait()
	})
	defer func() {
		stopRenew()
		cancelExport(nil)
		releaseCtx, releaseCancel := context.WithTimeout(context.WithoutCancel(ctx), catalogRPCTimeout)
		_, releaseErr := callCatalogLeader(releaseCtx, pool, func(hop context.Context, c *onlineStoreClient) (*cluster.ReleaseOnlineBackupResponse, error) {
			resp, err := c.backupAdmin.ReleaseOnlineBackup(hop, connect.NewRequest(&cluster.ReleaseOnlineBackupRequest{
				ClusterIncarnation: incarnation,
				BackupId:           backupID,
				ExpectedBackupTs:   pin.BackupTs,
			}))
			if err != nil {
				return nil, err
			}
			return resp.Msg, nil
		})
		releaseCancel()
		if err == nil && releaseErr != nil {
			// Manifest is already valid, or backup failed before publication; log/ignore best-effort release failure only if pin already expired.
			_ = releaseErr
		}
	}()

	// An older Catalog can issue a cut that format 6 rejects. Release
	// that pin before returning and never publish an unusable manifest.
	if pin.BackupTs > catalog.MaxBackupTimestamp {
		return nil, catalog.ErrExhausted
	}

	renew := func() (uint64, error) {
		resp, err := callCatalogLeader(exportCtx, pool, func(hop context.Context, c *onlineStoreClient) (*cluster.RenewOnlineBackupResponse, error) {
			r, err := c.backupAdmin.RenewOnlineBackup(hop, connect.NewRequest(&cluster.RenewOnlineBackupRequest{
				ClusterIncarnation: incarnation,
				BackupId:           backupID,
				ExpectedBackupTs:   pin.BackupTs,
				TtlMs:              ttlMs,
			}))
			if err != nil {
				return nil, err
			}
			return r.Msg, nil
		})
		if err != nil {
			return 0, err
		}
		current := resp.GetPin()
		if current.GetBackupTs() != pin.BackupTs || current.GetLeaseRemainingMs() == 0 ||
			!bytes.Equal(current.GetClusterIncarnation(), incarnation) || !bytes.Equal(current.GetBackupId(), backupID) {
			return 0, errors.New("catalog did not confirm the original online backup pin")
		}
		return current.GetLeaseRemainingMs(), nil
	}

	renewWG.Add(1)
	go func() {
		defer renewWG.Done()
		if err := maintainOnlineLease(exportCtx, renewStop, ttlMs, pin.GetLeaseRemainingMs(), renew); err != nil {
			cancelExport(fmt.Errorf("renew online backup lease: %w", err))
		}
	}()

	manifest := &Manifest{
		Format:      formatVersion,
		CutID:       cfg.CutID,
		BackupID:    backupID,
		Incarnation: incarnation,
		Timestamp:   pin.GetBackupTs(),
		CreatedAt:   time.Now().UTC(),
	}

	logical := sha256.New()
	var cursor []byte
	var snapshot mvcc.RegistryCut
	for len(manifest.Shards) < maxOnlineRangeCount {
		if err := context.Cause(exportCtx); err != nil {
			return nil, err
		}
		probeKey := cursor
		if len(probeKey) == 0 {
			probeKey = mvcc.MinPhysicalPosition
		}
		lookupResp, err := callCatalogLeader(exportCtx, pool, func(hop context.Context, c *onlineStoreClient) (*cluster.LookupShardResponse, error) {
			resp, err := c.placement.LookupShard(hop, connect.NewRequest(&cluster.LookupShardRequest{
				PhysicalKey: probeKey,
			}))
			if err != nil {
				return nil, err
			}
			return resp.Msg, nil
		})
		if err != nil {
			return nil, fmt.Errorf("lookup shard at cursor %x: %w", cursor, err)
		}
		route := lookupResp.GetRoute()
		if route == nil || !bytes.Equal(route.GetTarget().GetClusterIncarnation(), incarnation) || !mvcc.Contains(route.GetRange(), cursor) {
			select {
			case <-exportCtx.Done():
				return nil, context.Cause(exportCtx)
			case <-time.After(25 * time.Millisecond):
				continue
			}
		}

		shardID := uint64(len(manifest.Shards) + 2)
		cut, coveredEnd, exportErr := exportSubrange(exportCtx, pool, cfg.Destination, shardID, route, backupID, pin.GetBackupTs(), cursor, cfg.MaxChunkBytes)
		if exportErr != nil {
			if !isRetryableExportErr(exportCtx, exportErr) {
				return nil, fmt.Errorf("export backup range at cursor %x: %w", cursor, exportErr)
			}
			select {
			case <-exportCtx.Done():
				return nil, context.Cause(exportCtx)
			case <-time.After(40 * time.Millisecond):
				continue
			}
		}
		if err := verifyShard(exportCtx, cfg.Destination, cut, pin.GetBackupTs(), logical, &snapshot); err != nil {
			return nil, err
		}
		manifest.Shards = append(manifest.Shards, cut)
		if cfg.OnRangeExported != nil {
			if err := cfg.OnRangeExported(exportCtx, len(manifest.Shards)-1, bytes.Clone(coveredEnd)); err != nil {
				return nil, err
			}
		}
		if len(coveredEnd) == 0 {
			break
		}
		cursor = bytes.Clone(coveredEnd)
	}
	if len(manifest.Shards) == 0 || manifest.Shards[len(manifest.Shards)-1].Route.GetRange().GetEnd() != nil {
		return nil, errors.New("online backup did not complete full physical keyspace coverage")
	}

	copy(manifest.LogicalHash[:], logical.Sum(nil))
	body, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}
	if len(body) >= maxMetadataBytes {
		return nil, errors.New("backup manifest exceeds its metadata size limit")
	}
	if err := checkpoint.CheckSpace(cfg.Destination, uint64(len(body))+1); err != nil {
		return nil, err
	}
	if err := syncDirectory(cfg.Destination); err != nil {
		return nil, err
	}
	// Join periodic renewals before the final confirmation so that a late
	// rejection cannot race manifest publication. The ID alone is reusable.
	stopRenew()
	if _, err := renew(); err != nil {
		return nil, fmt.Errorf("confirm active backup lease before manifest publication: %w", err)
	}
	if err := writeAtomic(filepath.Join(cfg.Destination, manifestName), append(body, '\n')); err != nil {
		return nil, err
	}
	return manifest, nil
}

func orderedRouteCandidates(pool *onlinePool, route *cluster.ShardRoute) []*onlineStoreClient {
	var leaders, voters []*onlineStoreClient
	for _, rep := range route.GetReplicas() {
		if rep.GetLearner() || rep.GetStore().GetStoreId() == 0 || rep.GetStore().GetOrigin() == "" {
			continue
		}
		client := pool.getOrCreate(rep.GetStore().GetStoreId(), rep.GetStore().GetOrigin())
		if route.GetLeaderReplicaId() != 0 && rep.GetReplicaId() == route.GetLeaderReplicaId() {
			leaders = append(leaders, client)
		} else {
			voters = append(voters, client)
		}
	}
	return append(leaders, voters...)
}

func exportSubrange(
	ctx context.Context,
	pool *onlinePool,
	destination string,
	shardID uint64,
	route *cluster.ShardRoute,
	backupID []byte,
	backupTs uint64,
	cursor []byte,
	maxChunkBytes uint32,
) (Shard, []byte, error) {
	candidates := orderedRouteCandidates(pool, route)
	if len(candidates) == 0 {
		return Shard{}, nil, connect.NewError(connect.CodeUnavailable, errors.New("route has no serving voters"))
	}
	var lastErr error
	for _, candidate := range candidates {
		cut, coveredEnd, err := exportSubrangeFromPeer(ctx, candidate, destination, shardID, route.GetTarget(), backupID, backupTs, cursor, maxChunkBytes)
		if err == nil {
			return cut, coveredEnd, nil
		}
		if !isRetryableExportErr(ctx, err) {
			return Shard{}, nil, err
		}
		lastErr = err
	}
	return Shard{}, nil, lastErr
}

func exportSubrangeFromPeer(
	ctx context.Context,
	peer *onlineStoreClient,
	destination string,
	shardID uint64,
	target *cluster.ShardTarget,
	backupID []byte,
	backupTs uint64,
	cursor []byte,
	maxChunkBytes uint32,
) (_ Shard, _ []byte, err error) {
	if err := checkpoint.CheckSpace(destination, uint64(len(mvcc.BackupShardMagic))); err != nil {
		return Shard{}, nil, err
	}
	stream, err := peer.storeBackup.ExportBackupRange(ctx, connect.NewRequest(&cluster.ExportBackupRangeRequest{
		Target:        target,
		BackupId:      backupID,
		BackupTs:      backupTs,
		PhysicalRange: &cluster.PhysicalKeyRange{Start: bytes.Clone(cursor)},
		MaxChunkBytes: maxChunkBytes,
	}))
	if err != nil {
		return Shard{}, nil, err
	}
	defer func() { _ = stream.Close() }()

	tmpFile, err := os.CreateTemp(destination, ".export-shard-*")
	if err != nil {
		return Shard{}, nil, err
	}
	tmpPath := tmpFile.Name()
	committedFile := false
	defer func() {
		if !committedFile {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	imageHash := sha256.New()
	var imageBytes byteCounter
	buf := bufio.NewWriterSize(io.MultiWriter(tmpFile, imageHash, &imageBytes), 64<<10)
	if _, err := buf.WriteString(mvcc.BackupShardMagic); err != nil {
		return Shard{}, nil, err
	}

	var (
		gotHeader   bool
		headerRange *cluster.PhysicalKeyRange
		complete    *cluster.BackupRangeComplete
		streamedRec uint64
		logicalHash = sha256.New()
	)
	for stream.Receive() {
		msg := stream.Msg()
		switch frame := msg.GetFrame().(type) {
		case *cluster.ExportBackupRangeResponse_Header:
			if gotHeader || complete != nil || frame.Header.GetRoute() == nil {
				return Shard{}, nil, connect.NewError(connect.CodeDataLoss, errors.New("invalid backup stream header sequence"))
			}
			gotHeader = true
			headerRange = frame.Header.GetRoute().GetRange()
			if headerRange == nil || !bytes.Equal(headerRange.GetStart(), cursor) {
				return Shard{}, nil, connect.NewError(connect.CodeDataLoss, errors.New("backup stream header start does not match requested cursor"))
			}
		case *cluster.ExportBackupRangeResponse_Batch:
			if !gotHeader || complete != nil {
				return Shard{}, nil, connect.NewError(connect.CodeDataLoss, errors.New("backup record batch received outside active stream"))
			}
			var batchBytes uint64
			for _, rec := range frame.Batch.GetRecords() {
				address := mvcc.PhysicalPosition(rec.GetKeyspace(), rec.GetLogicalKey())
				batchBytes += uint64(1 + 4 + len(address) + 8 + 4 + len(rec.GetValue()))
			}
			if batchBytes > 0 {
				if err := checkpoint.CheckSpace(destination, batchBytes); err != nil {
					return Shard{}, nil, err
				}
			}
			for _, rec := range frame.Batch.GetRecords() {
				address := mvcc.PhysicalPosition(rec.GetKeyspace(), rec.GetLogicalKey())
				if err := mvcc.WriteBackupEntry(buf, rec); err != nil {
					return Shard{}, nil, err
				}
				mvcc.DigestBackupRecord(logicalHash, mvcc.MessageBackupAddress(rec.GetPrivateFamily(), address), rec.GetValue())
				streamedRec++
			}
		case *cluster.ExportBackupRangeResponse_Complete:
			if !gotHeader || complete != nil || frame.Complete == nil {
				return Shard{}, nil, connect.NewError(connect.CodeDataLoss, errors.New("invalid backup stream completion sequence"))
			}
			complete = frame.Complete
		default:
			return Shard{}, nil, connect.NewError(connect.CodeDataLoss, errors.New("unknown backup stream frame"))
		}
	}
	if err := stream.Err(); err != nil {
		return Shard{}, nil, err
	}
	if !gotHeader || complete == nil {
		return Shard{}, nil, connect.NewError(connect.CodeUnavailable, errors.New("incomplete backup stream"))
	}
	var coveredEnd []byte
	if len(complete.GetCoveredEnd()) > 0 {
		coveredEnd = bytes.Clone(complete.GetCoveredEnd())
		if !mvcc.ValidPhysicalPosition(coveredEnd) || bytes.Compare(coveredEnd, cursor) <= 0 {
			return Shard{}, nil, connect.NewError(connect.CodeDataLoss, errors.New("backup stream covered_end did not advance cursor"))
		}
	}
	if !bytes.Equal(headerRange.GetEnd(), coveredEnd) {
		return Shard{}, nil, connect.NewError(connect.CodeDataLoss, errors.New("backup stream covered_end differs from header clipped range"))
	}
	if streamedRec != complete.GetRecordCount() || !bytes.Equal(logicalHash.Sum(nil), complete.GetRangeSha256()) {
		return Shard{}, nil, connect.NewError(connect.CodeDataLoss, errors.New("backup stream record count or SHA-256 mismatch"))
	}
	if err := errors.Join(buf.Flush(), tmpFile.Sync(), tmpFile.Close()); err != nil {
		return Shard{}, nil, err
	}
	finalName := shardFile(shardID)
	if err := os.Rename(tmpPath, filepath.Join(destination, finalName)); err != nil {
		return Shard{}, nil, err
	}
	committedFile = true
	var startCopy []byte
	if len(cursor) > 0 {
		startCopy = bytes.Clone(cursor)
	}
	incarnation := bytes.Clone(target.GetClusterIncarnation())
	cut := Shard{
		Route: &cluster.ShardRoute{
			Target: &cluster.ShardTarget{
				ShardId:            shardID,
				RangeEpoch:         1,
				MembershipVersion:  1,
				ClusterIncarnation: incarnation,
			},
			Range: &cluster.PhysicalKeyRange{
				Start: startCopy,
				End:   coveredEnd,
			},
		},
		Image: Artifact{
			File:   finalName,
			Bytes:  uint64(imageBytes),
			SHA256: [32]byte(imageHash.Sum(nil)),
		},
		ImageDigest: mvcc.ImageDigest{
			Records:      streamedRec,
			LogicalHash:  [32]byte(complete.GetRangeSha256()),
			DecisionHash: sha256.Sum256(nil),
		},
	}
	return cut, coveredEnd, nil
}

type byteCounter uint64

func (c *byteCounter) Write(p []byte) (int, error) {
	*c += byteCounter(len(p))
	return len(p), nil
}

func shardFile(id uint64) string { return fmt.Sprintf("shard-%d.bin", id) }

type Verified struct {
	Manifest  Manifest
	Topics    mvcc.RegistryCut
	directory string
}

// Load streams the entire cut to verify format, checksums and complete range
// coverage before touching any new Store. Only the manifest stays in memory.
func Load(ctx context.Context, directory string) (*Verified, error) {
	verified := &Verified{directory: directory}
	m := &verified.Manifest
	if err := readJSON(filepath.Join(directory, manifestName), m); err != nil {
		return nil, err
	}
	if m.Format != formatVersion || len(m.Incarnation) != 16 || len(m.BackupID) != 16 ||
		m.CreatedAt.IsZero() || m.Timestamp == 0 || m.Timestamp > catalog.MaxBackupTimestamp || !validCutID(m.CutID) || len(m.Shards) == 0 {
		return nil, errors.New("unsupported or incomplete cluster backup manifest")
	}
	ids := make(map[uint64]bool, len(m.Shards))
	logical := sha256.New()
	var prior []byte
	for i, shard := range m.Shards {
		target, bounds := shard.Route.GetTarget(), shard.Route.GetRange()
		id := target.GetShardId()
		if id <= 1 || ids[id] || target.RangeEpoch == 0 || target.MembershipVersion == 0 ||
			!bytes.Equal(target.ClusterIncarnation, m.Incarnation) || bounds == nil || !bytes.Equal(prior, bounds.Start) ||
			(bounds.Start != nil && !mvcc.ValidPhysicalPosition(bounds.Start)) ||
			(i < len(m.Shards)-1 && (!mvcc.ValidPhysicalPosition(bounds.End) || bytes.Compare(bounds.Start, bounds.End) >= 0)) ||
			(i == len(m.Shards)-1 && bounds.End != nil) {
			return nil, errors.New("backup manifest contains incomplete or overlapping shard ranges")
		}
		ids[id], prior = true, bounds.End
		if err := verifyShard(ctx, directory, shard, m.Timestamp, logical, &verified.Topics); err != nil {
			return nil, err
		}
	}
	if !bytes.Equal(m.LogicalHash[:], logical.Sum(nil)) {
		return nil, errors.New("cluster logical content does not match the manifest")
	}
	return verified, nil
}

func verifyShard(ctx context.Context, dir string, shard Shard, floor uint64, logical hash.Hash, topics *mvcc.RegistryCut) error {
	id := shard.Route.GetTarget().GetShardId()
	return readArtifact(ctx, dir, shard.Image, shardFile(id), func(reader io.Reader) error {
		digest, err := topics.Digest(ctx, reader, shard.Route.Range, floor, logical)
		if err != nil || digest != shard.ImageDigest {
			return errors.Join(fmt.Errorf("shard %d logical content does not match the manifest", id), err)
		}
		return nil
	})
}

// RestoreShard verifies the image again while building the generation; the
// previously verified cut is not assumed to be unchanged on disk.
func (v *Verified) RestoreShard(ctx context.Context, index int, m *mvcc.Machine, route *cluster.ShardRoute) (err error) {
	shard := v.Manifest.Shards[index]
	if !proto.Equal(route.GetRange(), shard.Route.Range) {
		return errors.New("restore route does not match the backup shard range")
	}
	var staged *mvcc.PreparedRestore
	defer func() {
		if staged != nil {
			err = errors.Join(err, staged.Close())
		}
	}()
	err = readArtifact(ctx, v.directory, shard.Image, shardFile(shard.Route.Target.ShardId), func(reader io.Reader) error {
		var err error
		staged, err = m.PrepareBackup(ctx, reader, route, v.Manifest.Timestamp, shard.Image.SHA256, shard.ImageDigest)
		return err
	})
	if err != nil {
		return err
	}
	return staged.Publish()
}

func readArtifact(ctx context.Context, directory string, artifact Artifact, expectedName string, consume func(io.Reader) error) (err error) {
	if artifact.File != expectedName || artifact.Bytes == 0 || artifact.Bytes >= math.MaxInt64 {
		return errors.New("invalid backup image metadata")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	path := filepath.Join(directory, expectedName)
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || uint64(info.Size()) != artifact.Bytes {
		return fmt.Errorf("backup image %s has unexpected size or file type", expectedName)
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	opened, err := file.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(info, opened) || uint64(opened.Size()) != artifact.Bytes {
		return fmt.Errorf("backup image %s changed before verification", expectedName)
	}
	sum := sha256.New()
	input := &io.LimitedReader{R: cutReader{ctx: ctx, Reader: file}, N: int64(artifact.Bytes) + 1}
	reader := io.TeeReader(input, sum)
	if consume != nil {
		if err := consume(reader); err != nil {
			return err
		}
	}
	if _, err := io.Copy(io.Discard, reader); err != nil {
		return err
	}
	if input.N != 1 || [32]byte(sum.Sum(nil)) != artifact.SHA256 {
		return fmt.Errorf("backup image %s does not match its manifest", expectedName)
	}
	return ctx.Err()
}

type cutReader struct {
	ctx context.Context
	io.Reader
}

func (r cutReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}
