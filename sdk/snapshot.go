package sdk

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
	"github.com/anaregdesign/hitch/sdk/internal/routing"
	"google.golang.org/protobuf/proto"
)

// ErrSnapshotExpired indicates a closed, expired or no longer protected cut.
// A caller requiring a single consistent result must discard partial pages.
var ErrSnapshotExpired = routing.ErrSnapshotExpired

// Snapshot reads one immutable MVCC cut across a Keyspace. Calls may run
// concurrently. A read never renews the lease or moves to a newer cut.
type Snapshot struct {
	space     *Keyspace
	lease     *cluster.SnapshotLease
	deadline  time.Time
	cursorKey [32]byte
	closed    atomic.Bool
}

// OpenSnapshot pins a Catalog cut for up to ttl, a whole number of
// milliseconds in [1 ms, 60 s]. Its context controls acquisition only.
// Close releases the retention hold early. Otherwise it expires automatically.
func (k *Keyspace) OpenSnapshot(ctx context.Context, ttl time.Duration) (*Snapshot, error) {
	if k == nil || k.client == nil || ttl < time.Millisecond || ttl > time.Minute || ttl%time.Millisecond != 0 {
		return nil, invalidRequest("a Keyspace and whole-millisecond Snapshot TTL in [1 ms, 60 s] are required")
	}
	ctx, cancel := context.WithTimeout(ctx, k.client.operationTimeout)
	defer cancel()
	r := k.client.router
	route, err := r.Refresh(ctx, append([]byte(k.name), 0))
	if err != nil {
		return nil, publicError(err)
	}
	request := &cluster.OpenSnapshotRequest{ClusterIncarnation: route.Target.ClusterIncarnation, SnapshotId: make([]byte, 16), Keyspace: k.name, TtlMs: uint64(ttl.Milliseconds())}
	if _, err := rand.Read(request.SnapshotId); err != nil {
		return nil, err
	}
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return nil, err
	}
	// Start before the first transport attempt. Retries, network latency and
	// queues consume the budget, even if a Catalog leader changes.
	start := time.Now()
	acquire, stop := context.WithTimeout(ctx, ttl)
	defer stop()
	reply, err := r.OpenSnapshot(acquire, request)
	if err != nil {
		if time.Since(start) >= ttl {
			return nil, ErrSnapshotExpired
		}
		return nil, publicError(err)
	}
	l := reply.GetLease()
	if l.GetReadTs() == 0 || !bytes.Equal(l.ClusterIncarnation, request.ClusterIncarnation) || !bytes.Equal(l.SnapshotId, request.SnapshotId) || l.Keyspace != k.name || l.ExpiresUnixMs == 0 || reply.RemainingMs > request.TtlMs {
		return nil, publicError(connect.NewError(connect.CodeInternal, errors.New("invalid snapshot lease")))
	}
	until := start.Add(time.Duration(reply.RemainingMs) * time.Millisecond)
	if !time.Now().Before(until) {
		return nil, ErrSnapshotExpired
	}
	reader := &Client{router: r, coordinator: r.SnapshotReader(l), operationTimeout: k.client.operationTimeout}
	return &Snapshot{space: &Keyspace{name: k.name, client: reader}, lease: l, deadline: until, cursorKey: key}, nil
}

// Close prevents further use immediately, including when the release RPC
// fails. Repeating Close retries the release of this exact lease.
func (s *Snapshot) Close(ctx context.Context) error {
	if s == nil || s.space == nil {
		return nil
	}
	if !s.closed.Swap(true) {
		s.space.client.coordinator.Close()
	}
	ctx, cancel := context.WithTimeout(ctx, s.space.client.operationTimeout)
	defer cancel()
	if err := s.space.client.router.CloseSnapshot(ctx, s.lease); err != nil {
		return publicError(err)
	}
	return nil
}

func (s *Snapshot) expired() bool {
	return s == nil || s.space == nil || s.closed.Load() || !time.Now().Before(s.deadline)
}

type snapshotRequest interface {
	keyspaceRequest
	GetReadView() []byte
}

func snapshotRead[Req snapshotRequest, Resp any](ctx context.Context, s *Snapshot, q Req, bind func(Req, string) Req, read func(*kv.Coordinator, context.Context, Req) (*Resp, error)) (*Resp, error) {
	if s.expired() {
		return nil, ErrSnapshotExpired
	}
	if len(q.GetReadView()) != 0 {
		return nil, invalidRequest("Snapshot reads cannot carry a ReadView")
	}
	ctx, cancel := context.WithDeadline(ctx, s.deadline)
	defer cancel()
	out, err := executeShallow(ctx, s.space, q, bind, read)
	if errors.Is(err, ErrSnapshotExpired) && !s.closed.Swap(true) {
		// Once the Catalog has refused this cut, a later clock change must
		// never revive the handle.
		s.space.client.coordinator.Close()
	}
	if s.expired() {
		return nil, ErrSnapshotExpired
	}
	if err == nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return out, err
}

// Get reads one record as of the snapshot, including a possible absence.
func (s *Snapshot) Get(ctx context.Context, q *pb.GetRequest) (*pb.GetResponse, error) {
	return snapshotRead(ctx, s, q, bindGetRequest, (*kv.Coordinator).Get)
}

// BatchGet preserves input order, duplicates and absences across shards.
func (s *Snapshot) BatchGet(ctx context.Context, q *pb.BatchGetRequest) (*pb.BatchGetResponse, error) {
	return snapshotRead(ctx, s, q, bindBatchGetRequest, (*kv.Coordinator).SnapshotBatchGet)
}

// Scan reads one page. A continuation belongs only to this handle and range.
// Keep the original bounds, including on an empty page with a continuation.
func (s *Snapshot) Scan(ctx context.Context, q *pb.ScanRequest) (*pb.ScanResponse, error) {
	if s.expired() {
		return nil, ErrSnapshotExpired
	}
	if proto.Size(q) > kv.MaxMessageBytes {
		return nil, publicError(connect.NewError(connect.CodeResourceExhausted, errors.New("snapshot scan request exceeds 4 MiB")))
	}
	if token := q.GetPageToken(); len(token) > 0 {
		if len(token) <= 1+sha256.Size || token[0] != 'S' || !hmac.Equal(token[1:1+sha256.Size], s.cursorMAC(token[1+sha256.Size:])) {
			return nil, ErrInvalidCursor
		}
		q = bindScanRequest(q, q.Keyspace)
		q.PageToken = token[1+sha256.Size:]
	}
	out, err := snapshotRead(ctx, s, q, bindScanRequest, (*kv.Coordinator).Scan)
	if err != nil {
		return nil, err
	}
	if token := out.NextPageToken; len(token) > 0 {
		out.NextPageToken = append(append([]byte{'S'}, s.cursorMAC(token)...), token...)
		if proto.Size(out) > kv.MaxMessageBytes {
			return nil, publicError(connect.NewError(connect.CodeResourceExhausted, errors.New("snapshot scan response exceeds 4 MiB")))
		}
	}
	if s.expired() {
		return nil, ErrSnapshotExpired
	}
	return out, nil
}

func (s *Snapshot) cursorMAC(token []byte) []byte {
	h := hmac.New(sha256.New, s.cursorKey[:])
	h.Write(token)
	return h.Sum(nil)
}
