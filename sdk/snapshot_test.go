package sdk_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

type snapshotServer struct {
	clusterv1connect.UnimplementedSnapshotServiceHandler
	next    atomic.Uint64
	closed  atomic.Int64
	expired atomic.Bool
	calls   atomic.Int64
}

func (s *snapshotServer) OpenSnapshot(_ context.Context, req *connect.Request[cluster.OpenSnapshotRequest]) (*connect.Response[cluster.OpenSnapshotResponse], error) {
	q := req.Msg
	return connect.NewResponse(&cluster.OpenSnapshotResponse{
		Lease: &cluster.SnapshotLease{ClusterIncarnation: q.ClusterIncarnation, SnapshotId: q.SnapshotId, Keyspace: q.Keyspace, ReadTs: s.next.Add(1), ExpiresUnixMs: uint64(time.Now().UnixMilli()) + q.TtlMs}, RemainingMs: q.TtlMs,
	}), nil
}
func (s *snapshotServer) CloseSnapshot(_ context.Context, _ *connect.Request[cluster.CloseSnapshotRequest]) (*connect.Response[cluster.CloseSnapshotResponse], error) {
	s.closed.Add(1)
	return connect.NewResponse(new(cluster.CloseSnapshotResponse)), nil
}
func (s *snapshotServer) ReadSnapshot(_ context.Context, req *connect.Request[cluster.ReadSnapshotRequest]) (*connect.Response[cluster.ReadSnapshotResponse], error) {
	s.calls.Add(1)
	q := req.Msg
	if s.expired.Load() {
		err := connect.NewError(connect.CodeFailedPrecondition, errors.New("expired"))
		detail, _ := connect.NewErrorDetail(&cluster.SnapshotExpired{})
		err.AddDetail(detail)
		return nil, err
	}
	row := func(k []byte) *kv.Record {
		if string(k) == "absent" {
			return nil
		}
		return &kv.Record{Key: k, Value: []byte{byte(q.Lease.ReadTs)}}
	}
	out := new(cluster.ReadSnapshotResponse)
	switch {
	case q.GetGet() != nil:
		out.Result = &cluster.ReadSnapshotResponse_Get{Get: &cluster.GetResponse{Response: &kv.GetResponse{Record: row(q.GetGet().Request.Key)}}}
	case q.GetBatchGet() != nil:
		result := new(kv.BatchGetResponse)
		for _, key := range q.GetBatchGet().Request.Keys {
			result.Results = append(result.Results, &kv.BatchGetResult{Record: row(key)})
		}
		out.Result = &cluster.ReadSnapshotResponse_BatchGet{BatchGet: &cluster.BatchGetResponse{Response: result}}
	case q.GetScan() != nil:
		key := []byte("a")
		if q.GetScan().Target.ShardId == 3 {
			key = []byte("z")
		}
		out.Result = &cluster.ReadSnapshotResponse_Scan{Scan: &cluster.ScanResponse{Records: []*kv.Record{row(key)}}}
	}
	return connect.NewResponse(out), nil
}

func snapshotFixture(t *testing.T) (*sdk.Keyspace, *snapshotServer) {
	t.Helper()
	pki := newTestPKI(t)
	api := new(snapshotServer)
	store := new(testStore)
	mux := http.NewServeMux()
	mux.Handle(clusterv1connect.NewSnapshotServiceHandler(api))
	mux.Handle("/", store.handler())
	seed := pki.seed(t, 1, mux)
	split := []byte("books\x00m")
	store.lookup = func(position []byte) (*cluster.ShardRoute, error) {
		route := testShard(seed)
		if bytes.Compare(position, split) < 0 {
			route.Range.End = split
		} else {
			route.Range.Start = split
			route.Target.ShardId = 3
		}
		return route, nil
	}
	space, err := pki.client(t, nil, seed).Keyspace("books")
	if err != nil {
		t.Fatal(err)
	}
	return space, api
}

func TestExplicitSnapshotSDKBoundedCrossShardReads(t *testing.T) {
	k, api := snapshotFixture(t)
	ctx := t.Context()
	for _, invalid := range []time.Duration{0, -1, time.Microsecond, time.Minute + time.Millisecond} {
		if _, err := k.OpenSnapshot(ctx, invalid); err == nil {
			t.Errorf("accepted ttl %v", invalid)
		}
	}
	snap, err := k.OpenSnapshot(ctx, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	q := &kv.GetRequest{Key: []byte("z")}
	if got, err := snap.Get(ctx, q); err != nil || !bytes.Equal(got.GetRecord().GetValue(), []byte{1}) || q.Keyspace != "" {
		t.Fatalf("get %v %v", got, err)
	}
	if _, err := snap.Get(ctx, &kv.GetRequest{Key: []byte("a"), Keyspace: "other"}); err == nil {
		t.Fatal("accepted another Keyspace")
	}
	if _, err := snap.Get(ctx, &kv.GetRequest{Key: []byte("a"), ReadView: []byte("view")}); err == nil {
		t.Fatal("accepted ReadView")
	}
	rows, err := snap.BatchGet(ctx, &kv.BatchGetRequest{Keys: [][]byte{[]byte("z"), []byte("absent"), []byte("a"), []byte("z")}})
	if err != nil {
		t.Fatal(err)
	}
	if r := rows.Results; len(r) != 4 || r[1].Record != nil || string(r[0].Record.Key) != "z" || string(r[2].Record.Key) != "a" || r[3].Record == r[0].Record || !bytes.Equal(r[0].Record.Value, r[2].Record.Value) {
		t.Fatalf("batch = %v", rows)
	}
	page, err := snap.Scan(ctx, &kv.ScanRequest{})
	if err != nil || len(page.GetNextPageToken()) == 0 {
		t.Fatalf("first page %v %v", page, err)
	}
	next := &kv.ScanRequest{PageToken: page.NextPageToken}
	end, err := snap.Scan(ctx, next)
	if err != nil || len(end.GetNextPageToken()) != 0 || len(end.Records) != 1 || string(end.Records[0].Key) != "z" {
		t.Fatalf("next page %v %v", end, err)
	}
	other, err := k.OpenSnapshot(ctx, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Scan(ctx, next); !errors.Is(err, sdk.ErrInvalidCursor) {
		t.Fatalf("foreign continuation = %v", err)
	}
	if err := snap.Close(ctx); err != nil {
		t.Fatal(err)
	}
	before := api.calls.Load()
	if _, err := snap.Get(ctx, q); !errors.Is(err, sdk.ErrSnapshotExpired) || before != api.calls.Load() {
		t.Fatalf("closed get %v", err)
	}
	api.expired.Store(true)
	if _, err := other.Get(ctx, q); !errors.Is(err, sdk.ErrSnapshotExpired) || before+1 != api.calls.Load() {
		t.Fatalf("remote expiry %v", err)
	}
	api.expired.Store(false)
	if _, err := other.Get(ctx, q); !errors.Is(err, sdk.ErrSnapshotExpired) || before+1 != api.calls.Load() {
		t.Fatalf("expired handle was revived: %v", err)
	}
	if err := other.Close(ctx); err != nil || api.closed.Load() != 2 {
		t.Fatalf("release %v", err)
	}
}
