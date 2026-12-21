package sdk_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/proto"
)

func batchGateway(t *testing.T, p *testPKI, direct *sdk.Client) (*sdk.Client, http.Handler) {
	t.Helper()
	_, handler := sdk.NewGatewayKVHandler(func(_ context.Context, name string) (*sdk.Client, error) {
		if name != "app" {
			return nil, connect.NewError(connect.CodePermissionDenied, errors.New("no grant"))
		}
		return direct, nil
	}, func(context.Context) []byte { return make([]byte, 32) })
	server := p.serve(t, "gateway", "one", handler)
	g, err := sdk.NewGatewayClient(sdk.GatewayConfig{
		Endpoint: server.URL, Credentials: sdk.Credentials{
			Certificate: p.mint(t, "client", "consumer", x509.ExtKeyUsageClientAuth), RootCAs: p.pool,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Close)
	return g, handler
}

// The first validation races a write to b after the SDK read its old revision.
type batchValidationStore struct {
	testStore
	clock                         atomic.Uint64
	prewrites, rollbacks, commits atomic.Int32
	changed                       atomic.Bool
}

func (s *batchValidationStore) AllocateTimestamp(context.Context, *connect.Request[cluster.AllocateTimestampRequest]) (*connect.Response[cluster.AllocateTimestampResponse], error) {
	ts := s.clock.Add(1)
	return connect.NewResponse(&cluster.AllocateTimestampResponse{
		FirstTimestamp: ts, LastTimestamp: ts, ClusterIncarnation: []byte("sdk-cluster"),
	}), nil
}

func (s *batchValidationStore) Prewrite(_ context.Context, q *connect.Request[cluster.PrewriteRequest]) (*connect.Response[cluster.PrewriteResponse], error) {
	s.prewrites.Add(1)
	for _, check := range q.Msg.WriteSet.Checks {
		if string(check.Check.Key) == "b" {
			s.changed.Store(true)
			if string(check.Check.GetRevision()) != "new" {
				return connect.NewResponse(&cluster.PrewriteResponse{Result: &cluster.PrewriteResponse_ConditionFailed{
					ConditionFailed: &kv.ConditionFailed{CheckIndex: check.RequestIndex},
				}}), nil
			}
		}
	}
	return connect.NewResponse(&cluster.PrewriteResponse{Result: &cluster.PrewriteResponse_Prepared{
		Prepared: &cluster.Prepared{MinCommitTs: q.Msg.Transaction.StartTs + 1},
	}}), nil
}

func (s *batchValidationStore) FinishPrimary(_ context.Context, q *connect.Request[cluster.FinishPrimaryRequest]) (*connect.Response[cluster.FinishPrimaryResponse], error) {
	status := new(cluster.PrimaryStatus)
	if commit := q.Msg.GetCommit(); commit != nil {
		s.commits.Add(1)
		status.State = &cluster.PrimaryStatus_Committed{Committed: &cluster.Committed{CommitTs: commit.CommitTs}}
	} else {
		s.rollbacks.Add(1)
		status.State = &cluster.PrimaryStatus_RolledBack{RolledBack: &cluster.RolledBack{ConditionFailed: q.Msg.GetRollback().ConditionFailed}}
	}
	return connect.NewResponse(&cluster.FinishPrimaryResponse{Status: status}), nil
}

func (s *batchValidationStore) ResolveLocks(context.Context, *connect.Request[cluster.ResolveLocksRequest]) (*connect.Response[cluster.ResolveLocksResponse], error) {
	return connect.NewResponse(&cluster.ResolveLocksResponse{}), nil
}

func TestGatewayBatchGetKeysSplitAndConsistentBatchGetRetry(t *testing.T) {
	p := newTestPKI(t)
	s := new(batchValidationStore)
	mux := http.NewServeMux()
	mux.Handle(clusterv1connect.NewPlacementServiceHandler(s))
	mux.Handle(clusterv1connect.NewStoreKVServiceHandler(s))
	mux.Handle(clusterv1connect.NewTransactionServiceHandler(s))
	seed := p.seed(t, 1, mux)
	var split atomic.Bool
	var reads atomic.Int32
	s.lookup = func(pos []byte) (*cluster.ShardRoute, error) {
		r := testShard(seed)
		if split.Load() {
			r.Target.RangeEpoch++
			cut := []byte("app\x00m")
			if bytes.Compare(pos, cut) < 0 {
				r.Range.End = cut
			} else {
				r.Target.ShardId, r.Range.Start = 3, cut
			}
		}
		return r, nil
	}
	s.batchGet = func(q *cluster.BatchGetRequest) (*kv.BatchGetResponse, error) {
		if q.Target.RangeEpoch == 1 {
			split.Store(true)
			d, err := connect.NewErrorDetail(&cluster.RoutingFailure{Reason: cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET})
			if err != nil {
				return nil, err
			}
			e := connect.NewError(connect.CodeFailedPrecondition, errors.New("split"))
			e.AddDetail(d)
			return nil, e
		}
		out := new(kv.BatchGetResponse)
		for _, k := range q.Request.Keys {
			if (q.Target.ShardId == 2) != (string(k) < "m") {
				t.Errorf("misrouted key %q on shard %d", k, q.Target.ShardId)
			}
			r := &kv.Record{Key: k, Revision: []byte("old")}
			switch string(k) {
			case "b":
				reads.Add(1)
				if s.changed.Load() {
					r.Revision = []byte("new")
				}
			case "missing":
				r = nil
			}
			out.Results = append(out.Results, &kv.BatchGetResult{Record: r})
		}
		return out, nil
	}
	direct := p.client(t, nil, seed)
	gateway, handler := batchGateway(t, p, direct)
	keys := [][]byte{[]byte("b"), []byte("z"), []byte("missing"), []byte("a"), []byte("b")}
	for _, c := range []*sdk.Client{gateway, direct} {
		space, err := c.Keyspace("app")
		if err != nil {
			t.Fatal(err)
		}
		rows, err := space.BatchGetKeys(t.Context(), keys)
		if n := reads.Swap(0); err != nil || len(rows) != len(keys) || n != 1 || s.clock.Load() != 0 || s.prewrites.Load() != 0 {
			t.Fatalf("independent read = %v, %v, b reads=%d timestamps=%d prewrites=%d", rows, err, n, s.clock.Load(), s.prewrites.Load())
		}
		for i, row := range rows {
			if i == 2 && row.Record != nil || i != 2 && (!bytes.Equal(row.GetRecord().GetKey(), keys[i]) || string(row.GetRecord().GetRevision()) != "old") {
				t.Fatalf("row %d = %v", i, row)
			}
		}
		rows[0].Record.Revision[0] = 'X'
		if string(rows[4].Record.Revision) != "old" {
			t.Fatal("duplicate observations share storage")
		}
	}
	// Exercise the handler's binary fast path and decoded fallback directly.
	// A caller supplying a read view still gets the normal cross-shard rejection.
	server := httptest.NewServer(handler)
	defer server.Close()
	for _, opts := range [][]connect.ClientOption{nil, {connect.WithProtoJSON()}} {
		client := kvv1connect.NewKVServiceClient(server.Client(), server.URL, opts...)
		for _, tc := range []struct {
			view   []byte
			code   connect.Code
			reason kv.ErrorReason
		}{
			{[]byte("view"), connect.CodeAborted, kv.ErrorReason_ERROR_REASON_READ_VIEW_CHANGED},
			{nil, connect.CodeFailedPrecondition, kv.ErrorReason_ERROR_REASON_CROSS_SHARD},
		} {
			req := connect.NewRequest(&kv.BatchGetRequest{Keyspace: "app", Keys: keys, ReadView: tc.view})
			req.Header().Set("Hitch-Single-Shard", "1")
			_, err := client.BatchGet(t.Context(), req)
			var wire *connect.Error
			if !errors.As(err, &wire) || wire.Code() != tc.code || len(wire.Details()) != 1 {
				t.Fatalf("hint with view %q: %v", tc.view, err)
			}
			// Expose only the public reason, never a Store route.
			d, err := wire.Details()[0].Value()
			if err != nil || !proto.Equal(d, &kv.ErrorDetail{Reason: tc.reason}) {
				t.Fatalf("hint with view %q: detail %v, %v", tc.view, d, err)
			}
		}
	}
	space, _ := gateway.Keyspace("app")
	out, err := space.BatchGet(t.Context(), &sdk.BatchGetRequest{Keys: keys})
	if err != nil || len(out.GetResults()) != len(keys) || s.rollbacks.Load() != 1 || s.commits.Load() != 1 ||
		reads.Load() != 2 || string(out.Results[0].Record.Revision) != "new" || !proto.Equal(out.Results[0], out.Results[4]) {
		t.Fatalf("consistent read = %v, %v, rollbacks=%d commits=%d", out, err, s.rollbacks.Load(), s.commits.Load())
	}
}

func TestGatewayBatchGetKeysLimitsAndErrors(t *testing.T) {
	p := newTestPKI(t)
	var active, calls atomic.Int32
	s := &testStore{batchGet: func(q *cluster.BatchGetRequest) (*kv.BatchGetResponse, error) {
		calls.Add(1)
		n := active.Add(1)
		defer active.Add(-1)
		if n > 8 || len(q.Request.Keys) > 128 || proto.Size(q.Request) > 4<<20 {
			t.Error("batch exceeded worker or message limits")
		}
		out := new(kv.BatchGetResponse)
		for _, k := range q.Request.Keys {
			r := &kv.Record{Key: k, Revision: []byte("rev")}
			switch k[0] {
			case 'x':
				return nil, connect.NewError(connect.CodeAborted, errors.New("aborted read"))
			case 'v':
				r.Value = make([]byte, 512<<10)
			}
			out.Results = append(out.Results, &kv.BatchGetResult{Record: r})
		}
		return out, nil
	}}
	seed := p.seed(t, 1, s.handler())
	s.route.Store(testShard(seed))
	g, _ := batchGateway(t, p, p.client(t, nil, seed))
	space, _ := g.Keyspace("app")
	denied, _ := g.Keyspace("other")
	keys := [][]byte{[]byte("a")}
	if _, err := denied.BatchGetKeys(t.Context(), keys); !errors.Is(err, sdk.ErrPermissionDenied) {
		t.Fatalf("denied read = %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := space.BatchGetKeys(ctx, keys); !errors.Is(err, context.Canceled) || calls.Load() != 0 {
		t.Fatalf("canceled read = %v, dispatched=%d", err, calls.Load())
	}
	if rows, err := space.BatchGetKeys(t.Context(), [][]byte{[]byte("a"), []byte("x")}); rows != nil || connect.CodeOf(err) != connect.CodeAborted || calls.Load() != 1 {
		t.Fatalf("failed read = %v, %v, dispatched=%d", rows, err, calls.Load())
	}
	for _, shape := range []struct {
		prefix string
		n      int
	}{{"k", 128*9 + 1}, {"v", 8}} { // Eight maximum values plus their envelopes exceed 4 MiB.
		keys := make([][]byte, shape.n)
		for i := range keys {
			keys[i] = fmt.Appendf(nil, "%s%d", shape.prefix, i)
		}
		rows, err := space.BatchGetKeys(t.Context(), keys)
		if err != nil || len(rows) != len(keys) {
			t.Fatalf("shape %v = %d rows, %v", shape, len(rows), err)
		}
		for i, row := range rows {
			if !bytes.Equal(row.GetRecord().GetKey(), keys[i]) || shape.prefix == "v" && len(row.GetRecord().GetValue()) != 512<<10 {
				t.Fatalf("incorrect record at index %d", i)
			}
		}
	}
}
