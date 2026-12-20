package integration

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"github.com/anaregdesign/hitch/sdk"
)

type responseDropGateway struct {
	kvv1connect.UnimplementedKVServiceHandler
	upstream kvv1connect.KVServiceClient
	commit   bool
	calls    atomic.Int32
	forwards atomic.Int32
}

func (g *responseDropGateway) Apply(ctx context.Context, req *connect.Request[kv.ApplyRequest]) (*connect.Response[kv.ApplyResponse], error) {
	g.calls.Add(1)
	if g.commit {
		g.forwards.Add(1)
		reply, err := g.upstream.Apply(ctx, connect.NewRequest(req.Msg))
		if err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
		if reply.Msg.GetApplied() == nil {
			return nil, connect.NewError(connect.CodeInternal, errors.New("upstream failed to commit the response-drop fixture"))
		}
	}
	// The authenticated public call reached this server. Suppress the whole
	// response, including status details, on a real HTTP/2 stream.
	panic(http.ErrAbortHandler)
}

func TestReleaseReconcilesLostApplyReceipts(t *testing.T) {
	fixture := releaseFixtureFor(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	healthy := fixture.keyspace()
	// The proxy always forwards to the first replica. After a failover,
	// the pool can pass a read while that specific process is still restarting.
	waitGet(t, ctx, fixture.keyspace(fixture.origins[0]), []byte{0x10})
	serverCertificate := loadCertificate(t, filepath.Join(filepath.Dir(fixture.env), "gateway-1"))
	upstream := rawClient(t, fixture.roots, fixture.client, fixture.origins[0])
	for _, protocol := range []struct {
		name  string
		cross bool
	}{{"1PC", false}, {"2PC", true}} {
		t.Run(protocol.name, func(t *testing.T) {
			for _, fault := range []struct {
				name   string
				commit bool
			}{{"before forwarding", false}, {"after confirmed commit", true}} {
				t.Run(fault.name, func(t *testing.T) {
					f := *fixture
					f.t = t
					change := f.pair(protocol.name+"-"+fault.name, 1, protocol.cross)
					business, receipt := f.shardRoute(ctx, change.key), f.shardRoute(ctx, change.receipt)
					if (business.Target.ShardId != receipt.Target.ShardId) != protocol.cross {
						t.Fatalf("%s fixture key placement uses shards %d and %d", protocol.name, business.Target.ShardId, receipt.Target.ShardId)
					}
					fixtureGateway := &responseDropGateway{upstream: upstream, commit: fault.commit}
					_, handler := kvv1connect.NewKVServiceHandler(fixtureGateway)
					server := httptest.NewUnstartedServer(handler)
					server.EnableHTTP2 = true
					server.TLS = &tls.Config{
						MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert,
						ClientCAs: f.roots, Certificates: []tls.Certificate{serverCertificate},
					}
					server.StartTLS()
					t.Cleanup(server.Close)
					faulty := f.keyspace(server.URL, f.origins[1])
					_, err := faulty.Apply(ctx, change.request())
					if !errors.Is(err, sdk.ErrUnknownCommit) || fixtureGateway.calls.Load() != 1 {
						t.Fatalf("lost response was replayed or lost its uncertainty: %v (calls %d)", err, fixtureGateway.calls.Load())
					}
					resolution := waitReceipt(t, ctx, healthy, change, nil)
					if fault.commit {
						if resolution != "receipt confirmed" || fixtureGateway.forwards.Load() != 1 {
							t.Fatalf("post-commit receipt had wrong outcome: %s (forwarded %d)", resolution, fixtureGateway.forwards.Load())
						}
					} else if resolution == "receipt confirmed" || fixtureGateway.forwards.Load() != 0 {
						t.Fatalf("before-forwarding fault reached a commit: %s", resolution)
					}
					// The caller can deliberately submit the receipt-guarded
					// request when reconciliation permits that decision.
					retry, err := healthy.Apply(ctx, change.request())
					if err != nil || (fault.commit && retry.GetConditionFailed() == nil) || (!fault.commit && retry.GetApplied() == nil) {
						t.Fatalf("absence-guarded receipt replay returned %v, %v", retry, err)
					}
					if final := waitReceipt(t, ctx, healthy, change, retry.GetApplied().GetRevision()); final != "receipt confirmed" {
						t.Fatalf("receipt was lost after reconciliation: %s", final)
					}
					t.Logf("receipt reconciliation protocol=%s fault=%q resolution=%q", protocol.name, fault.name, resolution)
				})
			}
		})
	}
}
