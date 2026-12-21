package sdk_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/proto"
)

func TestPreparedApplyLogicalBudget(t *testing.T) {
	const limit = 4 << 20
	p := newTestPKI(t)
	store := &testStore{apply: func(q *cluster.ApplyRequest) (*cluster.ApplyResponse, error) {
		if size := proto.Size(q.Request); size > limit || (len(q.Request.OperationId) != 0 && len(q.Request.OperationId) != 64) {
			t.Errorf("forwarded logical size %d, ID size %d", size, len(q.Request.OperationId))
		}
		return &cluster.ApplyResponse{Result: &cluster.ApplyResponse_Response{Response: &kv.ApplyResponse{Result: &kv.ApplyResponse_Applied{Applied: &kv.Applied{Revision: []byte("r")}}}}}, nil
	}}
	seed := p.seed(t, 1, store.handler())
	store.route.Store(testShard(seed))
	c := p.client(t, nil, seed)
	_, handler := sdk.NewGatewayKVHandler(func(context.Context, string) (*sdk.Client, error) { return c, nil }, func(context.Context) []byte { return bytes.Repeat([]byte{9}, 32) }, connect.WithReadMaxBytes(limit+1024), connect.WithSendMaxBytes(limit+1024))
	server := p.serve(t, "gateway", "one", handler)
	g, err := sdk.NewGatewayClient(sdk.GatewayConfig{Endpoint: server.URL, Credentials: sdk.Credentials{Certificate: p.mint(t, "client", "consumer", x509.ExtKeyUsageClientAuth), RootCAs: p.pool}})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	dspace, err := c.Keyspace("app")
	if err != nil {
		t.Fatal(err)
	}
	gspace, err := g.Keyspace("app")
	if err != nil {
		t.Fatal(err)
	}
	for _, backend := range []struct {
		name  string
		space *sdk.Keyspace
		tag   int
	}{{"Direct", dspace, 0}, {"Gateway", gspace, 32}} {
		t.Run(backend.name, func(t *testing.T) {
			ctx := t.Context()
			raw := &sdk.ApplyRequest{Keyspace: "app"}
			for i := range 8 {
				raw.Mutations = append(raw.Mutations, sdk.PutMutation([]byte{byte(i)}, make([]byte, 512<<10)))
			}
			// A Direct operation ID adds a field tag, one length byte and 64 bytes.
			value := raw.Mutations[7].GetPutValue()
			n := len(value) - (proto.Size(raw) + 66 - limit)
			// Exceed even the transport allowance. A local size rejection is
			// definitive for both wire shapes, so callers need no reconciliation.
			large := proto.CloneOf(raw)
			large.Mutations = append(large.Mutations, sdk.PutMutation([]byte{8}, make([]byte, 2048)))
			for _, call := range []func(context.Context, *sdk.ApplyRequest) (*sdk.ApplyResponse, error){backend.space.Apply, backend.space.ApplySingleShard} {
				if _, err := call(ctx, large); !errors.Is(err, sdk.ErrResourceExhausted) || errors.Is(err, sdk.ErrUnknownCommit) {
					t.Errorf("oversize dispatch: %v", err)
				}
			}
			for _, delta := range []int{-1, 0, 1} {
				raw.Mutations[7] = sdk.PutMutation([]byte{7}, value[:n+delta])
				q, err := backend.space.PrepareApply(ctx, raw)
				if delta > 0 {
					if connect.CodeOf(err) != connect.CodeResourceExhausted {
						t.Fatalf("oversized preparation: %v", err)
					}
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				if proto.Size(q) != limit+delta+backend.tag || len(q.OperationId) != 64+backend.tag {
					t.Fatalf("prepared size %d, ID size %d", proto.Size(q), len(q.OperationId))
				}
				// A Keyspace handle may stamp the selector on a prepared retry.
				q.Keyspace = ""
				if _, err = backend.space.Apply(ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			for _, count := range []int{128, 129} {
				q := &sdk.ApplyRequest{Keyspace: "app"}
				for i := range count {
					q.Mutations = append(q.Mutations, sdk.PutMutation([]byte{byte(i)}, nil))
				}
				_, err := backend.space.Apply(ctx, q)
				if (count == 128 && err != nil) || (count == 129 && connect.CodeOf(err) != connect.CodeResourceExhausted) {
					t.Fatalf("%d operations: %v", count, err)
				}
			}
			for _, n := range []int{512<<10 - 1, 512 << 10, 512<<10 + 1} {
				q := &sdk.ApplyRequest{Keyspace: "app", Mutations: []*sdk.Mutation{sdk.PutMutation([]byte("k"), make([]byte, n))}}
				_, err := backend.space.Apply(ctx, q)
				if (n <= 512<<10 && err != nil) || (n > 512<<10 && connect.CodeOf(err) != connect.CodeInvalidArgument) {
					t.Fatalf("%d-byte value: %v", n, err)
				}
			}
		})
	}
}
