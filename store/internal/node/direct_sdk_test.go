package node

import (
	"bytes"
	"testing"
	"time"

	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"google.golang.org/protobuf/proto"
)

func TestDirectReplayAndGuardedRanges(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationClusterWithStores(t, "off", true, "default:80", 3)
	tls := f.writer.ClientTLS(identity.Store(1))
	cfg := sdk.DirectConfig{Credentials: sdk.Credentials{Certificate: tls.Certificates[0], RootCAs: tls.RootCAs}}
	for id := uint64(1); id <= 3; id++ {
		f.start(id)
		cfg.SeedStores = append(cfg.SeedStores, sdk.SeedStore{StoreID: id, Origin: f.stores[id].origin})
	}
	f.leader(1)
	f.leader(2)
	f.leader(3)
	newClient := func() *sdk.Keyspace {
		c, e := sdk.NewDirectClient(cfg)
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(c.Close)
		sp, e := c.Keyspace("default")
		if e != nil {
			t.Fatal(e)
		}
		return sp
	}
	s := newClient()
	ctx := f.ctx
	a, b, z := []byte("a"), []byte("b"), []byte{0x90}
	for n, req := range []*kv.ApplyRequest{
		{Mutations: []*kv.Mutation{sdk.PutMutation(a, []byte("v"))}},
		{Mutations: []*kv.Mutation{sdk.PutMutation(a, []byte("v2")), sdk.PutMutation(z, []byte("v2"))}},
		{Checks: []*kv.Check{sdk.CheckAbsent(a)}},
		{Checks: []*kv.Check{sdk.CheckAbsent(b), sdk.CheckAbsent(z)}},
	} {
		prepared, e := s.PrepareApply(ctx, req)
		if e != nil {
			t.Fatalf("prepare %d: %v", n, e)
		}
		got, e := s.Apply(ctx, prepared)
		if e != nil || (got.GetConditionFailed() != nil) != (n >= 2) {
			t.Fatalf("apply %d: %v,%v", n, got, e)
		}
		for _, lookup := range []bool{false, true} {
			run := newClient().Apply
			if lookup {
				run = newClient().LookupApply
			}
			status, e := run(ctx, proto.CloneOf(prepared))
			if e != nil || !proto.Equal(status, got) {
				t.Fatalf("replay %d lookup %t: %v %v want %v", n, lookup, status, e, got)
			}
		}
	}
	result, e := s.BatchGet(ctx, &kv.BatchGetRequest{Keys: [][]byte{z, a, b, a}})
	if e != nil || len(result.GetResults()) != 4 || result.Results[2].Record != nil || !bytes.Equal(result.Results[0].Record.Revision, result.Results[3].Record.Revision) {
		t.Fatalf("BatchGet: %v %v", result, e)
	}
	// Wait for application of the prior transaction on both shards.
	var rs *sdk.ReadSet
	var rows []*kv.Record
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		rs = sdk.NewReadSet()
		rows, e = rs.ObserveRange(ctx, s, nil)
		if e == nil {
			break
		}
		time.Sleep(time.Millisecond * 20)
	}
	if e != nil || len(rows) != 2 || rs.Len() != 2 {
		t.Fatalf("speculative scan %v %v %v", rows, rs, e)
	}
	if _, e = s.Apply(ctx, &kv.ApplyRequest{Mutations: []*kv.Mutation{sdk.PutMutation(b, b)}}); e != nil {
		t.Fatal(e)
	}
	rejected, e := s.Apply(ctx, rs.ApplyRequest(sdk.PutMutation(z, b)))
	if e != nil || rejected.GetConditionFailed() == nil {
		t.Fatalf("phantom was not detected: %v %v", rejected, e)
	}
	deadline = time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		rs = sdk.NewReadSet()
		rows, e = rs.ObserveRange(ctx, s, nil)
		if e == nil {
			break
		}
		time.Sleep(time.Millisecond * 20)
	}
	if e != nil || len(rows) != 3 {
		t.Fatalf("second speculative scan %v %v", rows, e)
	}
	success, e := s.Apply(ctx, rs.ApplyRequest(sdk.PutMutation(z, b)))
	if e != nil || success.GetApplied() == nil {
		t.Fatalf("guarded write %v %v", success, e)
	}
}
