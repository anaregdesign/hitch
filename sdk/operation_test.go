package sdk_test

import (
	"errors"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/proto"
)

func TestSavedOperationRejectionAndCertifiedExpiry(t *testing.T) {
	pki := newTestPKI(t)
	var expired atomic.Bool
	var statusCalls atomic.Int32
	store := &testStore{status: func(req *cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error) {
		statusCalls.Add(1)
		return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Unknown{Unknown: &cluster.Unknown{Expired: expired.Load()}}}, nil
	}}
	seed := pki.seed(t, 1, store.handler())
	store.route.Store(testShard(seed))
	first, e := pki.client(t, nil, seed).Keyspace("ks-7")
	if e != nil {
		t.Fatal(e)
	}
	req := &kv.ApplyRequest{Mutations: []*kv.Mutation{sdk.PutMutation([]byte("a"), []byte("first"))}}
	saved, e := first.PrepareApply(t.Context(), req)
	if e != nil || len(saved.GetOperationId()) == 0 || len(req.OperationId) != 0 || req.Keyspace != "" {
		t.Fatalf("prepare=%v err=%v original=%v", saved, e, req)
	}
	req.Mutations[0].Key[0] = 'x'
	if saved.Mutations[0].Key[0] != 'a' {
		t.Fatal("saved request aliases input")
	}
	next, e := pki.client(t, nil, seed).Keyspace("ks-7")
	if e != nil {
		t.Fatal(e)
	}
	altered := proto.CloneOf(saved)
	altered.Mutations[0].Key[0] = 'z'
	if _, e = next.LookupApply(t.Context(), altered); connect.CodeOf(e) != connect.CodeInvalidArgument || statusCalls.Load() != 0 {
		t.Fatalf("altered request reached lookup: %v", e)
	}
	if _, e = next.LookupApply(t.Context(), saved); !errors.Is(e, sdk.ErrUnknownCommit) {
		t.Fatalf("absence certified an outcome: %v", e)
	}
	expired.Store(true)
	if _, e = next.LookupApply(t.Context(), saved); !errors.Is(e, sdk.ErrOperationExpired) || errors.Is(e, sdk.ErrTransactionConflict) {
		t.Fatalf("expired operation changed its meaning: %v", e)
	}
}
