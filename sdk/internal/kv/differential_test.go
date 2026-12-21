//go:build leandiff

package kv

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

func TestLeanSDK(t *testing.T) {
	var cases struct {
		Selectors []struct {
			Input string
			Name  bool
		}
		Positions []struct {
			Exclusive, OK bool
			Length        int
		}
		Ranges []struct {
			Start, Stop *byte
			Cut         byte
			Anchors     []byte
		}
		Budgets []struct {
			Count, Size int
			Code        string
		}
		Batches []batchPrediction
	}
	data, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases.Selectors) != 297 || len(cases.Positions) != 10 || len(cases.Ranges) != 45 || len(cases.Budgets) != 8 || len(cases.Batches) != 340 {
		t.Fatal("incomplete SDK corpus")
	}
	for _, c := range cases.Batches {
		checkBatchPrediction(t, c)
	}
	for _, c := range cases.Selectors {
		if got := ValidKeyspace(c.Input); got != c.Name {
			t.Fatalf("Keyspace %q: Go %t, Lean %t", c.Input, got, c.Name)
		}
	}
	lo, hi := physicalPosition("app", nil), keyspaceEnd("app")
	for _, c := range cases.Positions {
		pos := scanCursor{incarnation: []byte{1}, position: physicalPosition("app", make([]byte, c.Length)), exclusive: c.Exclusive}
		tok := encodeScanCursor(pos, "app", lo, hi)
		_, err := parseScanCursor(tok, "app", lo, hi)
		if (err == nil) != c.OK || (err != nil && failureOf(err).Reason != pb.ErrorReason_ERROR_REASON_INVALID_CURSOR) {
			t.Fatalf("cursor %+v: Go error %v", c, err)
		}
	}
	for _, c := range cases.Ranges {
		bounds := &pb.KeyRange{}
		if c.Start != nil {
			bounds.Start = []byte{*c.Start}
		}
		if c.Stop != nil {
			bounds.End = []byte{*c.Stop}
		}
		edge := physicalPosition("app", []byte{c.Cut})
		h := &Coordinator{routes: testRouter{
			shardRoutes: []*cluster.ShardRoute{makeRoute(2, nil, edge), makeRoute(3, edge, nil)},
			store: scanStore{scan: func(q *cluster.ScanRequest) *cluster.ScanResponse {
				return &cluster.ScanResponse{ReadView: bytes.Repeat([]byte{byte(q.Target.ShardId)}, 32)}
			}},
		}}
		_, guards, err := GuardedScan(t.Context(), "app", bounds, h.Scan)
		if err != nil || len(guards) != len(c.Anchors) {
			t.Fatalf("bounds %v split %02x: Go %v %v, Lean %x", bounds, c.Cut, guards, err, c.Anchors)
		}
		for i, g := range guards {
			if !bytes.Equal(g.Key, []byte{c.Anchors[i]}) {
				t.Fatalf("bounds %v split %02x guard %d: Go %x Lean %02x", bounds, c.Cut, i, g.Key, c.Anchors[i])
			}
		}
	}
	for _, c := range cases.Budgets {
		q := &pb.ApplyRequest{Keyspace: "app"}
		for i := range c.Count {
			q.Mutations = append(q.Mutations, &pb.Mutation{Key: []byte{byte(i)}, Operation: &pb.Mutation_PutValue{PutValue: make([]byte, c.Size)}})
		}
		err := validateRequest(q.Keyspace, q)
		if err == nil {
			_, err = applyKeys(q)
		}
		got := "ok"
		if err != nil {
			switch failureOf(err).Code {
			case CodeInvalidArgument:
				got = "invalid_argument"
			case CodeResourceExhausted:
				got = "resource_exhausted"
			default:
				t.Fatalf("unexpected error: %v", err)
			}
		}
		if got != c.Code {
			t.Fatalf("Apply %+v: Go %s", c, got)
		}
	}
}

type batchPrediction struct {
	Keys, Results, Targets []byte
	Split, Validate        bool
}

// Observe actual reads, validation transactions and resolution RPCs. The two
// shard queues run concurrently, so compare their keys in shard order.
func checkBatchPrediction(t *testing.T, c batchPrediction) {
	t.Helper()
	var ts atomic.Uint64
	routes := &transactionRouter{testRouter: testRouter{shardRoutes: secondaryTestRoutes("c")}, allocate: func() uint64 { return ts.Add(10) }}
	var mu sync.Mutex
	var resolved [2][]byte
	var validations int
	store := resolvingSecondaryTestStore{
		secondaryTestStore: secondaryTestStore{
			transactionStore: transactionStore{
				Replica: batchGetFixtureStore{batchGet: func(_ context.Context, q *cluster.BatchGetRequest) (*cluster.BatchGetResponse, error) {
					out := new(pb.BatchGetResponse)
					for _, k := range q.Request.Keys {
						row := new(pb.BatchGetResult)
						if string(k) != "d" {
							row.Record = &pb.Record{Key: k, Revision: []byte{1}}
						}
						out.Results = append(out.Results, row)
					}
					return &cluster.BatchGetResponse{Response: out}, nil
				}},
				finish: func(q *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
					validations++
					return committed(q.GetCommit().GetCommitTs()), nil
				},
			},
			send: func(_ context.Context, q *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
				if len(q.WriteSet.Mutations) != 0 || len(q.WriteSet.Checks) == 0 {
					t.Errorf("unexpected validation: %v", q)
				}
				return prepared(11), nil
			},
		},
		resolve: func(_ context.Context, q *cluster.ResolveLocksRequest) (*cluster.ResolveLocksResponse, error) {
			mu.Lock()
			defer mu.Unlock()
			i := q.Target.ShardId - 2
			for _, entry := range q.Entries {
				for _, k := range entry.Keys {
					resolved[i] = append(resolved[i], k...)
				}
			}
			return &cluster.ResolveLocksResponse{}, nil
		},
	}
	h := New(secondaryTestRouter{transactionRouter: routes, store: store}, "coordinator")
	defer h.Close()
	h.SetParallelSecondaryPrewriteLimit(8)
	q := &pb.BatchGetRequest{Keyspace: "default"}
	for _, k := range c.Keys {
		q.Keys = append(q.Keys, []byte{k})
	}
	checkRows := func(rows []*pb.BatchGetResult, err error) {
		t.Helper()
		got := make([]byte, len(rows))
		for i, row := range rows {
			if rec := row.GetRecord(); rec != nil {
				got[i] = rec.Key[0]
			}
		}
		if err != nil || !bytes.Equal(got, c.Results) {
			t.Fatalf("keys %q: Go %v %v, Lean %v", c.Keys, got, err, c.Results)
		}
	}
	checkRows(h.BatchGetKeys(t.Context(), q.Keyspace, q.Keys))
	hinted, err := h.BatchGet(WithSingleShardBatch(t.Context()), q)
	if c.Split {
		if f := failureOf(err); f == nil || f.Reason != pb.ErrorReason_ERROR_REASON_CROSS_SHARD || hinted != nil {
			t.Fatalf("keys %q: expected split, got %v %v", c.Keys, hinted, err)
		}
	} else {
		checkRows(hinted.GetResults(), err)
	}
	if validations != 0 || ts.Load() != 0 {
		t.Fatalf("keys %q: independent read started a transaction", c.Keys)
	}
	out, err := h.BatchGet(t.Context(), q)
	checkRows(out.GetResults(), err)
	mu.Lock()
	defer mu.Unlock()
	if got := bytes.Join(resolved[:], nil); !bytes.Equal(got, c.Targets) || validations > 1 || (validations == 1) != c.Validate {
		t.Fatalf("keys %q: Go validations=%d targets=%q, Lean validate=%t targets=%q", c.Keys, validations, got, c.Validate, c.Targets)
	}
}
