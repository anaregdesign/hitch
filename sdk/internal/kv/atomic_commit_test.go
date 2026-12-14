package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

type combinedRouter struct{ *transactionRouter }

func (r *combinedRouter) PeekCachedRoute(key []byte) (*cluster.ShardRoute, bool) {
	rt, err := r.Lookup(context.Background(), key)
	return rt, err == nil
}

func (r *combinedRouter) HasCachedRoute(key []byte) bool {
	_, hit := r.PeekCachedRoute(key)
	return hit
}
func (r *combinedRouter) CachedIncarnation() []byte {
	return r.shardRoutes[0].Target.ClusterIncarnation
}
func (r *combinedRouter) AllocateTimestampWithIncarnation(context.Context, []byte, uint64) (uint64, []byte, error) {
	return r.allocate(), r.CachedIncarnation(), nil
}

func combinedFixture(t *testing.T) (*Coordinator, *combinedRouter, *pb.ApplyRequest) {
	t.Helper()
	mid := physicalPosition("default", []byte("m"))
	r := &combinedRouter{&transactionRouter{testRouter: testRouter{shardRoutes: []*cluster.ShardRoute{makeRoute(2, nil, mid), makeRoute(3, mid, nil)}}}}
	h := New(r, "gateway-a")
	h.SetCachedPrimaryFinishRoute(true)
	h.SetParallelSecondaryPrewriteLimit(8)
	t.Cleanup(h.Close)
	put := func(key string) *pb.Mutation {
		return &pb.Mutation{Key: []byte(key), Operation: &pb.Mutation_PutValue{PutValue: []byte(key)}}
	}
	return h, r, &pb.ApplyRequest{Keyspace: "default", Mutations: []*pb.Mutation{put("z"), put("a")}}
}

func TestCombinedDecisionWithConcurrentTimestamp(t *testing.T) {
	for _, scenario := range []string{"success", "higher minimum", "lost reply", "missing receipt", "prepared only", "unknown", "rollback wins"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h, r, in := combinedFixture(t)
				secondaryStarted, allocating := make(chan struct{}), make(chan struct{})
				var allocations atomic.Int32
				r.allocate = func() uint64 {
					switch allocations.Add(1) {
					case 1:
						return 10
					case 2:
						close(allocating)
						<-secondaryStarted
						return 20
					default:
						return 40
					}
				}
				want, minTS := uint64(20), uint64(11)
				if scenario == "higher minimum" {
					want, minTS = 40, 31
				}
				var prepares, finals, lookups, rollbacks int
				var ref *cluster.TxnRef
				r.transactions.prewrite = func(req *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
					if req.Primary == nil {
						prepares++
						if req.Target.ShardId != 3 || !bytes.Equal(req.PrimaryPutDigest, contract.PutDigest(in.Mutations[1])) {
							t.Fatalf("bad secondary: %v", req)
						}
						ref = proto.CloneOf(req.Transaction)
						close(secondaryStarted)
						<-allocating
						p := prepared(minTS)
						if scenario != "missing receipt" {
							p.GetPrepared().Receipt = contract.SecondaryReceipt(ref, req.PrimaryPutDigest, in.Mutations[0], minTS)
						}
						return p, nil
					}
					finals++
					c := req.Primary.GetCombined()
					if !proto.Equal(ref, req.Transaction) || req.Target.ShardId != 2 || len(req.Primary.ParticipantKeys) != 2 ||
						c.GetCommitTs() != want || !contract.CheckSecondaryReceipt(ref, in.Mutations[1], c.GetReceipt()) {
						t.Fatalf("bad combined command: %v", req)
					}
					switch scenario {
					case "lost reply", "unknown":
						return nil, status(CodeUnavailable, "lost reply")
					case "prepared only":
						return prepared(minTS), nil
					case "rollback wins":
						return &cluster.PrewriteResponse{Result: &cluster.PrewriteResponse_Decision{Decision: rolledBack()}}, nil
					default:
						return &cluster.PrewriteResponse{Result: &cluster.PrewriteResponse_Decision{Decision: committed(want)}}, nil
					}
				}
				r.transactions.status = func(req *cluster.GetPrimaryStatusRequest) (*cluster.PrimaryStatus, error) {
					lookups++
					if !proto.Equal(req.Transaction, ref) {
						t.Fatal("changed lookup identity")
					}
					if scenario == "lost reply" {
						return committed(want), nil
					}
					return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Unknown{Unknown: &cluster.Unknown{}}}, nil
				}
				r.transactions.finish = func(req *cluster.FinishPrimaryRequest) (*cluster.PrimaryStatus, error) {
					rollbacks++
					if req.GetRollback() == nil || !proto.Equal(ref, req.Transaction) {
						t.Fatalf("extra commit or wrong identity: %v", req)
					}
					if scenario == "unknown" {
						return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Unknown{Unknown: &cluster.Unknown{}}}, nil
					}
					return rolledBack(), nil
				}

				result, _, err := h.coordinateTwoPhaseAttempt(t.Context(), in, false, false)
				if prepares != 1 {
					t.Fatalf("secondary prepared %d times", prepares)
				}
				switch scenario {
				case "success", "higher minimum", "lost reply":
					expected := binary.BigEndian.AppendUint64(bytes.Clone(r.CachedIncarnation()), want)
					if err != nil || !bytes.Equal(result.GetApplied().GetRevision(), expected) || rollbacks != 0 || finals < 1 {
						t.Fatalf("invalid decision %v err %v finals %d rollbacks %d", result, err, finals, rollbacks)
					}
					if scenario == "lost reply" && lookups == 0 || scenario != "lost reply" && (lookups != 0 || finals != 1) {
						t.Fatalf("unexpected lookups %d, finals %d", lookups, finals)
					}
				default:
					if err == nil || result.GetApplied() != nil {
						t.Fatalf("acknowledged %s: %v", scenario, result)
					}
					if scenario == "missing receipt" && (finals != 0 || rollbacks != 1) {
						t.Fatalf("finals %d rollback %d", finals, rollbacks)
					}
					if scenario == "unknown" && failureOf(err).Reason != pb.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT {
						t.Fatalf("lost ambiguity: %v", err)
					}
				}
			})
		})
	}
}

func TestCombinedDecisionSelection(t *testing.T) {
	h, r, in := combinedFixture(t)
	ref := &cluster.TxnRef{Keyspace: in.Keyspace, PrimaryKey: []byte("a"), StartTs: 5, ClusterIncarnation: r.CachedIncarnation()}
	keys := transactionKeys(in, [][]byte{[]byte("a"), []byte("z")})
	selected := func() bool { return h.combinedRoute(ref, r.shardRoutes[0], keys) != nil }
	if !selected() {
		t.Fatal("eligible pair excluded")
	}
	ref.OperationId = []byte("explicit")
	if selected() {
		t.Fatal("explicit retry selected")
	}
	ref.OperationId = nil
	keys[0].check = &cluster.IndexedCheck{Check: absent("a")}
	if selected() {
		t.Fatal("guard selected")
	}
	keys[0].check = nil
	keys[1].mutation.Publications = []*pb.Publication{{Key: keys[1].logical}}
	if selected() {
		t.Fatal("publication selected")
	}
	keys[1].mutation.Publications = nil
	h.SetParallelSecondaryPrewriteLimit(1)
	if selected() {
		t.Fatal("serial mode selected")
	}
	h.SetParallelSecondaryPrewriteLimit(8)
	r.shardRoutes[0].Range.End = nil
	if selected() {
		t.Fatal("overlapping routes selected")
	}
}

type pairedRouter struct {
	*combinedRouter
	pairs int
}

func (r *pairedRouter) AllocateTimestampPair(context.Context, []byte) (uint64, error) {
	r.pairs++
	return 10, nil
}

func TestCombinedCachedPairRechecksMinimum(t *testing.T) {
	for _, minimum := range []uint64{11, 12} {
		h, r, in := combinedFixture(t)
		paired := &pairedRouter{combinedRouter: r}
		h.routes = paired
		n := 0
		r.allocate = func() uint64 { n++; return 20 }
		want := uint64(11)
		if minimum > 11 {
			want = 20
		}
		r.transactions.prewrite = func(q *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
			if q.Transaction.StartTs != 10 {
				t.Fatal("wrong grant")
			}
			if q.Primary == nil {
				p := prepared(minimum)
				p.GetPrepared().Receipt = contract.SecondaryReceipt(q.Transaction, q.PrimaryPutDigest, in.Mutations[0], minimum)
				return p, nil
			}
			if q.Primary.Combined.CommitTs != want {
				t.Fatal("stale commit", q.Primary)
			}
			return &cluster.PrewriteResponse{Result: &cluster.PrewriteResponse_Decision{Decision: committed(want)}}, nil
		}
		result, _, err := h.coordinateTwoPhaseAttempt(t.Context(), in, false, false)
		if err != nil || result.GetApplied() == nil || paired.pairs != 1 || n != int(minimum-11) {
			t.Fatal(minimum, result, err, paired.pairs, n)
		}
	}
}
