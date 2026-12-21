package kv

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/encoding/protowire"
)

type batchGetFixtureStore struct {
	Replica
	batchGet func(context.Context, *cluster.BatchGetRequest) (*cluster.BatchGetResponse, error)
}

func (s batchGetFixtureStore) BatchGet(ctx context.Context, req *cluster.BatchGetRequest) (*cluster.BatchGetResponse, error) {
	return s.batchGet(ctx, req)
}

func TestBatchGetKeysPreservesCauseOfSiblingCancellation(t *testing.T) {
	// The first batch by key order returns only because the second one failed.
	entered := make(chan struct{})
	denial := status(CodePermissionDenied, "no grant")
	store := batchGetFixtureStore{batchGet: func(ctx context.Context, req *cluster.BatchGetRequest) (*cluster.BatchGetResponse, error) {
		if req.Target.ShardId == 2 {
			close(entered)
			<-ctx.Done()
			return nil, unavailable(ctx)
		}
		<-entered
		return nil, denial
	}}
	h := New(testRouter{shardRoutes: secondaryTestRoutes("m"), store: store}, "coordinator")
	defer h.Close()
	rows, err := h.BatchGetKeys(t.Context(), "default", [][]byte{{'z'}, {'a'}})
	if rows != nil || !errors.Is(err, denial) {
		t.Fatalf("denial masked by sibling cancellation: %v, %v", rows, err)
	}
}

func TestBatchGetKeysMultiShardConcurrencyDuplicatesAndMidSplitRepartition(t *testing.T) {
	split1 := physicalPosition("a", []byte{80})
	split2 := physicalPosition("a", []byte{160})
	r1 := makeRoute(2, nil, split1)
	r2 := makeRoute(3, split1, split2)
	r3 := makeRoute(4, split2, nil)

	var maxBatchLen atomic.Int32
	var calls atomic.Int32
	store := batchGetFixtureStore{
		batchGet: func(_ context.Context, req *cluster.BatchGetRequest) (*cluster.BatchGetResponse, error) {
			calls.Add(1)
			keys := req.Request.Keys
			for {
				cur := maxBatchLen.Load()
				if int32(len(keys)) <= cur || maxBatchLen.CompareAndSwap(cur, int32(len(keys))) {
					break
				}
			}
			results := make([]*pb.BatchGetResult, len(keys))
			for i, k := range keys {
				if len(k) == 2 && k[1]%7 == 0 {
					results[i] = &pb.BatchGetResult{}
					continue
				}
				results[i] = &pb.BatchGetResult{
					Record: &pb.Record{
						Key:      bytes.Clone(k),
						Value:    []byte(fmt.Sprintf("shard-%d:%x", req.Target.ShardId, k)),
						Revision: []byte("rev-1"),
					},
				}
			}
			return &cluster.BatchGetResponse{
				Response: &pb.BatchGetResponse{Results: results, ReadView: []byte("rv")},
			}, nil
		},
	}

	coord := &Coordinator{routes: testRouter{shardRoutes: []*cluster.ShardRoute{r1, r2, r3}, store: store}}

	// 320 input keys including duplicates and unordered positions across 3 shards (> 128 keys total).
	input := make([][]byte, 0, 320)
	for i := 255; i >= 0; i-- {
		input = append(input, []byte{byte(i), byte(i % 13)})
	}
	for i := range 64 {
		input = append(input, []byte{byte(i * 3), byte((i * 3) % 13)}) // duplicates
	}

	got, err := coord.BatchGetKeys(t.Context(), "a", input)
	if err != nil {
		t.Fatalf("BatchGetKeys: %v", err)
	}
	if len(got) != len(input) {
		t.Fatalf("len(got) = %d, want %d", len(got), len(input))
	}
	if maxBatchLen.Load() > maxOperations {
		t.Fatalf("Store BatchGet exceeded maxOperations: %d", maxBatchLen.Load())
	}
	if calls.Load() < 3 {
		t.Fatalf("expected at least 3 shard BatchGet RPCs, got %d", calls.Load())
	}

	seen := make(map[string]*pb.Record)
	for i, k := range input {
		if k[1]%7 == 0 {
			if got[i].GetRecord() != nil {
				t.Fatalf("index %d (%x) expected nil Record, got %v", i, k, got[i])
			}
			continue
		}
		rec := got[i].GetRecord()
		if rec == nil || !bytes.Equal(rec.Key, k) {
			t.Fatalf("index %d (%x) unexpected Record: %v", i, k, rec)
		}
		if prev, dup := seen[string(k)]; dup {
			if prev == rec || &prev.Value[0] == &rec.Value[0] {
				t.Fatalf("duplicate key %x returned aliased Record/Value slice", k)
			}
		} else {
			seen[string(k)] = rec
		}
	}

	// Verify mid-flight shard split (ERROR_REASON_CROSS_SHARD) re-partitions cleanly.
	parent := makeRoute(2, nil, nil)
	mid := physicalPosition("default", []byte("m"))
	left := makeRoute(2, nil, mid)
	left.Target.RangeEpoch = 2
	right := makeRoute(5, mid, nil)
	right.Target.RangeEpoch = 2

	var splitRouter *dynamicSplitRouter
	splitRouter = &dynamicSplitRouter{
		initial: []*cluster.ShardRoute{parent},
		after:   []*cluster.ShardRoute{left, right},
		store: batchGetFixtureStore{
			batchGet: func(_ context.Context, req *cluster.BatchGetRequest) (*cluster.BatchGetResponse, error) {
				if req.Target.RangeEpoch == 1 {
					splitRouter.mu.Lock()
					splitRouter.split = true
					splitRouter.mu.Unlock()
					return nil, &Failure{
						Code:         CodeFailedPrecondition,
						Reason:       pb.ErrorReason_ERROR_REASON_CROSS_SHARD,
						StoreReplied: true,
						Cause:        errors.New("split crossed"),
					}
				}
				results := make([]*pb.BatchGetResult, len(req.Request.Keys))
				for i, k := range req.Request.Keys {
					results[i] = &pb.BatchGetResult{
						Record: &pb.Record{
							Key:   bytes.Clone(k),
							Value: fmt.Appendf(nil, "epoch2-shard%d:%s", req.Target.ShardId, k),
						},
					}
				}
				return &cluster.BatchGetResponse{Response: &pb.BatchGetResponse{Results: results}}, nil
			},
		},
	}
	splitCoord := &Coordinator{routes: splitRouter}
	splitOut, err := splitCoord.BatchGetKeys(t.Context(), "default", [][]byte{[]byte("z"), []byte("a")})
	if err != nil || len(splitOut) != 2 ||
		string(splitOut[0].GetRecord().GetValue()) != "epoch2-shard5:z" ||
		string(splitOut[1].GetRecord().GetValue()) != "epoch2-shard2:a" {
		t.Fatalf("mid-split BatchGetKeys = %+v, err=%v", splitOut, err)
	}

	// Validation errors.
	for _, bad := range []struct {
		ks   string
		keys [][]byte
	}{
		{"", [][]byte{[]byte("a")}},
		{"-bad", [][]byte{[]byte("a")}},
		{"default", nil},
		{"default", [][]byte{{}}},
		{"default", [][]byte{make([]byte, maxKeyBytes+1)}},
	} {
		_, badErr := coord.BatchGetKeys(t.Context(), bad.ks, bad.keys)
		if failure := failureOf(badErr); failure == nil || failure.Code != CodeInvalidArgument {
			t.Fatalf("BatchGetKeys(%q, len=%d) = %v, want CodeInvalidArgument", bad.ks, len(bad.keys), badErr)
		}
	}
}

func TestVariableLengthKeyspaceCollisionAndWireSizeGuards(t *testing.T) {
	// 1. Prefix-adjacent Keyspaces and 0x00 / 0xff logical keys preserve strict physical ordering.
	prefixSpaces := []string{"0", "a", "a-", "a.", "a/", "a0", "app", "app2", "default"}
	var prev []byte
	for _, ks := range prefixSpaces {
		if !ValidKeyspace(ks) {
			t.Fatalf("ValidKeyspace(%q) = false, want true", ks)
		}
		for _, logical := range [][]byte{nil, {0x00}, {0x00, 0xff}, {'x'}, {0xff}} {
			pos := physicalPosition(ks, logical)
			if !ValidPhysicalPosition(pos) {
				t.Fatalf("ValidPhysicalPosition(%q, %x) = false", ks, logical)
			}
			gotKS, gotKey, ok := SplitPhysicalPosition(pos)
			if !ok || gotKS != ks || !bytes.Equal(gotKey, logical) {
				t.Fatalf("SplitPhysicalPosition(%x) = (%q, %x, %v), want (%q, %x, true)", pos, gotKS, gotKey, ok, ks, logical)
			}
			if prev != nil && bytes.Compare(prev, pos) >= 0 {
				t.Fatalf("non-monotonic physicalPosition: %x >= %x", prev, pos)
			}
			prev = pos
		}
		end := keyspaceEnd(ks)
		if bytes.Compare(prev, end) >= 0 {
			t.Fatalf("KeyspaceEnd(%q) = %x not > %x", ks, end, prev)
		}
		prev = end
	}

	// 2. conflictKeyHash distinguishes ("ab", "cd") vs ("abc", "d") and embedded NUL bytes.
	h1 := conflictKeyHash("ab", []byte("cd"))
	h2 := conflictKeyHash("abc", []byte("d"))
	h3 := conflictKeyHash("a", []byte("b\x00cd"))
	if h1 == h2 || h1 == h3 || h2 == h3 {
		t.Fatalf("conflictKeyHash collision across variable-length keyspace/key boundaries: %x, %x, %x", h1, h2, h3)
	}

	// 3. Scan cursor v2 binds length-prefixed keyspace so ("ab", "cd") and ("abc", "d") cannot cross-validate.
	startAB, endAB := physicalPosition("ab", nil), keyspaceEnd("ab")
	startABC, endABC := physicalPosition("abc", nil), keyspaceEnd("abc")
	token := encodeScanCursor(scanCursor{
		position:    physicalPosition("ab", []byte("cd")),
		incarnation: []byte("inc"),
		exclusive:   true,
	}, "ab", startAB, endAB)
	if _, err := parseScanCursor(token, "ab", startAB, endAB); err != nil {
		t.Fatalf("valid cursor rejected: %v", err)
	}
	if _, err := parseScanCursor(token, "abc", startABC, endABC); err == nil {
		t.Fatal("cursor for keyspace 'ab' unexpectedly validated against 'abc'")
	}
	// Version 1 cursor bytes must be rejected cleanly.
	v1Token := bytes.Clone(token)
	v1Token[0] = 1
	if _, err := parseScanCursor(v1Token, "ab", startAB, endAB); err == nil {
		t.Fatal("legacy v1 cursor unexpectedly accepted")
	}

	// 4. partitionMutations uses protowire.SizeBytes(len(keyspace)) accurately for long Keyspace names.
	longKS := strings.Repeat("k", MaxKeyspaceBytes)
	baseOverhead := protowire.SizeTag(1) + protowire.SizeBytes(len(longKS))
	if baseOverhead != 1+1+MaxKeyspaceBytes {
		t.Fatalf("unexpected wire overhead = %d", baseOverhead)
	}
	var mu sync.Mutex
	var batchCount int
	coord := &Coordinator{
		routes: testRouter{
			shardRoutes: []*cluster.ShardRoute{makeRoute(2, nil, nil)},
			store: applyStore{apply: func(req *cluster.ApplyRequest) error {
				if size := protowire.SizeTag(1) + protowire.SizeBytes(len(req.Request.Keyspace)); size != baseOverhead {
					t.Errorf("request keyspace size = %d, want %d", size, baseOverhead)
				}
				mu.Lock()
				batchCount++
				mu.Unlock()
				return nil
			}},
		},
	}
	bigVal := make([]byte, maxValueBytes)
	var muts []*pb.Mutation
	for i := range 9 {
		muts = append(muts, &pb.Mutation{
			Key:       []byte{byte('a' + i)},
			Operation: &pb.Mutation_PutValue{PutValue: bigVal},
		})
	}
	if _, err := coord.ApplyMutations(t.Context(), longKS, muts); err != nil {
		t.Fatalf("ApplyMutations with 64-byte keyspace: %v", err)
	}
	if batchCount != 2 {
		t.Fatalf("batchCount = %d, want 2 under 4 MiB wire budget", batchCount)
	}
}
