package sdk_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

type memRecord struct {
	value    []byte
	revision []byte
}

func newHotKeyStore(incarnation []byte) (*testStore, func(key []byte) ([]byte, bool)) {
	var mu sync.Mutex
	var seq uint64
	records := make(map[string]memRecord)

	makeRev := func(ts uint64) []byte {
		rev := make([]byte, 24)
		copy(rev[:16], incarnation)
		binary.BigEndian.PutUint64(rev[16:], ts)
		return rev
	}

	store := &testStore{
		get: func(req *cluster.GetRequest) (*kv.GetResponse, error) {
			mu.Lock()
			defer mu.Unlock()
			rec, ok := records[string(req.GetRequest().GetKey())]
			if !ok {
				return &kv.GetResponse{}, nil
			}
			return &kv.GetResponse{
				Record: &kv.Record{
					Key:      bytes.Clone(req.GetRequest().GetKey()),
					Value:    bytes.Clone(rec.value),
					Revision: bytes.Clone(rec.revision),
				},
			}, nil
		},
		apply: func(req *cluster.ApplyRequest) (*cluster.ApplyResponse, error) {
			mu.Lock()
			defer mu.Unlock()
			in := req.GetRequest()
			for idx, check := range in.GetChecks() {
				rec, exists := records[string(check.GetKey())]
				matched := false
				switch cond := check.GetCondition().(type) {
				case *kv.Check_Existence:
					switch cond.Existence {
					case kv.Existence_EXISTENCE_ABSENT:
						matched = !exists
					case kv.Existence_EXISTENCE_PRESENT:
						matched = exists
					}
				case *kv.Check_Revision:
					matched = exists && bytes.Equal(rec.revision, cond.Revision)
				}
				if !matched {
					return &cluster.ApplyResponse{
						Result: &cluster.ApplyResponse_Response{
							Response: &kv.ApplyResponse{
								Result: &kv.ApplyResponse_ConditionFailed{
									ConditionFailed: &kv.ConditionFailed{CheckIndex: uint32(idx)},
								},
							},
						},
					}, nil
				}
			}
			seq++
			rev := makeRev(seq)
			var outRev []byte
			for _, m := range in.GetMutations() {
				switch op := m.GetOperation().(type) {
				case *kv.Mutation_PutValue:
					records[string(m.GetKey())] = memRecord{
						value:    bytes.Clone(op.PutValue),
						revision: bytes.Clone(rev),
					}
					outRev = bytes.Clone(rev)
				case *kv.Mutation_Delete:
					delete(records, string(m.GetKey()))
				}
			}
			return &cluster.ApplyResponse{
				Result: &cluster.ApplyResponse_Response{
					Response: &kv.ApplyResponse{
						Result: &kv.ApplyResponse_Applied{
							Applied: &kv.Applied{Revision: outRev},
						},
					},
				},
			}, nil
		},
	}

	inspect := func(key []byte) ([]byte, bool) {
		mu.Lock()
		defer mu.Unlock()
		rec, ok := records[string(key)]
		return bytes.Clone(rec.value), ok
	}
	return store, inspect
}

func TestRetryCASHotKeyConvergence(t *testing.T) {
	pki := newTestPKI(t)
	incarnation := bytes.Repeat([]byte{0x2a}, 16)
	store, inspect := newHotKeyStore(incarnation)
	seed := pki.seed(t, 1, store.handler())
	route := testShard(seed)
	route.Target.ClusterIncarnation = incarnation
	store.route.Store(route)

	client := pki.client(t, nil, seed)
	ks, err := client.Keyspace("ks-7")
	if err != nil {
		t.Fatal(err)
	}

	const workers = 24
	hotKey := []byte("counter/hot")
	var totalAttempts atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, workers)

	for range workers {
		wg.Go(func() {
			resp, casErr := ks.RetryCAS(t.Context(), sdk.CASOptions{
				MaxAttempts:    64,
				InitialBackoff: 500 * time.Microsecond,
				MaxBackoff:     5 * time.Millisecond,
				SingleShard:    true,
			}, func(ctx context.Context, _ int) (*kv.ApplyRequest, error) {
				totalAttempts.Add(1)
				got, getErr := ks.Get(ctx, &kv.GetRequest{Key: hotKey})
				if getErr != nil {
					return nil, getErr
				}
				rec := got.GetRecord()
				if rec == nil {
					return &kv.ApplyRequest{
						Checks: []*kv.Check{{
							Key:       hotKey,
							Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT},
						}},
						Mutations: []*kv.Mutation{sdk.PutMutation(hotKey, []byte("1"))},
					}, nil
				}
				cur, parseErr := strconv.Atoi(string(rec.GetValue()))
				if parseErr != nil {
					return nil, parseErr
				}
				return &kv.ApplyRequest{
					Checks: []*kv.Check{{
						Key:       hotKey,
						Condition: &kv.Check_Revision{Revision: rec.GetRevision()},
					}},
					Mutations: []*kv.Mutation{sdk.PutMutation(hotKey, []byte(strconv.Itoa(cur+1)))},
				}, nil
			})
			if casErr != nil {
				errs <- casErr
				return
			}
			if resp.GetApplied() == nil || len(resp.GetApplied().GetRevision()) != 24 {
				errs <- errors.New("expected committed 24-byte revision")
			}
		})
	}
	wg.Wait()
	close(errs)
	for casErr := range errs {
		t.Fatalf("concurrent RetryCAS failed: %v", casErr)
	}

	val, ok := inspect(hotKey)
	if !ok || string(val) != strconv.Itoa(workers) {
		t.Fatalf("final counter = %q (exists=%v), want %d (attempts=%d)", val, ok, workers, totalAttempts.Load())
	}
}

func TestRetryCASExhaustionCallbackErrorAndEarlyStop(t *testing.T) {
	pki := newTestPKI(t)
	incarnation := bytes.Repeat([]byte{0x3b}, 16)
	store, _ := newHotKeyStore(incarnation)
	seed := pki.seed(t, 1, store.handler())
	route := testShard(seed)
	route.Target.ClusterIncarnation = incarnation
	store.route.Store(route)

	client := pki.client(t, nil, seed)
	ks, err := client.Keyspace("ks-9")
	if err != nil {
		t.Fatal(err)
	}

	// 1. Exhausting MaxAttempts returns both final ConditionFailed response and ErrCASMaxAttemptsExceeded.
	var attempts int
	resp, err := ks.RetryCAS(t.Context(), sdk.CASOptions{
		MaxAttempts:    3,
		InitialBackoff: time.Millisecond,
		MaxBackoff:     2 * time.Millisecond,
	}, func(_ context.Context, attempt int) (*kv.ApplyRequest, error) {
		attempts = attempt + 1
		return &kv.ApplyRequest{
			Checks: []*kv.Check{{
				Key:       []byte("missing"),
				Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_PRESENT},
			}},
			Mutations: []*kv.Mutation{sdk.PutMutation([]byte("missing"), []byte("x"))},
		}, nil
	})
	if !errors.Is(err, sdk.ErrCASMaxAttemptsExceeded) {
		t.Fatalf("expected ErrCASMaxAttemptsExceeded, got %v", err)
	}
	if attempts != 3 || resp == nil || resp.GetConditionFailed() == nil || resp.GetConditionFailed().GetCheckIndex() != 0 {
		t.Fatalf("unexpected exhausted result: attempts=%d resp=%v", attempts, resp)
	}

	// 2. Callback error propagates immediately without further retries.
	sentinel := errors.New("builder abort")
	calls := 0
	resp, err = ks.RetryCAS(t.Context(), sdk.CASOptions{MaxAttempts: 5}, func(context.Context, int) (*kv.ApplyRequest, error) {
		calls++
		return nil, sentinel
	})
	if !errors.Is(err, sentinel) || resp != nil || calls != 1 {
		t.Fatalf("callback error did not propagate immediately: calls=%d resp=%v err=%v", calls, resp, err)
	}

	// 3. Returning (nil, nil) from callback completes cleanly with (nil, nil).
	calls = 0
	resp, err = ks.RetryCAS(t.Context(), sdk.CASOptions{}, func(context.Context, int) (*kv.ApplyRequest, error) {
		calls++
		return nil, nil
	})
	if err != nil || resp != nil || calls != 1 {
		t.Fatalf("nil request early completion failed: calls=%d resp=%v err=%v", calls, resp, err)
	}

	// 4. Context cancellation during backoff aborts promptly.
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
	defer cancel()
	_, err = ks.RetryCAS(ctx, sdk.CASOptions{
		MaxAttempts:    20,
		InitialBackoff: 50 * time.Millisecond,
		MaxBackoff:     100 * time.Millisecond,
	}, func(context.Context, int) (*kv.ApplyRequest, error) {
		return &kv.ApplyRequest{
			Checks: []*kv.Check{{
				Key:       []byte("missing"),
				Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_PRESENT},
			}},
			Mutations: []*kv.Mutation{sdk.PutMutation([]byte("missing"), []byte("x"))},
		}, nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded during backoff, got %v", err)
	}

	// 5. Raw single-attempt Keyspace.Apply semantics remain unchanged.
	singleResp, err := ks.Apply(t.Context(), &kv.ApplyRequest{
		Checks: []*kv.Check{{
			Key:       []byte("missing"),
			Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_PRESENT},
		}},
		Mutations: []*kv.Mutation{sdk.PutMutation([]byte("missing"), []byte("x"))},
	})
	if err != nil || singleResp.GetConditionFailed() == nil {
		t.Fatalf("raw Apply semantics changed: resp=%v err=%v", singleResp, err)
	}
}
