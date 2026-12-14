package sdk

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

func TestIndependentResultsBoundWorkersAndPreserveInputOrder(t *testing.T) {
	var active, peak atomic.Int32
	in := make([]int, 100)
	for i := range in {
		in[i] = i
	}
	fail := errors.New("per-item failure")
	out := runBulk(t.Context(), in, func(_ context.Context, k int) (*int, error) {
		n := active.Add(1)
		defer active.Add(-1)
		for prior := peak.Load(); n > prior && !peak.CompareAndSwap(prior, n); prior = peak.Load() {
		}
		time.Sleep(time.Duration(k%5) * time.Millisecond)
		if k == 4 {
			return nil, fail
		}
		return &k, nil
	})
	if peak.Load() > 8 || len(out) != len(in) {
		t.Fatalf("peak=%d count=%d", peak.Load(), len(out))
	}
	for i, r := range out {
		if i == 4 {
			if r.Err != fail || r.Response != nil {
				t.Fatal("missing failure")
			}
			continue
		}
		if r.Err != nil || r.Response == nil || *r.Response != i {
			t.Fatalf("out of order at %d", i)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, r := range (*Keyspace)(nil).BulkApply(ctx, make([]*pb.ApplyRequest, 10)) {
		if !errors.Is(r.Err, context.Canceled) {
			t.Fatal("cancelled item dispatched")
		}
	}
}

func TestReadSetRangeAndPointOnSameAnchor(t *testing.T) {
	view := bytes.Repeat([]byte{7}, 32)
	k := []byte("k")
	for _, first := range []bool{true, false} {
		rs := NewReadSet()
		if first {
			if e := rs.ObserveAbsent(k); e != nil {
				t.Fatal(e)
			}
		}
		if e := rs.addViews([]*pb.Check{{Key: k, ReadView: view}}); e != nil {
			t.Fatal(e)
		}
		if e := rs.ObserveAbsent(k); e != nil {
			t.Fatal(e)
		}
		if e := rs.addViews([]*pb.Check{{Key: []byte("earlier"), ReadView: view}, {Key: k, ReadView: bytes.Repeat([]byte{9}, 32)}}); !errors.Is(e, ErrReadSetConflict) {
			t.Fatalf("changed view accepted: %v", e)
		}
		checks := rs.Checks()
		if len(checks) != 1 || !bytes.Equal(checks[0].ReadView, view) || checks[0].GetExistence() != pb.Existence_EXISTENCE_ABSENT {
			t.Fatalf("lost guard %v", checks)
		}
		checks[0].ReadView[0] = 1
		if rs.Checks()[0].ReadView[0] != 7 {
			t.Fatal("aliased view")
		}
	}
}
