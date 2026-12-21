//go:build leandiff

package node

import (
	"encoding/json"
	"os"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
)

func TestLeanSubscriptionSet(t *testing.T) {
	var cases struct {
		SetCases []struct {
			Start, Parked, Winner int
			Frames, Events, Bytes uint32
			Free                  [3]uint32
		}
		Returns []struct {
			Held, Park, Accepted, Parked bool
			Seq, Frame                   uint64
		}
	}
	raw, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(raw, &cases); err != nil || len(cases.SetCases) != 576 || len(cases.Returns) != 64 {
		t.Fatalf("missing scheduling or return predictions: %v", err)
	}
	for _, q := range cases.SetCases {
		s := subscriptionSet{cursor: q.Start, free: setCost{q.Frames, q.Events, q.Bytes}, members: make([]setMember, 3)}
		for i := range s.members {
			s.members[i] = setMember{in: &cluster.SubscribeRequest{MaxEvents: uint32(i + 1), MaxBytes: uint32((3 - i) * 4)}, dirty: true, waiter: subscriptionWaiter{index: uint32(i)}}
			if i == q.Parked {
				s.members[i].phase = setParked
			}
		}
		m, _ := s.selectReady(1)
		got := len(s.members)
		if m != nil {
			got = int(m.waiter.index)
		}
		if got != q.Winner || s.free != (setCost{q.Free[0], q.Free[1], q.Free[2]}) {
			t.Fatalf("reservation: Lean %+v, Go member %d, free %+v", q, got, s.free)
		}
	}
	for _, q := range cases.Returns {
		m := setMember{seq: q.Seq, cost: setCost{1, 2, 12}, epoch: 8, sent: 17}
		if q.Held {
			m.phase = setHeld
		}
		s := subscriptionSet{members: []setMember{m}}
		err := s.command(returnCredit(0, q.Frame, q.Park))
		after := s.members[0]
		var want setCost
		if q.Accepted {
			want = m.cost
		}
		if (err == nil) != q.Accepted || (after.phase == setParked) != q.Parked || after.epoch != 8 || after.sent != 17 || s.free != want {
			t.Fatalf("credit: Lean %+v, Go member %+v, free %+v, error %v", q, after, s.free, err)
		}
	}
	t.Logf("compared %d scheduling and %d credit predictions", len(cases.SetCases), len(cases.Returns))
}
