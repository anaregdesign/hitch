//go:build leandiff

package node

import (
	"encoding/json"
	"os"
	"testing"
)

func TestLeanSubscriptionSet(t *testing.T) {
	var cases struct {
		Returns []struct {
			Held, Park, Accepted, Parked bool
			Seq, Frame                   uint64
		}
	}
	raw, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(raw, &cases); err != nil || len(cases.Returns) != 64 {
		t.Fatalf("missing return predictions: %v", err)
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
	t.Logf("compared %d credit predictions", len(cases.Returns))
}
