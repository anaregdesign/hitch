//go:build leandiff

package messaging

import (
	"encoding/json"
	"os"
	"testing"

	"google.golang.org/protobuf/proto"
)

// Check allowed and rejected transitions, including a matching retry from
// the old owner and the competitor's first read at the expiry boundary.
func TestLeanHandoff(t *testing.T) {
	var cases struct {
		Handoffs []struct {
			Drained, Accepted, Owned, Receipt, Pin, Available bool
			Now, Deadline                                     int64
			Principal, Consumer, Incarnation, Tokens          int
			Generation, Epoch, Next, FinalEpoch               uint64
		}
	}
	raw, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(raw, &cases); err != nil || len(cases.Handoffs) != 432 {
		t.Fatalf("handoff predictions: %v, count %d", err, len(cases.Handoffs))
	}
	for _, row := range cases.Handoffs {
		f := newControlFixture(t)
		d := f.pull(0)
		if row.Drained {
			f.ack(f.ackRequest(d.AckToken), nil)
		}
		f.s.NowMillis = row.Now
		q := releaseFor(f.sub, row.Epoch)
		q.Generation = row.Generation
		q.Target = proto.CloneOf(q.Target)
		if row.Incarnation != 1 {
			q.Target.ClusterIncarnation = []byte("stale")
		}
		if row.Consumer != 1 {
			q.Consumer = "other"
		}
		principal := []string{"", "bank", "backup", "auditor"}[row.Principal]
		before := proto.CloneOf(f.s)
		err := f.topic.ReleaseAssignment(f.s, q, principal)
		g := f.group()
		if (err == nil) != row.Accepted || err != nil && !proto.Equal(before, f.s) ||
			(g.Owner != "") != row.Owned || (g.LastAck != nil) != row.Receipt || g.Epoch != row.FinalEpoch ||
			g.Next != row.Next || g.LeaseUntilMillis != row.Deadline || len(g.Ranges) != row.Tokens {
			t.Fatalf("release: Lean %+v, Go %v, %v", row, g, err)
		}
		f.sub.ExpectedAssignmentEpoch = proto.Uint64(1)
		if _, err := f.topic.Subscribe(proto.CloneOf(f.s), f.sub, "bank", 0); (err == nil) != row.Pin {
			t.Fatalf("reconnect: Lean %+v, Go %v", row, err)
		}
		f.sub.ExpectedAssignmentEpoch = nil
		f.sub.Consumer = "other"
		f.sub.WaitForAssignment = true
		if _, err := f.topic.Subscribe(f.s, f.sub, "backup", 0); (err == nil) != row.Available || err != nil && err != ErrHeld {
			t.Fatalf("competing acquire: Lean %+v, Go %v", row, err)
		}
	}
	t.Logf("compared %d release and acquisition traces", len(cases.Handoffs))
}
