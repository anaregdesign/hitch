//go:build leandiff

package messaging

import (
	"encoding/json"
	"google.golang.org/protobuf/proto"
	"os"
	"testing"
)

// H-RET-02. Measure the real encoded charges, including each assigned
// offset and accepted time. Replay may drop one complete old event.
func TestLeanRetention(t *testing.T) {
	raw, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	var cases struct {
		Retention []struct {
			Used, Incoming, Quota int
			Pinned                bool
			Expected              *int
		}
	}
	if err := json.Unmarshal(raw, &cases); err != nil || len(cases.Retention) != 72 {
		t.Fatalf("vectors: %v, count=%d", err, len(cases.Retention))
	}
	for _, r := range cases.Retention {
		topic := testPolicy(t).Topic("shop", "orders")
		topic.RetentionBytes, topic.RetainUntilAck = r.Quota, r.Pinned
		if r.Pinned {
			topic.RetentionMillis = 0
		}
		part := topic.Route([]byte("key"))
		s, err := topic.OpenPartition(part, nil, 1)
		if err != nil {
			t.Fatal(err)
		}
		for i, n := range []int{r.Used, r.Incoming} {
			e := testEvent(uint64(i), n)
			e.Offset, e.AcceptedUnixMillis = uint64(i), 1
			e.Publication.Payload = e.Publication.Payload[:2*n-proto.Size(e)]
			if proto.Size(e) != n {
				t.Fatal("wrong input charge")
			}
			e.Offset, e.AcceptedUnixMillis = 0, 0
			before := proto.CloneOf(s)
			_, err := topic.Append(s, e, 1, uint64(i))
			if i == 0 {
				if err != nil {
					t.Fatal(err)
				}
				continue
			}
			if r.Expected == nil {
				if err != ErrFull || !proto.Equal(before, s) {
					t.Fatalf("unsafe admission %+v, err=%v", r, err)
				}
				continue
			}
			total := 0
			for _, row := range s.History {
				total += proto.Size(row)
			}
			if err != nil || total != *r.Expected || s.Next != 2 {
				t.Fatalf("admission %+v, expected %d, got %d, err=%v", r, *r.Expected, total, err)
			}
			encoded, err := Encode(s)
			if err != nil {
				t.Fatal(err)
			}
			reopened, err := topic.OpenPartition(part, encoded, 1)
			if err != nil || !proto.Equal(s, reopened) {
				t.Fatalf("after reopen %+v, err=%v", r, err)
			}
		}
	}
}
