//go:build leandiff

package sdk

import (
	"encoding/json"
	"os"
	"testing"
)

func TestLeanIngress(t *testing.T) {
	var data struct {
		Admission []struct {
			Used, Charge [3]uint64
			OK           bool
		}
	}
	raw, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil || json.Unmarshal(raw, &data) != nil || len(data.Admission) != 540 {
		t.Fatal("missing admissions", err)
	}
	b, _ := NewGatewaySubscriptions(nil)
	b.limit = ingressCost{257, 65537, 4097}
	for _, tc := range data.Admission {
		b.used = ingressCost{tc.Used[0], tc.Used[1], tc.Used[2]}
		before := b.used
		v := ingressCost{tc.Charge[0], tc.Charge[1], tc.Charge[2]}
		if got := (&ingressClaim{pool: b}).charge(v) == nil; got != tc.OK || (!got && b.used != before) {
			t.Fatal(tc, b.used)
		}
	}
}
