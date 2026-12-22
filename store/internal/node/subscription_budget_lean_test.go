//go:build leandiff

package node

import (
	"encoding/json"
	"github.com/anaregdesign/hitch/store/internal/config"
	"os"
	"testing"
)

func TestLeanAdmission(t *testing.T) {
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
	var b subscriptionBudget
	b.init(config.SubscriptionLimits{Streams: 257, Members: 65537, Bytes: 4097, Checks: 1})
	for _, tc := range data.Admission {
		b.used = subscriptionUsage{tc.Used[0], tc.Used[1], tc.Used[2]}
		before := b.used
		v := subscriptionUsage{tc.Charge[0], tc.Charge[1], tc.Charge[2]}
		if got := b.take(v); got != tc.OK || (!got && b.used != before) {
			t.Fatal(tc, b.used)
		}
	}
}
