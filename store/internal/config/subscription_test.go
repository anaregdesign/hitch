package config

import "testing"

func TestSubscriptionLimits(t *testing.T) {
	input := map[string]string{"HITCH_SUBSCRIPTION_STREAMS": "257", "HITCH_SUBSCRIPTION_MEMBERS": "65537", "HITCH_SUBSCRIPTION_BYTES": "18446744073709551615", "HITCH_SUBSCRIPTION_CHECKS": "4"}
	lookup := func(k string) (string, bool) { s, ok := input[k]; return s, ok }
	if got, err := subscriptionLimits(lookup); err != nil || got != (SubscriptionLimits{257, 65537, ^uint64(0), 4}) {
		t.Fatal(got, err)
	}
	for _, bad := range []string{"0", "-1", "05", "+10", "18446744073709551616"} {
		input["HITCH_SUBSCRIPTION_BYTES"] = bad
		if _, err := subscriptionLimits(lookup); err == nil {
			t.Fatal("accepted", bad)
		}
	}
}
