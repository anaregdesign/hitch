package config

import (
	"fmt"
	"strconv"
)

// SubscriptionLimits are local process quotas. Changing one never alters
// the replicated Topic policy or grants a coordinator additional access.
type SubscriptionLimits struct {
	Streams, Members, Bytes, Checks uint64
}

func DefaultSubscriptionLimits() SubscriptionLimits {
	return SubscriptionLimits{256, 65536, 1 << 30, 64}
}
func subscriptionLimits(lookup func(string) (string, bool)) (SubscriptionLimits, error) {
	l := DefaultSubscriptionLimits()
	for _, v := range []struct {
		name string
		dst  *uint64
	}{
		{"STREAMS", &l.Streams}, {"MEMBERS", &l.Members}, {"BYTES", &l.Bytes}, {"CHECKS", &l.Checks},
	} {
		name := "HITCH_SUBSCRIPTION_" + v.name
		if raw, ok := lookup(name); ok {
			n, err := strconv.ParseUint(raw, 10, 64)
			if err != nil || n == 0 || strconv.FormatUint(n, 10) != raw {
				return SubscriptionLimits{}, fmt.Errorf("%s must be a canonical positive integer", name)
			}
			*v.dst = n
		}
	}
	return l, nil
}
