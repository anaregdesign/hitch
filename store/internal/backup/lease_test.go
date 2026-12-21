package backup

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestRetryRenewsFromRemainingOnlineLease(t *testing.T) {
	for _, tc := range []struct {
		name      string
		requested time.Duration
		remaining uint64
	}{
		{"default TTL", DefaultLeaseTTL, 1000},
		{"longer retry", 5 * time.Minute, 1000},
		{"near expiry", 5 * time.Minute, 1},
		{"shorter retry", time.Second, 60000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				begin := time.Now()
				ttl := uint64(tc.requested.Milliseconds())
				expiry := begin.Add(time.Duration(tc.remaining) * time.Millisecond)
				rejected := errors.New("pin replaced")
				calls := 0
				err := maintainOnlineLease(t.Context(), nil, ttl, tc.remaining, func() (uint64, error) {
					calls++
					if !time.Now().Before(expiry) {
						t.Fatal("renewed after expiry")
					}
					if calls == 1 {
						want := time.Duration(min(ttl, tc.remaining)) * time.Millisecond / 3
						if got := time.Since(begin); got != want {
							t.Fatalf("first renewal after %v, want %v", got, want)
						}
						// Renew grants the requested TTL. A slow response must
						// not add another delay to the next renewal.
						begin = time.Now()
						expiry = begin.Add(tc.requested)
						time.Sleep(50 * time.Millisecond)
						return ttl, nil
					}
					if got := time.Since(begin); got != tc.requested/3 {
						t.Fatalf("second renewal after %v, want %v", got, tc.requested/3)
					}
					return 0, rejected
				})
				if !errors.Is(err, rejected) || calls != 2 {
					t.Fatalf("unexpected renewal result after %d calls: %v", calls, err)
				}
			})
		})
	}
}
