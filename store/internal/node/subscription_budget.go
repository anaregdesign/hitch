package node

import (
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/anaregdesign/hitch/store/internal/config"
)

const (
	streamCharge = 4096
	memberCharge = 2048
)

type subscriptionUsage struct{ streams, members, bytes uint64 }
type subscriptionBudget struct {
	mu            sync.Mutex
	limit         config.SubscriptionLimits
	used, refused subscriptionUsage
	checks        chan struct{}
}

func (b *subscriptionBudget) init(l config.SubscriptionLimits) {
	if l == (config.SubscriptionLimits{}) {
		l = config.DefaultSubscriptionLimits()
	}
	b.limit = l
	// The channel carries no data. Four checks per stream are the most
	// that can ever enter. A large configured count must not wrap an int.
	b.checks = make(chan struct{}, min(l.Checks, uint64(^uint(0)>>1)))
}

func (b *subscriptionBudget) take(v subscriptionUsage) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case v.streams > b.limit.Streams-b.used.streams:
		b.refused.streams++
		return false
	case v.members > b.limit.Members-b.used.members:
		b.refused.members++
		return false
	case v.bytes > b.limit.Bytes-b.used.bytes:
		b.refused.bytes++
		return false
	}
	b.used.streams += v.streams
	b.used.members += v.members
	b.used.bytes += v.bytes
	return true
}

func (b *subscriptionBudget) release(v subscriptionUsage) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.used.streams -= v.streams
	b.used.members -= v.members
	b.used.bytes -= v.bytes
}

func (b *subscriptionBudget) enter(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case b.checks <- struct{}{}:
		if err := ctx.Err(); err != nil {
			b.leave()
			return err
		}
		return nil
	}
}

func (b *subscriptionBudget) leave() { <-b.checks }

func (b *subscriptionBudget) metrics(w io.Writer) {
	b.mu.Lock()
	used, limit, refused := b.used, b.limit, b.refused
	b.mu.Unlock()
	for _, m := range []struct {
		label                   string
		current, limit, refused uint64
	}{
		{"streams", used.streams, limit.Streams, refused.streams},
		{"members", used.members, limit.Members, refused.members},
		{"bytes", used.bytes, limit.Bytes, refused.bytes},
		{"checks", uint64(len(b.checks)), limit.Checks, 0},
	} {
		fmt.Fprintf(w, "hitch_store_subscription_used{resource=%q} %d\nhitch_store_subscription_limit{resource=%q} %d\nhitch_store_subscription_refusals_total{resource=%q} %d\n", m.label, m.current, m.label, m.limit, m.label, m.refused)
	}
}
