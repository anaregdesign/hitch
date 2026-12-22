package sdk

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"

	"connectrpc.com/connect"
)

// GatewaySubscriptions owns process-local admission for both subscription
// services. Share one instance across the two handlers of a Gateway.
type GatewaySubscriptions struct {
	mu                   sync.Mutex
	used, limit, refused ingressCost
	checks               chan struct{}
}
type ingressCost struct{ streams, members, bytes uint64 }
type ingressClaim struct {
	pool *GatewaySubscriptions
	cost ingressCost
}
type ingressKey struct{}

// NewGatewaySubscriptions reads the four HITCH_SUBSCRIPTION_* settings.
// A nil lookup selects the defaults. The limits are local to this Gateway.
func NewGatewaySubscriptions(lookup func(string) (string, bool)) (*GatewaySubscriptions, error) {
	g := &GatewaySubscriptions{limit: ingressCost{maxSubscriptions, 65536, 1 << 30}}
	checks := uint64(64)
	if lookup != nil {
		for _, v := range []struct {
			name string
			dst  *uint64
		}{
			{"STREAMS", &g.limit.streams}, {"MEMBERS", &g.limit.members}, {"BYTES", &g.limit.bytes}, {"CHECKS", &checks},
		} {
			name := "HITCH_SUBSCRIPTION_" + v.name
			if raw, ok := lookup(name); ok {
				n, err := strconv.ParseUint(raw, 10, 64)
				if err != nil || n == 0 || strconv.FormatUint(n, 10) != raw {
					return nil, fmt.Errorf("%s must be a canonical positive integer", name)
				}
				*v.dst = n
			}
		}
	}
	g.checks = make(chan struct{}, min(checks, uint64(^uint(0)>>1)))
	return g, nil
}

func (c *ingressClaim) charge(v ingressCost) error {
	g := c.pool
	g.mu.Lock()
	defer g.mu.Unlock()
	var reason string
	switch {
	case v.streams > g.limit.streams-g.used.streams:
		g.refused.streams++
		reason = "streams"
	case v.members > g.limit.members-g.used.members:
		g.refused.members++
		reason = "members"
	case v.bytes > g.limit.bytes-g.used.bytes:
		g.refused.bytes++
		reason = "bytes"
	default:
		g.used.streams += v.streams
		g.used.members += v.members
		g.used.bytes += v.bytes
		c.cost.streams += v.streams
		c.cost.members += v.members
		c.cost.bytes += v.bytes
		return nil
	}
	return connect.NewError(connect.CodeResourceExhausted, fmt.Errorf("subscription budget exceeded: %s", reason))
}

func (c *ingressClaim) close() {
	g := c.pool
	g.mu.Lock()
	defer g.mu.Unlock()
	g.used.streams -= c.cost.streams
	g.used.members -= c.cost.members
	g.used.bytes -= c.cost.bytes
	c.cost = ingressCost{}
}

func (c *ingressClaim) enter(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case c.pool.checks <- struct{}{}:
		if err := ctx.Err(); err != nil {
			c.leave()
			return err
		}
		return nil
	}
}

func (c *ingressClaim) leave() { <-c.pool.checks }

// WriteMetrics appends aggregate text metrics to the operator response.
func (g *GatewaySubscriptions) WriteMetrics(w io.Writer) {
	g.mu.Lock()
	used, limit, refused := g.used, g.limit, g.refused
	g.mu.Unlock()
	for _, m := range []struct {
		label                   string
		current, limit, refused uint64
	}{
		{"streams", used.streams, limit.streams, refused.streams},
		{"members", used.members, limit.members, refused.members},
		{"bytes", used.bytes, limit.bytes, refused.bytes},
		{"checks", uint64(len(g.checks)), uint64(cap(g.checks)), 0},
	} {
		fmt.Fprintf(w, "hitch_gateway_subscription_used{resource=%q} %d\nhitch_gateway_subscription_limit{resource=%q} %d\nhitch_gateway_subscription_refusals_total{resource=%q} %d\n", m.label, m.current, m.label, m.limit, m.label, m.refused)
	}
}

// Wrap selects this budget for either SDK subscription handler.
func (g *GatewaySubscriptions) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ingressKey{}, &ingressClaim{pool: g})))
	})
}
