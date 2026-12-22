package sdk

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/pb/hitch/messaging/v1/messagingv1connect"
)

func TestGatewaySubscriptionBudget(t *testing.T) {
	for _, bad := range []string{"0", "04", "-1", "18446744073709551616"} {
		if _, err := NewGatewaySubscriptions(func(string) (string, bool) { return bad, true }); err == nil {
			t.Fatal("accepted", bad)
		}
	}
	g, err := NewGatewaySubscriptions(func(k string) (string, bool) {
		v, ok := map[string]string{"HITCH_SUBSCRIPTION_STREAMS": "2", "HITCH_SUBSCRIPTION_MEMBERS": "65537", "HITCH_SUBSCRIPTION_BYTES": "134227968", "HITCH_SUBSCRIPTION_CHECKS": "1"}[k]
		return v, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{}, 2)
	h := g.Wrap(limitSubscriptions(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c := r.Context().Value(ingressKey{}).(*ingressClaim)
		if err := c.enter(r.Context()); err != nil {
			t.Error(err)
			return
		}
		if r.URL.Path == messagingv1connect.SubscriptionSetServiceSubscribeManyProcedure {
			if err := c.charge(ingressCost{members: 65537, bytes: 65537 * 2048}); err != nil {
				t.Error(err)
			}
			if connect.CodeOf(c.charge(ingressCost{members: 1})) != connect.CodeResourceExhausted {
				t.Error("excess members")
			}
		}
		c.leave()
		ready <- struct{}{}
		<-r.Context().Done()
	})))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	invoke := func(path string) string {
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, path, nil)
		r.Header.Set("Content-Type", "application/connect+proto")
		w := subscriptionRecorder{httptest.NewRecorder()}
		h.ServeHTTP(w, r)
		return w.Body.String()
	}
	done := make(chan struct{}, 2)
	for _, path := range []string{messagingv1connect.MessagingServiceSubscribeProcedure, messagingv1connect.SubscriptionSetServiceSubscribeManyProcedure} {
		go func() { invoke(path); done <- struct{}{} }()
		<-ready
	}
	if !strings.Contains(invoke(messagingv1connect.MessagingServiceSubscribeProcedure), "resource_exhausted") {
		t.Error("excess stream")
	}
	cancel()
	<-done
	<-done
	var out strings.Builder
	g.WriteMetrics(&out)
	if g.used != (ingressCost{}) || g.refused.streams != 1 || g.refused.members != 1 || len(g.checks) != 0 || !strings.Contains(out.String(), "hitch_gateway_subscription_limit") {
		t.Fatal(out.String())
	}
}
