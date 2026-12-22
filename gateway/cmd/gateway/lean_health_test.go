//go:build leandiff

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
)

func TestLeanGatewayHealth(t *testing.T) {
	data, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	var cases struct {
		RoleProbes []struct {
			Bound, Passed, Draining   bool
			GatewayLive, GatewayReady int
		}
	}
	if err := json.Unmarshal(data, &cases); err != nil || len(cases.RoleProbes) != 8 {
		t.Fatalf("expected eight Gateway probe cases: %v", err)
	}
	for _, tc := range cases.RoleProbes {
		var listening atomic.Bool
		listening.Store(tc.Bound)
		p := gatewayHealth(t.Context(), &listening, func(context.Context) error {
			if !tc.Passed {
				return errors.New("Catalog unavailable")
			}
			return nil
		})
		if tc.Draining {
			p.Drain()
		}
		for path, want := range map[string]int{"/livez": tc.GatewayLive, "/readyz": tc.GatewayReady} {
			w := httptest.NewRecorder()
			p.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
			if w.Code != want {
				t.Errorf("Gateway %s %+v = %d, want %d", path, tc, w.Code, want)
			}
		}
	}
}
