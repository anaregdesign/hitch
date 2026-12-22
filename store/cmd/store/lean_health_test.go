//go:build leandiff

package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"

	"github.com/anaregdesign/hitch/store/internal/node"
)

func TestLeanStoreHealth(t *testing.T) {
	data, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	var cases struct {
		RoleProbes []struct {
			Bound, Passed, Draining bool
			StoreLive, StoreReady   int
		}
	}
	if err := json.Unmarshal(data, &cases); err != nil || len(cases.RoleProbes) != 8 {
		t.Fatalf("expected eight Store probe cases: %v", err)
	}
	for _, tc := range cases.RoleProbes {
		var serving atomic.Pointer[node.Node]
		if tc.Bound {
			serving.Store(&node.Node{})
		}
		ctx, cancel := context.WithCancel(t.Context())
		if !tc.Passed {
			cancel()
		}
		p := storeHealth(ctx, &serving)
		if tc.Draining {
			p.Drain()
		}
		for path, want := range map[string]int{"/livez": tc.StoreLive, "/readyz": tc.StoreReady} {
			w := httptest.NewRecorder()
			p.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
			if w.Code != want {
				t.Errorf("Store %s %+v = %d, want %d", path, tc, w.Code, want)
			}
		}
		cancel()
	}
}
