package catalog

import (
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
)

func TestTryLookupSkipsBusyCatalogAndClonesAppliedRoute(t *testing.T) {
	fixture := openTestCatalog(t)
	key := []byte{0, 0, 0, 1, 'a'}
	first := fixture.clock.TryLookup(key)
	if first.GetTarget().GetShardId() != 2 {
		t.Fatalf("unexpected applied route: %v", first)
	}
	first.Target.RangeEpoch++
	if got := fixture.clock.TryLookup(key); got.GetTarget().GetRangeEpoch() != 1 {
		t.Fatalf("modifying a routing hint changed the published catalog: %v", got)
	}
	fixture.clock.mu.Lock()
	defer fixture.clock.mu.Unlock()
	wait := make(chan *cluster.ShardRoute, 1)
	go func() { wait <- fixture.clock.TryLookup(key) }()
	select {
	case route := <-wait:
		if route != nil {
			t.Fatalf("busy catalog unexpectedly supplied a route: %v", route)
		}
	case <-time.After(time.Second):
		t.Fatal("routing hint waited on the catalog apply lock")
	}
}
