package catalog

import (
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
)

func TestTryLookupSkipsBusyCatalogAndClonesAppliedRoute(t *testing.T) {
	fixture := openTestCatalog(t)
	key := []byte{0, 0, 0, 1, 'a'}
	first := fixture.machine.TryLookup(key)
	if first.GetTarget().GetShardId() != 2 {
		t.Fatalf("unexpected applied route: %v", first)
	}
	first.Target.RangeEpoch++
	if got := fixture.machine.TryLookup(key); got.GetTarget().GetRangeEpoch() != 1 {
		t.Fatalf("modifying a routing hint changed the published catalog: %v", got)
	}
	fixture.machine.mu.Lock()
	defer fixture.machine.mu.Unlock()
	wait := make(chan *cluster.ShardRoute, 1)
	go func() { wait <- fixture.machine.TryLookup(key) }()
	select {
	case route := <-wait:
		if route != nil {
			t.Fatalf("busy catalog unexpectedly supplied a route: %v", route)
		}
	case <-time.After(time.Second):
		t.Fatal("routing hint waited on the catalog apply lock")
	}
}
