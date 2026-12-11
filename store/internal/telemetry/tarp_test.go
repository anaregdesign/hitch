package telemetry

import (
	"testing"

	"github.com/anaregdesign/tarp"
)

func TestTarpStatsRetainReplacedHandleWithoutDoubleCounting(t *testing.T) {
	var metrics Tarp
	scope := metrics.Database("data", "state")
	key := TarpLabels{Group: "data", Database: "state", Phase: "writer_wait", Path: "append", Outcome: "committed"}
	check := func(want uint64) {
		t.Helper()
		stats := metrics.Snapshot()
		series := stats.Series[key]
		if series.Count != want || len(stats.Bounds) == 0 || len(series.Buckets) != len(stats.Bounds) {
			t.Fatalf("observations for %v = %v, want count %d and valid buckets", key, series, want)
		}
		for i := 1; i < len(series.Buckets); i++ {
			if series.Buckets[i] < series.Buckets[i-1] || series.Buckets[i] > series.Count {
				t.Fatalf("noncumulative histogram: %v", series.Buckets)
			}
		}
	}
	open := func() *tarp.DB {
		t.Helper()
		db, err := tarp.Open(t.TempDir(), scope.Options(tarp.Options{}))
		if err != nil {
			t.Fatal(err)
		}
		scope.Track(db)
		t.Cleanup(func() { _ = scope.Close(db) })
		return db
	}
	first := open()
	if err := first.Put([]byte("key"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	check(1)
	check(1)
	second := open()
	if err := second.Put([]byte("key"), []byte("new")); err != nil {
		t.Fatal(err)
	}
	check(2)
	if err := scope.Close(first); err != nil {
		t.Fatal(err)
	}
	check(2)
	if err := second.Put([]byte("key"), []byte("updated")); err != nil {
		t.Fatal(err)
	}
	check(3)
	if err := scope.Close(second); err != nil {
		t.Fatal(err)
	}
	check(3)
}

func TestTarpDatabaseSharesCachePoolAndReclaimsActiveDBs(t *testing.T) {
	pool, err := tarp.NewCachePool(tarp.CachePoolOptions{TotalBudgetBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	var metrics Tarp
	metrics.SetCachePool(pool)
	scope := metrics.Database("data", "state")

	db1, err := tarp.Open(t.TempDir(), scope.Options(tarp.Options{}))
	if err != nil {
		t.Fatal(err)
	}
	scope.Track(db1)
	db2, err := tarp.Open(t.TempDir(), scope.Options(tarp.Options{}))
	if err != nil {
		t.Fatal(err)
	}
	scope.Track(db2)

	if got := metrics.CachePoolMetrics().ActiveDBs; got != 2 {
		t.Fatalf("ActiveDBs = %d, want 2", got)
	}
	if err := scope.Close(db1); err != nil {
		t.Fatal(err)
	}
	if got := metrics.CachePoolMetrics().ActiveDBs; got != 1 {
		t.Fatalf("ActiveDBs after first close = %d, want 1", got)
	}
	if err := scope.Close(db2); err != nil {
		t.Fatal(err)
	}
	if got := metrics.CachePoolMetrics().ActiveDBs; got != 0 {
		t.Fatalf("ActiveDBs after second close = %d, want 0", got)
	}
}
