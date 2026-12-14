package telemetry

import (
	"slices"
	"sync"
	"time"

	"github.com/anaregdesign/tarp"
)

// Tarp aggregates active handles and retains their counter history after retirement.
// It has no per-shard series and retains no references to closed handles.
type Tarp struct {
	mu        sync.Mutex
	active    map[*tarp.DB]tarpRole
	retired   TarpStats
	syncDelay time.Duration
	cachePool *tarp.CachePool
}

type tarpRole struct{ group, database string }

type TarpStats struct {
	Bounds []time.Duration
	Series map[TarpLabels]tarp.CommitPhaseStats
}

type TarpLabels struct {
	Group, Database, Phase, Path, Outcome string
}

// TarpDatabase identifies a database's bounded role. Its zero value disables collection.
type TarpDatabase struct {
	metrics *Tarp
	role    tarpRole
}

func (t *Tarp) Database(group, database string) TarpDatabase {
	return TarpDatabase{metrics: t, role: tarpRole{group: group, database: database}}
}

// SetSyncDelay configures an opt-in WAL sync floor for benchmark simulation.
// A zero or negative duration disables any delay with zero runtime overhead.
func (t *Tarp) SetSyncDelay(delay time.Duration) {
	if t == nil {
		return
	}
	t.syncDelay = max(time.Duration(0), delay)
}

// SetCachePool configures a node-shared clean cache pool injected into every
// database opened through this collector.
func (t *Tarp) SetCachePool(pool *tarp.CachePool) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.cachePool = pool
	t.mu.Unlock()
}

// CachePoolMetrics returns a snapshot of the attached CachePool, or zero when
// no pool is configured.
func (t *Tarp) CachePoolMetrics() tarp.CachePoolMetrics {
	if t == nil {
		return tarp.CachePoolMetrics{}
	}
	t.mu.Lock()
	pool := t.cachePool
	t.mu.Unlock()
	if pool == nil {
		return tarp.CachePoolMetrics{}
	}
	return pool.Metrics()
}

func (d TarpDatabase) Apply(db *tarp.DB, batch *tarp.WriteBatch) error {
	return d.WithSyncDelay(func() error { return db.Apply(batch) })
}

// WithSyncDelay applies the qualification fixture's minimum duration to a
// successful durable publication. A sequential Raft journal is separate
// from the shared Tarp cache and Tarp commit counters.
func (d TarpDatabase) WithSyncDelay(publish func() error) error {
	if d.metrics == nil || d.metrics.syncDelay <= 0 {
		return publish()
	}
	started := time.Now()
	err := publish()
	if err == nil {
		if remaining := d.metrics.syncDelay - time.Since(started); remaining > 0 {
			time.Sleep(remaining)
		}
	}
	return err
}

func (d TarpDatabase) Options(options tarp.Options) tarp.Options {
	if d.metrics == nil {
		return options
	}
	options.CommitTelemetry = true
	if options.CachePool == nil {
		d.metrics.mu.Lock()
		options.CachePool = d.metrics.cachePool
		d.metrics.mu.Unlock()
	}
	return options
}

func (d TarpDatabase) Track(db *tarp.DB) {
	if d.metrics == nil {
		return
	}
	d.metrics.mu.Lock()
	defer d.metrics.mu.Unlock()
	if d.metrics.active == nil {
		d.metrics.active = make(map[*tarp.DB]tarpRole)
	}
	d.metrics.active[db] = d.role
}

func (d TarpDatabase) Close(db *tarp.DB) error {
	err := db.Close()
	if d.metrics == nil {
		return err
	}
	d.metrics.mu.Lock()
	defer d.metrics.mu.Unlock()
	if role, ok := d.metrics.active[db]; ok {
		d.metrics.retired.add(role, db.CommitStats())
		delete(d.metrics.active, db)
	}
	return err
}

func (t *Tarp) Snapshot() TarpStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	stats := TarpStats{
		Bounds: slices.Clone(t.retired.Bounds),
		Series: make(map[TarpLabels]tarp.CommitPhaseStats, len(t.retired.Series)),
	}
	for labels, series := range t.retired.Series {
		series.Buckets = slices.Clone(series.Buckets)
		stats.Series[labels] = series
	}
	for db, role := range t.active {
		stats.add(role, db.CommitStats())
	}
	return stats
}

func (t *TarpStats) add(role tarpRole, snapshot tarp.CommitStats) {
	if len(snapshot.Series) == 0 {
		return
	}
	// Tarp uses the same histogram bounds across all handles in this process.
	if t.Bounds == nil {
		t.Bounds = snapshot.Bounds
	}
	if t.Series == nil {
		t.Series = make(map[TarpLabels]tarp.CommitPhaseStats)
	}
	for _, series := range snapshot.Series {
		labels := TarpLabels{role.group, role.database, series.Phase, series.Path, series.Outcome}
		total, ok := t.Series[labels]
		if !ok {
			t.Series[labels] = series
			continue
		}
		total.Count += series.Count
		total.TotalNanoseconds += series.TotalNanoseconds
		for i, count := range series.Buckets {
			total.Buckets[i] += count
		}
		t.Series[labels] = total
	}
}
