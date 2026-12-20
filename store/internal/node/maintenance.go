package node

import (
	"context"
	"errors"
	"io"
	"log"
	"os"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

const (
	defaultMaintenanceInterval       = 30 * time.Second
	defaultMinFreeBytes              = 64 << 20
	maintenanceIdlePeriod            = 500 * time.Millisecond
	maintenanceCheckPeriod           = 150 * time.Millisecond
	maxMaintenanceApplyLag           = 8
	maxIdleCPUUtilization            = 0.70
	maxIdleDiskBytesPerSecond        = 8 << 20
	historyWorkPeriod                = 2 * time.Second
	maintenanceBacklogInterval       = 25 * time.Millisecond
	maintenanceRetryInterval         = time.Second
	maintenanceMutationThreshold     = 1024
	maintenanceSliceDuration         = 200 * time.Millisecond
	maintenanceIdlePages             = 128
	maintenanceForegroundPages       = 32
	maintenancePressurePages         = 8
	defaultForegroundMaintenancePace = 5 * time.Millisecond
	defaultForegroundCompactBytes    = 16 << 20
	snapshotPaceBytes                = 512 << 10
	defaultSnapshotChunkPace         = time.Millisecond
)

type maintenanceTimestamp struct{}

type MaintenanceOptions struct {
	// Interval is the idle period between rounds, default 30 seconds.
	// A negative value disables history maintenance and sorting.
	Interval time.Duration
	// MinFreeBytes reserves free space before counting checkpoint requirements.
	MinFreeBytes uint64
	// ForegroundPace bounds inter-page sleep when pruning history/terminal rows under active foreground load.
	ForegroundPace time.Duration
	// ForegroundCompactBytes permits concurrent compaction when obsolete and tombstone bytes reach this threshold.
	ForegroundCompactBytes uint64
	// SnapshotChunkPace bounds sleep per 512 KiB of snapshot/seed I/O while foreground work is active.
	SnapshotChunkPace time.Duration
	// Suspended is optional and reports when cluster operations fence maintenance.
	Suspended func() bool
}

// Operations owns the Store's operational metrics and background sorter.
type Operations struct {
	node              *Node
	options           MaintenanceOptions
	started           time.Time
	inflight          atomic.Int64
	timestampInflight atomic.Int64
	activity          atomic.Int64
	sorting           atomic.Bool
	foregroundPaces   atomic.Uint64
	resourceBusy      atomic.Bool

	cancelMu sync.Mutex
	cancel   context.CancelFunc

	collectMu          sync.Mutex
	mu                 sync.Mutex
	rpc                map[rpcMetricKey]*durationMetric
	prewriteRejected   prewriteRejections
	timestamp          map[rpcMetricKey]*durationMetric
	readBarrier        map[rpcMetricKey]*durationMetric
	localReadFallbacks map[rpcMetricKey]uint64
	readTimestamp      map[rpcMetricKey]*durationMetric
	readFence          map[rpcMetricKey]*durationMetric
	readSnapshot       map[rpcMetricKey]*durationMetric
	sort               map[string]*durationMetric
	deferrals          map[string]uint64
	topology           map[string]uint64
	splitPreflight     map[string]uint64
	automatic          map[string]uint64
	applyPrecheck      map[string]uint64
	leaderBalance      map[rpcMetricKey]uint64
	unlinked           uint64
	retained           uint64
	historyReclaimed   uint64
	terminalReclaimed  uint64
	raftElections      uint64
	raftLosses         uint64
	raftObserved       map[*raftReplica]raftObservation
}

func (n *Node) StartMaintenance(options MaintenanceOptions) *Operations {
	if options.Interval == 0 {
		options.Interval = defaultMaintenanceInterval
	}
	if options.MinFreeBytes == 0 {
		options.MinFreeBytes = defaultMinFreeBytes
	}
	if options.ForegroundPace == 0 {
		options.ForegroundPace = defaultForegroundMaintenancePace
	}
	if options.ForegroundCompactBytes == 0 {
		options.ForegroundCompactBytes = defaultForegroundCompactBytes
	}
	if options.SnapshotChunkPace == 0 {
		options.SnapshotChunkPace = defaultSnapshotChunkPace
	}
	ops := &Operations{
		node: n, options: options, started: time.Now(), rpc: make(map[rpcMetricKey]*durationMetric),
		timestamp:          make(map[rpcMetricKey]*durationMetric),
		readBarrier:        make(map[rpcMetricKey]*durationMetric),
		localReadFallbacks: make(map[rpcMetricKey]uint64),
		readTimestamp:      make(map[rpcMetricKey]*durationMetric),
		readFence:          make(map[rpcMetricKey]*durationMetric), readSnapshot: make(map[rpcMetricKey]*durationMetric),
		sort: make(map[string]*durationMetric), deferrals: make(map[string]uint64),
		topology: make(map[string]uint64), raftObserved: make(map[*raftReplica]raftObservation),
		splitPreflight: make(map[string]uint64),
		automatic:      make(map[string]uint64),
		applyPrecheck:  make(map[string]uint64),
		leaderBalance:  make(map[rpcMetricKey]uint64),
	}
	if options.Interval > 0 {
		n.worker.Go(ops.runMaintenance)
	}
	return ops
}

func (o *Operations) foregroundActive() bool {
	if o == nil {
		return false
	}
	if o.inflight.Load() > 0 {
		return true
	}
	last := o.activity.Load()
	if last == 0 {
		return false
	}
	return time.Since(o.started)-time.Duration(last) < maintenanceIdlePeriod
}

func (o *Operations) idleDuration() time.Duration {
	if o == nil {
		return 0
	}
	if o.inflight.Load() > 0 {
		return 0
	}
	now := time.Since(o.started)
	last := time.Duration(o.activity.Load())
	if last == 0 {
		return now
	}
	if now <= last {
		return 0
	}
	return now - last
}

func (o *Operations) beginForeground() func() {
	o.inflight.Add(1)
	o.activity.Store(time.Since(o.started).Nanoseconds())
	o.cancelMu.Lock()
	if o.cancel != nil {
		o.cancel()
	}
	o.cancelMu.Unlock()
	return func() {
		o.activity.Store(time.Since(o.started).Nanoseconds())
		o.inflight.Add(-1)
	}
}

type completedSort struct {
	generation string
	commits    uint64
}

type historySweep struct {
	next       time.Time
	generation string
	target     *cluster.ShardTarget
	mutations  uint64
	heldFloor  uint64
	sealed     uint64
	review     bool
	deferred   bool
	before     []byte
	started    bool
	complete   bool
	terminal   terminalSweep
}

// Each round visits every due local data leader once. A busy shard gets one
// bounded slice of each kind, leaving the same opportunity for later shards.
// Pruning progress and physical ordering have independent schedules.
func (o *Operations) runMaintenance() {
	timer := time.NewTimer(o.options.Interval)
	defer timer.Stop()
	previous := takeResourceSample()
	completed := make(map[*mvcc.Machine]completedSort)
	history := make(map[*mvcc.Machine]historySweep)
	var nextSort time.Time
	var sortIndex int
	for {
		select {
		case <-o.node.ctx.Done():
			return
		case <-timer.C:
		}
		current := takeResourceSample()
		pressure := resourcePressure(previous, current)
		previous = current
		o.resourceBusy.Store(pressure != "")
		replicas := o.node.localReplicas()
		// Discard all cursors when a machine leaves this Store. The sweep
		// also checks generation and target when the same handle is reused.
		live := make(map[*mvcc.Machine]bool)
		var candidates []*raftReplica
		for _, replica := range replicas {
			if replica.shardState != nil {
				live[replica.shardState] = true
				candidates = append(candidates, replica)
			}
		}
		for machine := range completed {
			if !live[machine] {
				delete(completed, machine)
			}
		}
		for machine := range history {
			if !live[machine] {
				delete(history, machine)
			}
		}
		wake := time.Now().Add(o.options.Interval)
		for _, replica := range candidates {
			if o.node.ctx.Err() != nil {
				return
			}
			machine := replica.shardState
			if !replica.raft.IsLeader() {
				delete(history, machine)
				continue
			}
			stats := machine.MaintenanceStats()
			if stats.Generation == "" || stats.Mutations == 0 && !o.node.cfg.ReclaimTransactions {
				delete(history, machine)
				continue
			}
			previousSweep := history[machine]
			if previousSweep.waitingUntilVisit(time.Now(), stats.Generation, machine.Target()) {
				if previousSweep.next.Before(wake) {
					wake = previousSweep.next
				}
				continue
			}
			sweep, err := o.pruneShard(replica, stats, previousSweep)
			delay := sweep.delay(o.options.Interval, machine.MaintenanceStats(), err)
			sweep.next = time.Now().Add(delay)
			history[machine] = sweep
			if sweep.next.Before(wake) {
				wake = sweep.next
			}
			if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) &&
				!errors.Is(err, consensus.ErrNotLeader) && !errors.Is(err, mvcc.ErrStaleTarget) {
				log.Printf("Store %d MVCC history maintenance: %v", o.node.cfg.StoreID, err)
			}
		}
		if len(candidates) > 0 && !time.Now().Before(nextSort) {
			// Never multiply full-file compaction attempts by the faster
			// backlog cadence. Include followers in the sorting rotation.
			replica := candidates[sortIndex%len(candidates)]
			sortIndex++
			nextSort = time.Now().Add(o.options.Interval)
			o.maintainOrder(replica.shardState, completed, pressure)
		}
		timer.Reset(time.Until(wake))
	}
}

func (o *Operations) maintainOrder(machine *mvcc.Machine, completed map[*mvcc.Machine]completedSort, pressure string) {
	stats := machine.MaintenanceStats()
	checkpoint := completedSort{generation: stats.Generation, commits: stats.Storage.WriteCommits}
	if stats.Generation == "" || completed[machine] == checkpoint {
		o.recordDeferral("up_to_date")
		return
	}
	if reason := o.spacePressure(stats.Storage.LiveRecordBytes); reason != "" {
		o.recordDeferral(reason)
		return
	}
	backlog := foregroundCompactionDue(stats.Storage, o.options.ForegroundCompactBytes)
	if pressure != "" && !backlog {
		o.recordDeferral(pressure)
		return
	}
	if o.sortShardMode(machine, backlog) {
		completed[machine] = checkpoint
	}
}

func (s historySweep) waitingUntilVisit(now time.Time, generation string, target *cluster.ShardTarget) bool {
	return now.Before(s.next) && s.generation == generation && proto.Equal(s.target, target)
}

func (s historySweep) delay(idle time.Duration, stats mvcc.MaintenanceStats, err error) time.Duration {
	switch {
	case s.deferred || err != nil && !errors.Is(err, context.DeadlineExceeded):
		return min(idle, maintenanceRetryInterval)
	case s.started && !s.complete || s.terminal.certified != 0 && !s.terminal.complete:
		return min(idle, maintenanceBacklogInterval)
	case stats.Mutations != s.mutations:
		// A fresh floor starts at the beginning and subsumes any review.
		// A counter reset must not wrap into a large apparent backlog.
		if stats.Mutations > s.mutations && stats.Mutations-s.mutations >= maintenanceMutationThreshold {
			return min(idle, maintenanceBacklogInterval)
		}
		return min(idle, maintenanceRetryInterval)
	case s.review:
		return min(idle, maintenanceBacklogInterval)
	case s.terminal.waiting || s.terminal.newer || err != nil:
		return min(idle, maintenanceRetryInterval)
	default:
		return idle
	}
}

type maintenanceSlice struct {
	debt    func() mvcc.PersistenceDebt
	started time.Time
	pages   int
}

// Each lane has its own page and elapsed-time budget. Check the deadline
// before starting another page, never abandon an acknowledged cursor.
func (s *maintenanceSlice) admit(ctx context.Context, o *Operations) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if s.pages == 0 {
		s.started = time.Now()
	} else {
		if s.debt != nil && s.debt().YieldMaintenance() {
			o.recordDeferral("persistence_debt")
			return false, nil
		}
		limit := maintenanceIdlePages
		var pace time.Duration
		if o.resourceBusy.Load() {
			limit, pace = maintenancePressurePages, max(defaultForegroundMaintenancePace, o.options.ForegroundPace)
		} else if o.foregroundActive() {
			limit, pace = maintenanceForegroundPages, o.options.ForegroundPace
		}
		if s.pages >= limit || time.Since(s.started)+pace >= maintenanceSliceDuration {
			return false, nil
		}
		if err := o.pace(ctx, pace); err != nil {
			return false, err
		}
	}
	s.pages++
	return true, nil
}

// Obsolete Puts and tombstones are disjoint subsets of non-live DATA.
// Check that accounting before adding the counters. For coherent stats
// and a positive threshold the old half-dead-byte test was redundant.
func foregroundCompactionDue(s tarp.Stats, threshold uint64) bool {
	if s.LiveRecordBytes > s.SelectedDataBytes {
		return false
	}
	nonLive := s.SelectedDataBytes - s.LiveRecordBytes
	if s.ObsoletePutBytes > nonLive || s.TombstoneBytes > nonLive-s.ObsoletePutBytes {
		return false
	}
	return s.ObsoletePutBytes+s.TombstoneBytes >= threshold
}

func (o *Operations) pruneShard(replica *raftReplica, stats mvcc.MaintenanceStats, sweep historySweep) (historySweep, error) {
	machine := replica.shardState
	target := machine.Target()
	if sweep.generation != stats.Generation || !proto.Equal(sweep.target, target) {
		sweep = historySweep{generation: stats.Generation, target: target}
	}
	sweep.deferred = false
	pressure := func() string {
		// A lagging unrelated group must not indefinitely block this
		// leader. Its own Raft health, Store suspension and disk reserve
		// remain hard gates even during a short backlog round.
		reason := o.hardOperationalPressure([]*raftReplica{replica})
		if reason == "" {
			reason = o.spacePressure(0)
		}
		if reason != "" {
			sweep.deferred = true
		}
		return reason
	}
	if reason := pressure(); reason != "" {
		o.recordDeferral(reason)
		return sweep, nil
	}
	var terminalErr error
	if o.node.cfg.ReclaimTransactions {
		terminalCtx, terminalCancel := context.WithTimeout(o.node.ctx, historyWorkPeriod/2)
		terminalErr = o.pruneTerminal(terminalCtx, replica, target, &sweep.terminal, pressure)
		terminalCancel()
	}
	ctx, cancel := context.WithTimeout(o.node.ctx, historyWorkPeriod)
	defer cancel()
	if stats.Mutations == 0 {
		return sweep, terminalErr
	}
	sealed := machine.PhaseFloor()
	if sweep.complete && sweep.mutations == stats.Mutations {
		if sweep.heldFloor != 0 {
			curHold, err := o.node.refreshBackupHold(ctx)
			if err != nil {
				return sweep, err
			}
			if curHold != sweep.heldFloor {
				sweep.started = false
				sweep.heldFloor = 0
			}
		}
		if sweep.started {
			if !sweep.review && min(sealed, stats.ReadFloor) <= sweep.sealed {
				return sweep, terminalErr
			}
			// Reverse history order visits a tombstone before removing
			// its predecessors. Revisit at the same read floor after the
			// deletion commits, or when a later phase seal makes it safe.
			sweep.complete, sweep.review, sweep.sealed = false, false, sealed
		}
	}
	if !sweep.started || sweep.complete {
		allocatedTs, err := o.node.allocate(context.WithValue(ctx, maintenanceTimestamp{}, true))
		if err != nil {
			return sweep, err
		}
		holdTs, err := o.node.refreshBackupHold(ctx)
		if err != nil {
			return sweep, err
		}
		ts := allocatedTs
		var heldFloor uint64
		if holdTs > 0 && ts > holdTs {
			ts = holdTs
			heldFloor = holdTs
		}
		if ts > stats.ReadFloor {
			command, err := mvcc.ReadFloorCommand(target, ts)
			if err != nil {
				return sweep, err
			}
			result, err := replica.raft.Propose(ctx, command)
			if err != nil {
				return sweep, err
			}
			if err := mvcc.CheckOutcome(result); err != nil {
				return sweep, err
			}
		} else if stats.ReadFloor == 0 {
			sweep.started, sweep.complete, sweep.mutations, sweep.heldFloor, sweep.before = true, true, stats.Mutations, heldFloor, nil
			return sweep, terminalErr
		}
		sweep.started, sweep.complete, sweep.mutations, sweep.heldFloor, sweep.before = true, false, stats.Mutations, heldFloor, nil
		sweep.sealed, sweep.review = sealed, false
	}
	slice := maintenanceSlice{debt: machine.PersistenceDebt}
	for {
		if reason := pressure(); reason != "" {
			o.recordDeferral(reason)
			return sweep, nil
		}
		if ok, err := slice.admit(ctx, o); !ok {
			return sweep, errors.Join(terminalErr, err)
		}
		page, err := machine.PlanHistory(ctx, sweep.before)
		if err != nil {
			return sweep, err
		}
		if len(page.Command) != 0 {
			result, err := replica.raft.Propose(ctx, page.Command)
			if err != nil {
				return sweep, err
			}
			reclaimed, err := mvcc.PrunedHistoryBytes(result)
			if err != nil {
				return sweep, err
			}
			o.mu.Lock()
			o.historyReclaimed += reclaimed
			o.mu.Unlock()
			if reclaimed != 0 && sweep.sealed != 0 {
				sweep.review = true
			}
		}
		sweep.before = page.Before
		if page.Before == nil {
			sweep.complete = true
			return sweep, terminalErr
		}
	}
}

func (o *Operations) hardOperationalPressure(replicas []*raftReplica) string {
	if o.options.Suspended != nil && o.options.Suspended() {
		return "suspended"
	}
	for _, current := range replicas {
		if current.raft == nil {
			continue
		}
		health := current.raft.OperationalState()
		if health.Leader == 0 || current.raft.Err() != nil ||
			health.MaxReplicaLag > maxMaintenanceApplyLag || health.SnapshotInProgress ||
			(health.Committed > health.Applied && health.Committed-health.Applied > maxMaintenanceApplyLag) {
			return "replication"
		}
	}
	return ""
}

func (o *Operations) operationalPressure(replicas []*raftReplica) string {
	if o.options.Suspended != nil && o.options.Suspended() {
		return "suspended"
	}
	if o.foregroundActive() {
		return "foreground"
	}
	return o.hardOperationalPressure(replicas)
}

func (o *Operations) paceForeground(ctx context.Context, delay time.Duration) error {
	if o == nil || delay <= 0 || !o.foregroundActive() {
		return ctx.Err()
	}
	return o.pace(ctx, delay)
}

func (o *Operations) pace(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return ctx.Err()
	}
	o.foregroundPaces.Add(1)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (o *Operations) paceBackgroundIO(ctx context.Context) error {
	if o == nil {
		return ctx.Err()
	}
	return o.paceForeground(ctx, o.options.SnapshotChunkPace)
}

type pacedStream struct {
	ctx  context.Context
	ops  *Operations
	dst  io.Writer
	src  io.Reader
	seen uint64
	next uint64
}

func (o *Operations) paceWriter(ctx context.Context, dst io.Writer) io.Writer {
	if o == nil || dst == nil {
		return dst
	}
	return &pacedStream{ctx: ctx, ops: o, dst: dst, next: snapshotPaceBytes}
}

func (o *Operations) paceReader(ctx context.Context, src io.Reader) io.Reader {
	if o == nil || src == nil {
		return src
	}
	return &pacedStream{ctx: ctx, ops: o, src: src, next: snapshotPaceBytes}
}

func (p *pacedStream) Write(buf []byte) (int, error) {
	if p.seen >= p.next {
		if err := p.ops.paceBackgroundIO(p.ctx); err != nil {
			return 0, err
		}
		p.next = p.seen + snapshotPaceBytes
	}
	n, err := p.dst.Write(buf)
	p.seen += uint64(max(0, n))
	return n, err
}

func (p *pacedStream) Read(buf []byte) (int, error) {
	if p.seen >= p.next {
		if err := p.ops.paceBackgroundIO(p.ctx); err != nil {
			return 0, err
		}
		p.next = p.seen + snapshotPaceBytes
	}
	n, err := p.src.Read(buf)
	p.seen += uint64(max(0, n))
	return n, err
}

func (o *Operations) spacePressure(liveBytes uint64) string {
	free, err := filesystemFree(o.node.cfg.DataDir)
	if err != nil {
		return "disk_unavailable"
	}
	if free < o.options.MinFreeBytes || liveBytes > (free-o.options.MinFreeBytes)/2 {
		return "disk_space"
	}
	return ""
}

func (o *Operations) registerMaintenance(cancel context.CancelFunc) func() {
	o.cancelMu.Lock()
	o.cancel = cancel
	o.cancelMu.Unlock()
	return func() {
		cancel()
		o.cancelMu.Lock()
		o.cancel = nil
		o.cancelMu.Unlock()
	}
}

func (o *Operations) sortShard(machine *mvcc.Machine) bool {
	return o.sortShardMode(machine, false)
}

func (o *Operations) sortShardMode(machine *mvcc.Machine, allowForeground bool) bool {
	ctx, cancel := context.WithCancel(o.node.ctx)
	if !allowForeground {
		finish := o.registerMaintenance(cancel)
		defer finish()
	} else {
		defer cancel()
	}
	checkPressure := o.operationalPressure
	if allowForeground {
		checkPressure = o.hardOperationalPressure
	}
	if reason := checkPressure(o.node.localReplicas()); reason != "" {
		o.recordDeferral(reason)
		return false
	}
	o.sorting.Store(true)
	defer o.sorting.Store(false)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(maintenanceCheckPeriod)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				reason := checkPressure(o.node.localReplicas())
				if reason == "" {
					reason = o.spacePressure(0)
				}
				if reason != "" {
					o.recordDeferral(reason)
					cancel()
					return
				}
			}
		}
	}()
	start := time.Now()
	result, err := machine.CompactKeyOrder(ctx)
	elapsed := time.Since(start)
	cancel()
	<-done
	outcome := "completed"
	switch {
	case errors.Is(err, context.Canceled):
		outcome = "canceled"
	case errors.Is(err, tarp.ErrBusy):
		outcome = "busy"
	case err != nil:
		outcome = "failed"
	}
	o.recordSort(outcome, elapsed, result)
	return err == nil
}

func filesystemFree(path string) (uint64, error) {
	var disk syscall.Statfs_t
	if err := syscall.Statfs(path, &disk); err != nil {
		return 0, err
	}
	return uint64(disk.Bavail) * uint64(disk.Bsize), nil
}

type resourceSample struct {
	timestamp time.Time
	cpuIdle   float64
	cpuTotal  float64
	read      uint64
	written   uint64
	hasDisk   bool
}

func takeResourceSample() resourceSample {
	sample := resourceSample{timestamp: time.Now()}
	cpu := []metrics.Sample{{Name: "/cpu/classes/idle:cpu-seconds"}, {Name: "/cpu/classes/total:cpu-seconds"}}
	metrics.Read(cpu)
	if cpu[0].Value.Kind() == metrics.KindFloat64 && cpu[1].Value.Kind() == metrics.KindFloat64 {
		sample.cpuIdle = cpu[0].Value.Float64()
		sample.cpuTotal = cpu[1].Value.Float64()
	}
	sample.read, sample.written, sample.hasDisk = processDiskIO()
	return sample
}

func resourcePressure(before, after resourceSample) string {
	if total := after.cpuTotal - before.cpuTotal; total > 0 &&
		1-(after.cpuIdle-before.cpuIdle)/total > maxIdleCPUUtilization {
		return "cpu"
	}
	if seconds := after.timestamp.Sub(before.timestamp).Seconds(); seconds > 0 && before.hasDisk && after.hasDisk &&
		after.read >= before.read && after.written >= before.written &&
		float64(after.read-before.read+after.written-before.written)/seconds > maxIdleDiskBytesPerSecond {
		return "disk_io"
	}
	return ""
}

func processDiskIO() (read, written uint64, present bool) {
	raw, err := os.ReadFile("/proc/self/io")
	if err != nil {
		return 0, 0, false
	}
	var hasRead, hasWritten bool
	for line := range strings.SplitSeq(string(raw), "\n") {
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		switch key {
		case "read_bytes":
			read, err = strconv.ParseUint(strings.TrimSpace(value), 10, 64)
			hasRead = err == nil
		case "write_bytes":
			written, err = strconv.ParseUint(strings.TrimSpace(value), 10, 64)
			hasWritten = err == nil
		}
	}
	return read, written, hasRead && hasWritten
}
