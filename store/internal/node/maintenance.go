package node

import (
	"context"
	"errors"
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
	defaultMaintenanceInterval = 30 * time.Second
	defaultMinFreeBytes        = 64 << 20
	maintenanceIdlePeriod      = 500 * time.Millisecond
	maintenanceCheckPeriod     = 150 * time.Millisecond
	maxMaintenanceApplyLag     = 8
	maxIdleCPUUtilization      = 0.70
	maxIdleDiskBytesPerSecond  = 8 << 20
	historyWorkPeriod          = 2 * time.Second
)

type maintenanceTimestamp struct{}

type MaintenanceOptions struct {
	// Interval defaults to 30 seconds. A negative value disables history maintenance and sorting.
	Interval time.Duration
	// MinFreeBytes reserves free space before counting checkpoint requirements.
	MinFreeBytes uint64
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

	cancelMu sync.Mutex
	cancel   context.CancelFunc

	collectMu          sync.Mutex
	mu                 sync.Mutex
	rpc                map[rpcMetricKey]*durationMetric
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
	}
	if options.Interval > 0 {
		n.worker.Go(ops.runMaintenance)
	}
	return ops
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
	generation string
	target     *cluster.ShardTarget
	mutations  uint64
	before     []byte
	started    bool
	complete   bool
	terminal   terminalSweep
}

func (o *Operations) runMaintenance() {
	timer := time.NewTicker(o.options.Interval)
	defer timer.Stop()
	previous := takeResourceSample()
	completed := make(map[*mvcc.Machine]completedSort)
	history := make(map[*mvcc.Machine]historySweep)
	index := 0
	for {
		select {
		case <-o.node.ctx.Done():
			return
		case <-timer.C:
		}
		current := takeResourceSample()
		pressure := resourcePressure(previous, current)
		previous = current
		replicas := o.node.localReplicas()
		if pressure == "" {
			pressure = o.operationalPressure(replicas)
		}
		if pressure != "" {
			o.recordDeferral(pressure)
			continue
		}
		// At most one shard is compacted per tick and one is active per Store.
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
		if len(candidates) == 0 {
			continue
		}
		replica := candidates[index%len(candidates)]
		index++
		machine := replica.shardState
		stats := machine.MaintenanceStats()
		if stats.Generation == "" {
			continue
		}
		if replica.raft.IsLeader() && (stats.Mutations != 0 || o.node.cfg.ReclaimTransactions) {
			sweep, err := o.pruneShard(replica, stats, history[machine])
			history[machine] = sweep
			if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) &&
				!errors.Is(err, consensus.ErrNotLeader) && !errors.Is(err, mvcc.ErrStaleTarget) {
				log.Printf("Store %d MVCC history maintenance: %v", o.node.cfg.StoreID, err)
			}
			stats = machine.MaintenanceStats()
		}
		checkpoint := completedSort{generation: stats.Generation, commits: stats.Storage.WriteCommits}
		if completed[machine] == checkpoint {
			o.recordDeferral("up_to_date")
			continue
		}
		if reason := o.spacePressure(stats.Storage.LiveRecordBytes); reason != "" {
			o.recordDeferral(reason)
			continue
		}
		if o.sortShard(machine) {
			completed[machine] = checkpoint
		}
	}
}

func (o *Operations) pruneShard(replica *raftReplica, stats mvcc.MaintenanceStats, sweep historySweep) (historySweep, error) {
	machine := replica.shardState
	target := machine.Target()
	if sweep.generation != stats.Generation || !proto.Equal(sweep.target, target) {
		sweep = historySweep{generation: stats.Generation, target: target}
	}
	ctx, cancel := context.WithTimeout(o.node.ctx, historyWorkPeriod)
	finish := o.registerMaintenance(cancel)
	defer finish()
	pressure := func() string {
		if reason := o.operationalPressure(o.node.localReplicas()); reason != "" {
			return reason
		}
		return o.spacePressure(0)
	}
	if reason := pressure(); reason != "" {
		o.recordDeferral(reason)
		return sweep, nil
	}
	var terminalErr error
	if o.node.cfg.ReclaimTransactions {
		terminalCtx, cancel := context.WithTimeout(ctx, historyWorkPeriod/2)
		terminalErr = o.pruneTerminal(terminalCtx, replica, target, &sweep.terminal, pressure)
		cancel()
	}
	if stats.Mutations == 0 || (sweep.complete && sweep.mutations == stats.Mutations) {
		return sweep, terminalErr
	}
	if !sweep.started || sweep.complete {
		ts, err := o.node.allocate(context.WithValue(ctx, maintenanceTimestamp{}, true))
		if err != nil {
			return sweep, err
		}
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
		sweep.started, sweep.complete, sweep.mutations, sweep.before = true, false, stats.Mutations, nil
	}
	for {
		if reason := pressure(); reason != "" {
			o.recordDeferral(reason)
			return sweep, nil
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
		}
		sweep.before = page.Before
		if page.Before == nil {
			sweep.complete = true
			return sweep, terminalErr
		}
	}
}

func (o *Operations) operationalPressure(replicas []*raftReplica) string {
	if o.options.Suspended != nil && o.options.Suspended() {
		return "suspended"
	}
	if o.inflight.Load() != 0 || time.Since(o.started)-time.Duration(o.activity.Load()) < maintenanceIdlePeriod {
		return "foreground"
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
	ctx, cancel := context.WithCancel(o.node.ctx)
	finish := o.registerMaintenance(cancel)
	defer finish()
	if reason := o.operationalPressure(o.node.localReplicas()); reason != "" {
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
				reason := o.operationalPressure(o.node.localReplicas())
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
