package mvcc

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/anaregdesign/tarp"
)

const (
	maxPendingBytes     = 32 << 20
	maxPendingBatches   = 64
	maxPendingEntries   = tarp.MaxWriteBatchEntries
	targetPersistFrames = 16
	targetPersistBytes  = 256 << 10
	maxPersistAge       = 6 * time.Millisecond
)

// A frame is immutable after publication. The Raft log, not this queue,
// is the recovery authority. Keep the frame until DB.Apply has succeeded.
type stateFrame struct {
	queued     time.Time
	index      frameIndex
	ops        []stagedOp
	state      []byte
	begin, end uint64
	size       int
}

func (f stateFrame) addTo(batch *tarp.WriteBatch) {
	for _, op := range f.ops {
		if op.delete {
			batch.Delete(op.key)
		} else {
			batch.Put(op.key, op.value)
		}
	}
}

func (f stateFrame) fits(plan *tarp.WriteBatchSizer) bool {
	next := *plan
	for _, op := range f.ops {
		if err := next.Add(uint64(len(op.key)), uint64(len(op.value))); err != nil {
			return false
		}
	}
	withProgress := next
	if withProgress.Add(uint64(len(stateKey)), uint64(len(f.state))) != nil {
		return false
	}
	*plan = next
	return true
}

// The worker never acquires Machine.mu or Machine.readMu. A snapshot or a
// generation barrier may wait for a drain while holding either of those locks.
type persistence struct {
	mu      sync.Mutex
	changed *sync.Cond
	queue   []stateFrame
	bytes   int
	entries int
	wake    chan struct{}
	waiters int
	failed  error
	write   func(*tarp.DB, *tarp.WriteBatch) error
}

// PersistenceDebt includes the batch currently being written. Age starts
// at first enqueue and ends only on retirement after successful publication.
type PersistenceDebt struct {
	Bytes, Frames, Entries int
	Lag                    uint64
	Oldest                 time.Duration
	Failed                 bool
}

// PersistencePressure is the set of foreground admission limits reached by
// one observation. Several limits can be reached during one stalled write.
type PersistencePressure uint8

const (
	PressureFailed PersistencePressure = 1 << iota
	PressureFrames
	PressureBytes
	PressureEntries
	PressureOldest
	PressureLimit // exclusive upper bound on the set mask
)

func (m *Machine) PersistenceDebt() PersistenceDebt {
	m.readMu.Lock()
	defer m.readMu.Unlock()
	p := m.persist
	if p == nil {
		return PersistenceDebt{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	d := PersistenceDebt{Bytes: p.bytes, Frames: len(p.queue), Entries: p.entries, Failed: p.failed != nil}
	if d.Frames != 0 {
		d.Oldest = time.Since(p.queue[0].queued)
		d.Lag = p.queue[d.Frames-1].end - p.queue[0].begin + 1
	}
	return d
}

// YieldMaintenance reserves I/O for draining the shard before admission
// is throttled. Every eligible cursor still gets its first page.
func (d PersistenceDebt) YieldMaintenance() bool {
	return d.Failed || d.Frames >= maxPendingBatches/2 || d.Bytes >= maxPendingBytes/2 ||
		d.Entries >= (maxPendingEntries+1)/2 || d.Oldest >= 25*time.Millisecond
}

// Foreground proposals yield before apply runs out of space. Already
// committed entries, rollbacks and resolutions must still be able to drain.
func (d PersistenceDebt) Pressured() bool {
	return d.Pressure() != 0
}

func (d PersistenceDebt) Pressure() PersistencePressure {
	var reasons PersistencePressure
	if d.Failed {
		reasons |= PressureFailed
	}
	if d.Frames >= maxPendingBatches*3/4 {
		reasons |= PressureFrames
	}
	if d.Bytes >= maxPendingBytes*3/4 {
		reasons |= PressureBytes
	}
	if d.Entries >= maxPendingEntries*3/4 {
		reasons |= PressureEntries
	}
	if d.Oldest >= 250*time.Millisecond {
		reasons |= PressureOldest
	}
	return reasons
}

// EnablePersistence must run before handing a machine to consensus. Only a
// replica with a durable journal and a FlushApplied fence can opt into this.
func (m *Machine) EnablePersistence() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.readMu.Lock()
	defer m.readMu.Unlock()
	if m.persist == nil {
		p := &persistence{write: m.dbMetrics.Apply}
		p.changed = sync.NewCond(&p.mu)
		m.persist = p
	}
}

// FlushApplied fences membership, checkpoint capture and shutdown. All
// admitted frames have been flushed on success, including no-op entries.
func (m *Machine) FlushApplied(index uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return tarp.ErrClosed
	}
	if m.state.applied < index {
		return fmt.Errorf("flush index %d beyond applied %d", index, m.state.applied)
	}
	return m.persist.wait()
}

func (p *persistence) wait() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for len(p.queue) > 0 && p.failed == nil {
		p.waitForProgress()
	}
	return p.failed
}

// waitThrough fences only the prefix a current Scan observed after its
// quorum barrier. Producers may keep appending while the caller waits.
// Never hold either Machine lock here.
func (p *persistence) waitThrough(ctx context.Context, through uint64) error {
	if p == nil {
		return ctx.Err()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	var stop func() bool
	for p.failed == nil && len(p.queue) != 0 && p.queue[0].begin <= through {
		if err := ctx.Err(); err != nil {
			return err
		}
		if stop == nil {
			// Take the same mutex as Wait to avoid missing a cancellation
			// between the context check and parking the waiter.
			stop = context.AfterFunc(ctx, func() {
				p.mu.Lock()
				p.changed.Broadcast()
				p.mu.Unlock()
			})
			defer stop()
		}
		p.waitForProgress()
	}
	if p.failed != nil {
		return p.failed
	}
	return ctx.Err()
}

func (p *persistence) status() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.failed
}

// Call with either Machine lock. Holding the queue lock through Snapshot
// prevents a worker from retiring a frame before the base is pinned. If a
// write has reached Tarp but isn't retired yet, its absolute puts/deletes in
// the overlay are identical to those in the pinned base.
func (m *Machine) appliedView() (*batchOverlayView, error) {
	p := m.persist
	if p != nil {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.failed != nil {
			return nil, p.failed
		}
	}
	s, err := m.db.Snapshot()
	if err != nil {
		return nil, err
	}
	v := newBatchOverlayView(s)
	if p != nil {
		v.pending = make([]frameIndex, len(p.queue))
		for i := range p.queue {
			v.pending[i] = p.queue[i].index
		}
	}
	return v, nil
}

// Snapshot-only operations (range iterators, history, transfer, recovery)
// must agree with the metadata they captured under the Machine lock.
func (m *Machine) persistedSnapshot() (*tarp.Snapshot, error) {
	if err := m.persist.wait(); err != nil {
		return nil, err
	}
	return m.db.Snapshot()
}

// writeBarrier runs only with the queue fenced and both machine locks held.
// An uncertain synchronous fallback must stop service just like a worker error.
func (m *Machine) writeBarrier(batch *tarp.WriteBatch, index uint64) error {
	write := m.dbMetrics.Apply
	p := m.persist
	if p != nil {
		write = p.write
	}
	if err := write(m.db, batch); err != nil {
		return p.failBarrier(fmt.Errorf("publish applied index %d: %w", index, err))
	}
	return nil
}

// Both a failed state write and an uncertain generation switch fence the
// current machine until recovery verifies the selected state and its index.
func (p *persistence) failBarrier(err error) error {
	if p == nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failed == nil {
		p.failed = err
		p.changed.Broadcast()
	}
	return p.failed
}

func (m *Machine) publishFrame(next state, ops []stagedOp, index frameIndex) error {
	f := stateFrame{index: index, ops: ops, state: next.encode(), begin: m.state.applied + 1, end: next.applied}
	// Charge the encoded key and payload, the exact-key map copy, and
	// staging/index overhead. Version entries also retain a prefix copy.
	f.size = len(f.state) + 2*len(stateKey) + 128
	for _, op := range ops {
		f.size += 2*len(op.key) + len(op.value) + 128
		if len(op.key) > 8 && op.key[0] == versionFamily {
			f.size += len(op.key) - 8 + 128
		}
	}
	p := m.persist
	entries := len(f.ops) + 1 // includes the progress record
	if p == nil || f.size > maxPendingBytes || entries > maxPendingEntries {
		if err := p.wait(); err != nil {
			return err
		}
		var batch tarp.WriteBatch
		f.addTo(&batch)
		batch.Put(stateKey, f.state)
		m.readMu.Lock()
		defer m.readMu.Unlock()
		if err := m.writeBarrier(&batch, next.applied); err != nil {
			return err
		}
		m.publishState(next)
		return nil
	}
	f.index.records[string(stateKey)] = overlayEntry{value: f.state}
	// Machine.mu admits exactly one producer. Wait without readMu so a
	// delayed sync cannot block current point reads or the release of pins.
	// Only the worker can change the queue while we reacquire locks in order.
	p.mu.Lock()
	for p.failed == nil && (len(p.queue) >= maxPendingBatches || p.bytes+f.size > maxPendingBytes || p.entries+entries > maxPendingEntries) {
		p.waitForProgress()
	}
	p.mu.Unlock()
	m.readMu.Lock()
	defer m.readMu.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failed != nil {
		return p.failed
	}
	f.queued = time.Now()
	p.queue = append(p.queue, f)
	p.bytes += f.size
	p.entries += entries
	m.publishState(next)
	if len(p.queue) == 1 {
		go p.drain(m.db)
	} else if p.ready() {
		p.interrupt()
	}
	return nil
}

// A barrier or a full queue must never wait for more arrivals. All scheduling
// state is protected by p.mu. Only the worker installs a wake channel.
func (p *persistence) waitForProgress() {
	p.waiters++
	p.interrupt()
	p.changed.Wait()
	p.waiters--
}

func (p *persistence) ready() bool {
	return p.waiters != 0 || len(p.queue) >= targetPersistFrames || p.bytes >= targetPersistBytes || p.entries >= (maxPendingEntries+3)/4
}

func (p *persistence) interrupt() {
	if p.wake != nil {
		close(p.wake)
		p.wake = nil
	}
}

func (p *persistence) collect() {
	delay := maxPersistAge - time.Since(p.queue[0].queued)
	if p.ready() || delay <= 0 {
		return
	}
	wake := make(chan struct{})
	p.wake = wake
	timer := time.NewTimer(delay)
	p.mu.Unlock()
	select {
	case <-timer.C:
	case <-wake:
		timer.Stop()
	}
	p.mu.Lock()
	p.wake = nil
}

func (p *persistence) drain(db *tarp.DB) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for len(p.queue) > 0 {
		p.collect()
		plan := db.WriteBatchSizer()
		n := 0
		for n < len(p.queue) && p.queue[n].fits(&plan) {
			n++
		}
		if n == 0 {
			p.failed = fmt.Errorf("Tarp batch limits changed at Raft index %d", p.queue[0].end)
			p.changed.Broadcast()
			return
		}
		frames := p.queue[:n:n]
		last := frames[n-1]
		p.mu.Unlock()
		var batch tarp.WriteBatch
		for _, f := range frames {
			f.addTo(&batch)
		}
		batch.Put(stateKey, last.state)
		err := p.write(db, &batch)
		p.mu.Lock()
		if err != nil {
			p.failed = fmt.Errorf("persist through Raft index %d: %w", last.end, err)
			p.changed.Broadcast()
			return
		}
		for _, f := range frames {
			p.bytes -= f.size
			p.entries -= len(f.ops) + 1
		}
		// Producers can reallocate the queue during the write. Drop the
		// retired payloads from the live backing array.
		clear(p.queue[:n])
		p.queue = p.queue[n:]
		if len(p.queue) == 0 {
			p.queue = nil
		}
		p.changed.Broadcast()
	}
}

// Project only the requested records from immutable frames before handing
// a point read or precheck its view. A deleted record shadows the durable base.
// Callers discard pending (the complete indexes) after projection.
func (v *batchOverlayView) projectRecord(key []byte) {
	for i := len(v.pending) - 1; i >= 0; i-- {
		if item, ok := v.pending[i].records[string(key)]; ok {
			v.records[string(key)] = item
			return
		}
	}
}

// Only version insertion can be asynchronous. History deletion and topology
// changes fence the queue first. Keep the latest version across all frames,
// including tombstones, for the MaxUint64 point lookup.
func (v *batchOverlayView) projectPoint(space string, key []byte, intents bool) {
	if intents {
		v.projectRecord(addressKey(intentFamily, space, key))
	}
	prefix := string(orderedKey(versionFamily, space, key))
	var best version
	for _, index := range v.pending {
		if candidate := index.latest(prefix, math.MaxUint64); candidate.timestamp >= best.timestamp {
			best = candidate
		}
	}
	if best.timestamp != 0 {
		v.versions[prefix] = []version{best}
	}
}
