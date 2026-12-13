package consensus

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"github.com/anaregdesign/tarp"
)

const (
	storeJournalName              = "raft-store-wal"
	stripeManifest                = "STRIPES"
	maxJournalGroup               = 128
	maxStoreJournalStripes        = 8
	storeJournalQueueCap          = 512
	storeJournalMaxCoalesce       = 24
	storeJournalDefaultSync       = 500 * time.Microsecond
	storeJournalMinCoalesceWindow = 250 * time.Microsecond
	storeJournalMaxCoalesceWindow = 2500 * time.Microsecond
	storeJournalMinStreamGap      = 4 * time.Millisecond
	storeJournalMaxStreamGap      = 15 * time.Millisecond
	storeJournalStreamHorizon     = 25 * time.Millisecond
)

type journalOp struct {
	key, value []byte
	remove     bool
}

type journalWrite struct {
	ops        []journalOp
	done       chan error
	batchable  bool
	enqueuedAt time.Time
}

type journalGroupClaim struct {
	stripe int
	slot   int
}

type storeJournalStripe struct {
	owner        *StoreJournal
	db           *tarp.DB
	metrics      telemetry.TarpDatabase
	queue        chan journalWrite
	urgentWake   chan struct{}
	done         chan struct{}
	groupCount   atomic.Int64
	emaSyncNs    atomic.Int64
	slotUsed     [maxJournalGroup]bool
	slotActiveAt [maxJournalGroup]atomic.Int64
	slotGapNs    [maxJournalGroup]atomic.Int64
}

// StoreJournal commits independent replica journals together. Each Raft owner
// waits for the complete durable batch before sending or applying entries.
type StoreJournal struct {
	root     string
	stripes  []*storeJournalStripe
	metrics  telemetry.TarpDatabase
	observer atomic.Pointer[StoreWALObserver]

	mu        sync.RWMutex
	closed    bool
	groups    map[string]journalGroupClaim
	closeOnce sync.Once
	closeErr  error
}

// SetObserver installs a bounded-label Prometheus batch observer on w.
func (w *StoreJournal) SetObserver(obs StoreWALObserver) {
	if w == nil {
		return
	}
	if obs == nil {
		w.observer.Store(nil)
		return
	}
	w.observer.Store(&obs)
}

// ResolveStoreJournalMode inspects dir to select shared vs per-replica journal
// mode. When autoDetect is true, fresh Stores and Stores that already contain
// raft-store-wal return preferred (or true for existing raft-store-wal), while
// pre-existing Stores with dedicated raft-* directories return false so
// rolling upgrades reopen without migration errors.
func ResolveStoreJournalMode(dir string, preferred, autoDetect bool) (bool, error) {
	if !autoDetect {
		return preferred, nil
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return false, err
	}
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return preferred, nil
	}
	if err != nil {
		return false, err
	}
	var shared, hasRaft bool
	for _, entry := range entries {
		if entry.Name() == storeJournalName {
			if !entry.IsDir() {
				return false, errors.New("Store journal path is not a directory")
			}
			shared = true
		} else if strings.HasPrefix(entry.Name(), "raft-") {
			hasRaft = true
		}
	}
	if shared {
		return true, nil
	}
	if hasRaft {
		return false, nil
	}
	return preferred, nil
}

func OpenStoreJournal(dir string, enabled bool, metrics telemetry.TarpDatabase) (*StoreJournal, error) {
	return OpenStoreJournalStriped(dir, enabled, 0, metrics)
}

func stripeIndex(stripeCount int, groupName string) int {
	if stripeCount <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(groupName))
	return int(h.Sum32() % uint32(stripeCount))
}

// Only multi-writer layouts have a STRIPES file. Inferring the width from
// surviving directories can silently remap every group after a lost stripe.
func detectExistingStripes(sharedPath string) (int, error) {
	entries, err := os.ReadDir(sharedPath)
	if err != nil {
		return 0, err
	}
	hasManifest := false
	stripeDirs := 0
	for _, entry := range entries {
		switch {
		case entry.Name() == stripeManifest:
			if !entry.Type().IsRegular() {
				return 0, errors.New("invalid Store journal stripe manifest")
			}
			hasManifest = true
		case strings.HasPrefix(entry.Name(), "stripe-"):
			expected := fmt.Sprintf("stripe-%d", stripeDirs)
			if !entry.IsDir() || entry.Name() != expected {
				return 0, errors.New("noncanonical or incomplete Store journal stripe layout")
			}
			stripeDirs++
		}
	}
	if !hasManifest && stripeDirs == 0 {
		return 1, nil
	}
	if !hasManifest || stripeDirs < 2 || stripeDirs > maxStoreJournalStripes || len(entries) != stripeDirs+1 {
		return 0, errors.New("incomplete or mixed Store journal stripe layout")
	}
	file, err := os.Open(filepath.Join(sharedPath, stripeManifest))
	if err != nil {
		return 0, err
	}
	defer file.Close()
	if err := checkStripeManifest(file, stripeDirs); err != nil {
		return 0, err
	}
	return stripeDirs, nil
}

func checkStripeManifest(r io.Reader, stripeDirs int) error {
	want := strconv.Itoa(stripeDirs) + "\n"
	// One extra byte detects trailing data even for a very large corrupt file.
	body, err := io.ReadAll(io.LimitReader(r, int64(len(want)+1)))
	if err != nil {
		return err
	}
	if string(body) != want {
		return errors.New("Store journal stripe count disagrees with its manifest")
	}
	return nil
}

// Publish the fixed width before opening any writer to replica traffic.
// An interrupted creation is rejected on reopen, never reinterpreted.
func writeStripeManifest(dir string, count int) error {
	file, err := os.OpenFile(filepath.Join(dir, stripeManifest), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(file, count)
	if err == nil {
		err = file.Sync()
	}
	return errors.Join(err, file.Close())
}

func resolveSharedJournalDBPath(sharedPath, groupName string) (string, error) {
	detected, err := detectExistingStripes(sharedPath)
	if err != nil {
		return "", err
	}
	if detected == 1 {
		return sharedPath, nil
	}
	return filepath.Join(sharedPath, fmt.Sprintf("stripe-%d", stripeIndex(detected, groupName))), nil
}

func OpenStoreJournalStriped(dir string, enabled bool, stripes int, metrics telemetry.TarpDatabase) (*StoreJournal, error) {
	if stripes < 0 || stripes > maxStoreJournalStripes {
		return nil, fmt.Errorf("Store journal stripe count %d is outside 0..%d", stripes, maxStoreJournalStripes)
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	var shared, hasRaft bool
	for _, entry := range entries {
		if entry.Name() == storeJournalName {
			if !entry.IsDir() {
				return nil, errors.New("Store journal path is not a directory")
			}
			shared = true
		} else if strings.HasPrefix(entry.Name(), "raft-") {
			hasRaft = true
		}
	}
	if !enabled {
		if stripes > 1 {
			return nil, errors.New("multiple stripes require a shared Store journal")
		}
		if shared {
			return nil, errors.New("Store has a shared Raft journal; use the same journal mode or restore into a fresh Store")
		}
		return nil, nil
	}
	path := filepath.Join(root, storeJournalName)
	opts := metrics.Options(journalOptions())
	stripeCount := stripes
	if shared {
		existingCount, err := detectExistingStripes(path)
		if err != nil {
			return nil, err
		}
		if stripeCount == 0 {
			stripeCount = existingCount
		} else if stripeCount != existingCount {
			return nil, fmt.Errorf("Store shared Raft journal has %d stripe(s), cannot open with %d", existingCount, stripeCount)
		}
	} else {
		if hasRaft {
			return nil, errors.New("cannot enable the shared Raft journal on an initialized Store")
		}
		if stripeCount == 0 {
			stripeCount = 1
		}
		if stripeCount > 1 {
			if err := os.Mkdir(path, 0o700); err != nil {
				return nil, err
			}
		}
	}
	w := &StoreJournal{
		root:    root,
		stripes: make([]*storeJournalStripe, 0, stripeCount),
		metrics: metrics,
		groups:  make(map[string]journalGroupClaim),
	}
	closeOpened := func(openErr error) (*StoreJournal, error) {
		for _, s := range w.stripes {
			openErr = errors.Join(openErr, metrics.Close(s.db))
		}
		return nil, openErr
	}
	for i := range stripeCount {
		stripePath := path
		if stripeCount > 1 {
			stripePath = filepath.Join(path, fmt.Sprintf("stripe-%d", i))
		}
		var db *tarp.DB
		if shared {
			db, err = tarp.OpenExisting(context.Background(), stripePath, opts)
		} else {
			db, err = tarp.Open(stripePath, opts)
		}
		if err != nil {
			return closeOpened(fmt.Errorf("open shared Raft journal: %w", err))
		}
		metrics.Track(db)
		stripe := &storeJournalStripe{
			owner:      w,
			db:         db,
			metrics:    metrics,
			queue:      make(chan journalWrite, storeJournalQueueCap),
			urgentWake: make(chan struct{}, 1),
			done:       make(chan struct{}),
		}
		stripe.emaSyncNs.Store(int64(storeJournalDefaultSync))
		w.stripes = append(w.stripes, stripe)
	}
	if !shared {
		if stripeCount > 1 {
			if err := writeStripeManifest(path, stripeCount); err != nil {
				return closeOpened(err)
			}
			if err := syncDirectory(path); err != nil {
				return closeOpened(err)
			}
		}
		if err := syncDirectory(root); err != nil {
			return closeOpened(err)
		}
	}
	for _, s := range w.stripes {
		go s.run()
	}
	return w, nil
}

func journalOptions() tarp.Options { return tarp.Options{MaxRecordBytes: 8 << 20} }

func storeJournalPrefix(dir string) []byte { return []byte(filepath.Base(dir) + "\x00") }

func (w *StoreJournal) claim(dir string) (string, *storeJournalStripe, int, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", nil, -1, err
	}
	name := filepath.Base(abs)
	if filepath.Dir(abs) != w.root || !strings.HasPrefix(name, "raft-") || name == storeJournalName {
		return "", nil, -1, errors.New("replica path is not in its shared Raft journal's Store")
	}
	if err := requireNoLocalJournal(abs); err != nil {
		return "", nil, -1, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return "", nil, -1, ErrClosed
	}
	if _, ok := w.groups[name]; ok {
		return "", nil, -1, errors.New("replica journal is already open")
	}
	sIdx := stripeIndex(len(w.stripes), name)
	stripe := w.stripes[sIdx]
	slot := -1
	for i := range stripe.slotUsed {
		if !stripe.slotUsed[i] {
			stripe.slotUsed[i] = true
			stripe.slotActiveAt[i].Store(0)
			stripe.slotGapNs[i].Store(0)
			slot = i
			break
		}
	}
	// The activity sample is bounded independently of the number of replicas.
	// Additional groups share the writer with an unsampled slot (-1).
	w.groups[name] = journalGroupClaim{stripe: sIdx, slot: slot}
	stripe.groupCount.Add(1)
	return name, stripe, slot, nil
}

func (w *StoreJournal) release(name string) {
	w.mu.Lock()
	if claim, ok := w.groups[name]; ok {
		delete(w.groups, name)
		stripe := w.stripes[claim.stripe]
		if claim.slot >= 0 && claim.slot < len(stripe.slotUsed) {
			stripe.slotUsed[claim.slot] = false
			stripe.slotActiveAt[claim.slot].Store(0)
			stripe.slotGapNs[claim.slot].Store(0)
		}
		stripe.groupCount.Add(-1)
	}
	w.mu.Unlock()
}

func requireNoLocalJournal(dir string) error {
	_, err := os.Lstat(filepath.Join(dir, "log"))
	if err == nil {
		return errors.New("replica has both shared and dedicated journal paths")
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (s *storeJournalStripe) wakeUrgent() {
	select {
	case s.urgentWake <- struct{}{}:
	default:
	}
}

func (w *StoreJournal) commitStripe(s *storeJournalStripe, slot int, ops []journalOp, batchable bool) error {
	now := time.Now()
	var enqueuedAt time.Time
	if w.observer.Load() != nil {
		enqueuedAt = now
	}
	if batchable && slot >= 0 && slot < len(s.slotActiveAt) {
		nowNano := now.UnixNano()
		prevNano := s.slotActiveAt[slot].Swap(nowNano)
		if prevNano > 0 && nowNano > prevNano {
			s.slotGapNs[slot].Store(nowNano - prevNano)
		}
	}
	request := journalWrite{ops: ops, done: make(chan error, 1), batchable: batchable, enqueuedAt: enqueuedAt}
	w.mu.RLock()
	if w.closed {
		w.mu.RUnlock()
		return ErrClosed
	}
	// The coalescer selects on queue and stops on an urgent request. A
	// separate wake can outlive this batch. Reserve it for read barriers.
	s.queue <- request
	w.mu.RUnlock()
	return <-request.done
}

func (w *StoreJournal) Close() error {
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closed = true
		for _, s := range w.stripes {
			close(s.queue)
		}
		w.mu.Unlock()
		for _, s := range w.stripes {
			<-s.done
			w.closeErr = errors.Join(w.closeErr, w.metrics.Close(s.db))
		}
	})
	return w.closeErr
}

func addJournalOps(plan *tarp.WriteBatchSizer, batch *tarp.WriteBatch, ops []journalOp) error {
	next := *plan
	for _, op := range ops {
		if err := next.Add(uint64(len(op.key)), uint64(len(op.value))); err != nil {
			return err
		}
	}
	*plan = next
	for _, op := range ops {
		if op.remove {
			batch.Delete(op.key)
		} else {
			batch.Put(op.key, op.value)
		}
	}
	return nil
}

func (s *storeJournalStripe) coalesceParams() (window, streamGap time.Duration) {
	ema := time.Duration(s.emaSyncNs.Load())
	if ema <= 0 {
		ema = storeJournalDefaultSync
	}
	window = min(storeJournalMaxCoalesceWindow, max(storeJournalMinCoalesceWindow, ema))
	streamGap = min(storeJournalMaxStreamGap, max(storeJournalMinStreamGap, 6*ema))
	return window, streamGap
}

func (s *storeJournalStripe) coalesceTarget(groups int, nowNano int64, streamGap time.Duration) int {
	limit := min(groups, storeJournalMaxCoalesce)
	if limit <= 1 {
		return 1
	}
	cutoff := nowNano - int64(storeJournalStreamHorizon)
	maxGap := int64(streamGap)
	active := 0
	for i := range s.slotActiveAt {
		ts := s.slotActiveAt[i].Load()
		gap := s.slotGapNs[i].Load()
		if ts != 0 && ts >= cutoff && gap > 0 && gap <= maxGap {
			active++
			if active >= limit {
				return limit
			}
		}
	}
	return max(1, active)
}

func (s *storeJournalStripe) run() {
	defer close(s.done)
	var carry journalWrite
	var failed error
	for {
		first := carry
		carry = journalWrite{}
		if first.done == nil {
			var ok bool
			first, ok = <-s.queue
			if !ok {
				return
			}
		}
		if failed != nil {
			first.done <- failed
			continue
		}
		plan := s.db.WriteBatchSizer()
		var batch tarp.WriteBatch
		if err := addJournalOps(&plan, &batch, first.ops); err != nil {
			first.done <- err
			continue
		}
		var (
			replies    [maxJournalGroup]chan error
			enqueuedAt [maxJournalGroup]time.Time
			admittedAt [maxJournalGroup]time.Time
			batchable  [maxJournalGroup]bool
		)
		obsPtr := s.owner.observer.Load()
		track := obsPtr != nil && *obsPtr != nil
		replies[0] = first.done
		if track {
			enqueuedAt[0] = first.enqueuedAt
			admittedAt[0] = time.Now()
			batchable[0] = first.batchable
		}
		count := 1
		urgent := !first.batchable
		// One path admits both immediately available writes and timer arrivals.
		// A request that does not fit must head the next batch. Once carried,
		// never read another request from the queue in this iteration.
		admit := func(next journalWrite) bool {
			if err := addJournalOps(&plan, &batch, next.ops); err != nil {
				carry = next
				return false
			}
			replies[count] = next.done
			if track {
				enqueuedAt[count] = next.enqueuedAt
				admittedAt[count] = time.Now()
				batchable[count] = next.batchable
			}
			count++
			urgent = urgent || !next.batchable
			return true
		}
		drain := func() {
			for count < len(replies) {
				select {
				case next, ok := <-s.queue:
					if !ok || !admit(next) {
						return
					}
				default:
					return
				}
			}
		}
		drain()
		trigger := StoreWALTriggerImmediate
		if urgent {
			trigger = StoreWALTriggerUrgent
		} else if groups := s.groupCount.Load(); carry.done == nil && groups > 0 {
			window, streamGap := s.coalesceParams()
			target := s.coalesceTarget(int(groups), time.Now().UnixNano(), streamGap)
			if count >= target {
				trigger = StoreWALTriggerTarget
			} else {
				timer := time.NewTimer(window)
			coalesce:
				for count < target {
					select {
					case next, ok := <-s.queue:
						if !ok || !admit(next) {
							break coalesce
						}
						if urgent {
							trigger = StoreWALTriggerUrgent
							break coalesce
						}
						if count >= target {
							trigger = StoreWALTriggerTarget
						}
					case <-s.urgentWake:
						trigger = StoreWALTriggerUrgent
						drain()
						break coalesce
					case <-timer.C:
						trigger = StoreWALTriggerTimer
						break coalesce
					}
				}
				timer.Stop()
			}
		}
		syncStart := time.Now()
		failed = s.metrics.Apply(s.db, &batch)
		syncElapsed := max(time.Duration(0), time.Since(syncStart))
		if failed == nil {
			prev := s.emaSyncNs.Load()
			if prev <= 0 {
				s.emaSyncNs.Store(int64(syncElapsed))
			} else {
				s.emaSyncNs.Store((3*prev + int64(syncElapsed)) / 4)
			}
		}
		if track {
			samples := make([]StoreWALRequestSample, count)
			for i := 0; i < count; i++ {
				var qWait, cWait time.Duration
				if !enqueuedAt[i].IsZero() && !admittedAt[i].IsZero() {
					qWait = max(time.Duration(0), admittedAt[i].Sub(enqueuedAt[i]))
				}
				if !admittedAt[i].IsZero() {
					cWait = max(time.Duration(0), syncStart.Sub(admittedAt[i]))
				}
				samples[i] = StoreWALRequestSample{
					Batchable: batchable[i],
					Queue:     qWait,
					Coalesce:  cWait,
					Sync:      syncElapsed,
				}
			}
			(*obsPtr)(StoreWALBatchSample{
				Trigger:  trigger,
				Requests: samples,
				Sync:     syncElapsed,
				OK:       failed == nil,
			})
		}
		for _, reply := range replies[:count] {
			reply <- failed
		}
	}
}

type journalBatch struct {
	dedicated *tarp.WriteBatch
	prefix    []byte
	ops       []journalOp
}

func (j *journal) newBatch() *journalBatch {
	if j.shared != nil {
		return &journalBatch{prefix: j.prefix}
	}
	return &journalBatch{dedicated: new(tarp.WriteBatch)}
}

func (b *journalBatch) Put(key, value []byte) {
	if b.dedicated != nil {
		b.dedicated.Put(key, value)
		return
	}
	b.ops = append(b.ops, journalOp{key: prefixedKey(b.prefix, key), value: value})
}

func (b *journalBatch) Delete(key []byte) {
	if b.dedicated != nil {
		b.dedicated.Delete(key)
		return
	}
	b.ops = append(b.ops, journalOp{key: prefixedKey(b.prefix, key), remove: true})
}

func prefixedKey(prefix, key []byte) []byte {
	full := make([]byte, len(prefix)+len(key))
	copy(full, prefix)
	copy(full[len(prefix):], key)
	return full
}
