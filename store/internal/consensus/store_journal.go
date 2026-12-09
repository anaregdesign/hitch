package consensus

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"github.com/anaregdesign/tarp"
)

const storeJournalName = "raft-store-wal"
const maxJournalGroup = 128
const storeJournalQueueCap = 512
const storeJournalMaxCoalesce = 24
const storeJournalCoalesceWindow = 3000 * time.Microsecond

type journalOp struct {
	key, value []byte
	remove     bool
}

type journalWrite struct {
	ops       []journalOp
	done      chan error
	batchable bool
}

// StoreJournal commits independent replica journals together. Each Raft owner
// waits for the complete durable batch before sending or applying entries.
type StoreJournal struct {
	root       string
	db         *tarp.DB
	metrics    telemetry.TarpDatabase
	queue      chan journalWrite
	urgentWake chan struct{}
	done       chan struct{}
	groupCount atomic.Int64

	mu        sync.RWMutex
	closed    bool
	groups    map[string]struct{}
	closeOnce sync.Once
	closeErr  error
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
		if shared {
			return nil, errors.New("Store has a shared Raft journal; use the same journal mode or restore into a fresh Store")
		}
		return nil, nil
	}
	path := filepath.Join(root, storeJournalName)
	opts := metrics.Options(journalOptions())
	var db *tarp.DB
	if shared {
		db, err = tarp.OpenExisting(context.Background(), path, opts)
	} else {
		if hasRaft {
			return nil, errors.New("cannot enable the shared Raft journal on an initialized Store")
		}
		db, err = tarp.Open(path, opts)
	}
	if err != nil {
		return nil, fmt.Errorf("open shared Raft journal: %w", err)
	}
	metrics.Track(db)
	if !shared {
		if err := syncDirectory(root); err != nil {
			return nil, errors.Join(err, metrics.Close(db))
		}
	}
	w := &StoreJournal{root: root, db: db, metrics: metrics, queue: make(chan journalWrite, storeJournalQueueCap),
		urgentWake: make(chan struct{}, 1), done: make(chan struct{}), groups: make(map[string]struct{})}
	go w.run()
	return w, nil
}

func journalOptions() tarp.Options { return tarp.Options{MaxRecordBytes: 8 << 20} }

func storeJournalPrefix(dir string) []byte { return []byte(filepath.Base(dir) + "\x00") }

func (w *StoreJournal) claim(dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	name := filepath.Base(abs)
	if filepath.Dir(abs) != w.root || !strings.HasPrefix(name, "raft-") || name == storeJournalName {
		return "", errors.New("replica path is not in its shared Raft journal's Store")
	}
	if err := requireNoLocalJournal(abs); err != nil {
		return "", err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return "", ErrClosed
	}
	if _, ok := w.groups[name]; ok {
		return "", errors.New("replica journal is already open")
	}
	w.groups[name] = struct{}{}
	w.groupCount.Store(int64(len(w.groups)))
	return name, nil
}

func (w *StoreJournal) release(name string) {
	w.mu.Lock()
	delete(w.groups, name)
	w.groupCount.Store(int64(len(w.groups)))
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

func (w *StoreJournal) commit(ops []journalOp) error {
	return w.commitBatchable(ops, false)
}

func (w *StoreJournal) wakeUrgent() {
	select {
	case w.urgentWake <- struct{}{}:
	default:
	}
}

func (w *StoreJournal) commitBatchable(ops []journalOp, batchable bool) error {
	request := journalWrite{ops: ops, done: make(chan error, 1), batchable: batchable}
	w.mu.RLock()
	if w.closed {
		w.mu.RUnlock()
		return ErrClosed
	}
	w.queue <- request
	if !batchable {
		w.wakeUrgent()
	}
	w.mu.RUnlock()
	return <-request.done
}

func (w *StoreJournal) Close() error {
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closed = true
		close(w.queue)
		w.mu.Unlock()
		<-w.done
		w.closeErr = w.metrics.Close(w.db)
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

func (w *StoreJournal) run() {
	defer close(w.done)
	var carry journalWrite
	var failed error
	for {
		first := carry
		carry = journalWrite{}
		if first.done == nil {
			var ok bool
			first, ok = <-w.queue
			if !ok {
				return
			}
		}
		if failed != nil {
			first.done <- failed
			continue
		}
		plan := w.db.WriteBatchSizer()
		var batch tarp.WriteBatch
		if err := addJournalOps(&plan, &batch, first.ops); err != nil {
			first.done <- err
			continue
		}
		var replies [maxJournalGroup]chan error
		replies[0] = first.done
		count := 1
		urgent := !first.batchable
	drainImmediate:
		for count < len(replies) {
			select {
			case next, ok := <-w.queue:
				if !ok {
					break drainImmediate
				}
				if addJournalOps(&plan, &batch, next.ops) != nil {
					carry = next
					break drainImmediate
				}
				replies[count] = next.done
				count++
				if !next.batchable {
					urgent = true
				}
			default:
				break drainImmediate
			}
		}
		if !urgent && w.groupCount.Load() > 0 {
			target := storeJournalMaxCoalesce
			if count < target {
				timer := time.NewTimer(storeJournalCoalesceWindow)
			coalesce:
				for count < target && count < len(replies) {
					select {
					case next, ok := <-w.queue:
						if !ok {
							break coalesce
						}
						if addJournalOps(&plan, &batch, next.ops) != nil {
							carry = next
							break coalesce
						}
						replies[count] = next.done
						count++
						if !next.batchable {
							break coalesce
						}
					case <-w.urgentWake:
						for count < len(replies) {
							select {
							case next, ok := <-w.queue:
								if !ok {
									break coalesce
								}
								if addJournalOps(&plan, &batch, next.ops) != nil {
									carry = next
									break coalesce
								}
								replies[count] = next.done
								count++
							default:
								break coalesce
							}
						}
					case <-timer.C:
						break coalesce
					}
				}
				timer.Stop()
			}
		}
		failed = w.metrics.Apply(w.db, &batch)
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
