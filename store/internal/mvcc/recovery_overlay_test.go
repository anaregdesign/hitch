package mvcc

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

func TestRecoveryReadsAppliedDecisionsWithoutFlushing(t *testing.T) {
	for _, name := range []string{"commit", "rollback"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			m := openTestMachine(t, t.TempDir())
			target := m.Target()
			a, b := []byte("a"), []byte("b")
			txn := transaction(m, "default", a, 1)
			missing := transaction(m, "default", []byte("other"), 3)
			txns := []*cluster.TxnRef{missing, txn}
			// Both the work marker and the secondary intent are in Tarp. Their
			// pending deletions must shadow the base without a synchronous wait.
			prepareTest(t, m, 1, txn, [][]byte{a, b}, &cluster.TxnWriteSet{
				Mutations: []*kv.Mutation{put(a, []byte("one")), put(b, []byte("two"))},
			})
			release, started, _ := suspendStorage(t, m, nil)
			// Release the writer if a regression blocks a synchronous lookup.
			watchdog := time.AfterFunc(5*time.Second, release)
			defer watchdog.Stop()
			apply := func(index uint64, command []byte, err error) {
				t.Helper()
				requireNoError(t, err)
				_, err = m.ApplyBatch([]BatchEntry{{Index: index, Data: command}})
				requireNoError(t, err)
			}
			commit := uint64(2)
			finish := &cluster.FinishPrimaryRequest{Target: target, Transaction: txn,
				Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: commit}}}
			if name == "rollback" {
				commit = 0
				finish.Decision = &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR}}
			}
			command, err := FinishPrimaryCommand(finish, false)
			apply(2, command, err)
			<-started
			status, err := m.TerminalPrimary(ctx, target, txn)
			requireNoError(t, err)
			if ts, ok := TerminalDecisionCommitTs(txn, status); !ok || ts != commit {
				t.Fatalf("terminal decision %v", status)
			}
			statuses, err := m.TerminalPrimaryBatch(ctx, target, txns)
			requireNoError(t, err)
			if len(statuses) != 2 || statuses[0] != nil || !proto.Equal(statuses[1], status) {
				t.Fatalf("batch decisions %v", statuses)
			}
			work, err := m.FindRecoveryWork(ctx, target, txn)
			requireNoError(t, err)
			if work == nil || !proto.Equal(work.Status, status) || len(work.Keys) != 1 || !bytes.Equal(work.Keys[0], b) {
				t.Fatalf("work %+v", work)
			}
			view, err := m.primaryBatchView(target, txns, true)
			requireNoError(t, err)
			defer view.base.Close()
			if len(view.pending) != 0 {
				t.Fatal("recovery pin retained unrelated frames")
			}
			request := SingleResolveRequest(target, txn, [][]byte{b})
			check := func(want bool) {
				t.Helper()
				got, err := m.AlreadyResolved(ctx, request, commit)
				requireNoError(t, err)
				group, err := m.AlreadyResolvedBatch(ctx, target, []*cluster.ResolveLocksEntry{ResolutionEntry(txn, [][]byte{b}, commit)})
				requireNoError(t, err)
				if got != want || len(group) != 1 || group[0] != want {
					t.Fatalf("resolved %v batch %v want %v", got, group, want)
				}
			}
			check(false)
			command, err = ResolveCommand(request, status)
			apply(3, command, err)
			check(true)
			command, err = RecoveryCompleteCommand(target, txn)
			apply(4, command, err)
			work, err = m.FindRecoveryWork(ctx, target, txn)
			requireNoError(t, err)
			group, err := m.FindRecoveryWorkBatch(ctx, target, txns)
			requireNoError(t, err)
			if work != nil || len(group) != 2 || group[0] != nil || group[1] != nil {
				t.Fatalf("completed work %+v %v", work, group)
			}
			if !watchdog.Stop() {
				t.Fatal("recovery lookup waited on persistence")
			}
			release()
			requireNoError(t, m.FlushApplied(4))
			check(true)
			work, err = findRecoveryWork(ctx, view, txn)
			requireNoError(t, err)
			if work == nil || !proto.Equal(work.Status, status) {
				t.Fatal("pinned work changed after retirement")
			}
		})
	}
}

func TestRecoveryReadsPropagatePersistenceFailure(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	ctx, target := t.Context(), m.Target()
	txn := transaction(m, "default", []byte("a"), 1)
	fault := errors.New("injected persistence failure")
	release, started, _ := suspendStorage(t, m, fault)
	_, err := m.ApplyBatch([]BatchEntry{{Index: 1}})
	requireNoError(t, err)
	<-started
	release()
	if !errors.Is(m.FlushApplied(1), fault) {
		t.Fatal("missing persistence error")
	}
	if _, err = m.TerminalPrimary(ctx, target, txn); !errors.Is(err, fault) {
		t.Fatalf("terminal: %v", err)
	}
	if _, _, err = m.RecoveryWork(ctx, nil, 1); !errors.Is(err, fault) {
		t.Fatalf("recovery scan: %v", err)
	}
	if _, err = m.FindRecoveryWorkBatch(ctx, target, []*cluster.TxnRef{txn}); !errors.Is(err, fault) {
		t.Fatalf("work: %v", err)
	}
	if _, err = m.AlreadyResolved(ctx, SingleResolveRequest(target, txn, [][]byte{[]byte("b")}), 2); !errors.Is(err, fault) {
		t.Fatalf("resolution: %v", err)
	}
	if err = m.Close(); !errors.Is(err, fault) {
		t.Fatalf("close: %v", err)
	}
}

func TestRecoveryWorkMergesPinnedBaseAndPendingFrames(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	ctx := t.Context()
	tx := make(map[string]*cluster.TxnRef)
	var index uint64
	apply := func(commands ...[]byte) {
		t.Helper()
		entries := make([]BatchEntry, len(commands))
		for i, cmd := range commands {
			index++
			entries[i] = BatchEntry{Index: index, Data: cmd}
		}
		out, err := m.ApplyBatch(entries)
		requireNoError(t, err)
		for _, result := range out {
			requireNoError(t, CheckOutcome(result))
		}
	}
	prepare := func(k string, secondary bool) []byte {
		t.Helper()
		key := []byte(k)
		tx[k] = transaction(m, "default", key, uint64(len(tx)+1))
		keys := [][]byte{key}
		if secondary {
			keys = append(keys, []byte("zz"))
		}
		cmd, err := PrewriteCommand(&cluster.PrewriteRequest{
			Target: m.target, Transaction: tx[k],
			Primary:  &cluster.PrimaryPrewrite{ParticipantKeys: keys},
			WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(key, []byte("v"))}},
		})
		requireNoError(t, err)
		return cmd
	}
	finish := func(k string, ts uint64) []byte {
		t.Helper()
		cmd, err := FinishPrimaryCommand(&cluster.FinishPrimaryRequest{
			Target: m.target, Transaction: tx[k],
			Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: ts}},
		}, false)
		requireNoError(t, err)
		return cmd
	}
	complete := func(k string) []byte {
		t.Helper()
		cmd, err := RecoveryCompleteCommand(m.target, tx[k])
		requireNoError(t, err)
		return cmd
	}

	apply(prepare("b", false), prepare("d", true), prepare("f", false), prepare("h", true), prepare("i", false))
	release, started, _ := suspendStorage(t, m, nil)
	apply(prepare("g", true), prepare("e", true), prepare("a", true), prepare("c", true), prepare("c\x00", true), prepare("n", true), prepare("z", true))
	<-started
	apply(finish("b", 20), finish("d", 21), finish("a", 22), finish("h", 23))
	// The base still contains b, h and i. A later frame hides h, and
	// same-frame deletes hide both e and the last outstanding key z.
	apply(complete("h"), finish("e", 24), complete("e"), finish("z", 25), complete("z"), finish("i", 26))

	done := make(chan error, 1)
	go func(through uint64) { done <- m.FlushApplied(through) }(index)
	deadline := time.Now().Add(5 * time.Second)
	for {
		m.persist.mu.Lock()
		waiting := m.persist.waiters > 0
		m.persist.mu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("flush never reached the blocked writer")
		}
		runtime.Gosched()
	}
	// A regression that waits on mu or calls persistedSnapshot must fail
	// cleanly instead of hanging behind the suspended physical write.
	watchdog := time.AfterFunc(5*time.Second, release)
	defer watchdog.Stop()
	want := []string{"a", "c", "c\x00", "d", "f", "g", "n"}
	committed := map[string]uint64{"a": 22, "d": 21}
	check := func(limit int) {
		t.Helper()
		var cursor []byte
		var actual []string
		for {
			page, next, err := m.RecoveryWork(ctx, cursor, limit)
			requireNoError(t, err)
			if len(page) != min(limit, len(want)-len(actual)) {
				t.Fatalf("page after %q: %v", cursor, page)
			}
			for _, item := range page {
				k := string(item.Transaction.PrimaryKey)
				if !proto.Equal(item.Transaction, tx[k]) || item.Status.GetCommitted().GetCommitTs() != committed[k] ||
					(item.Status.GetPending() != nil) != (committed[k] == 0) {
					t.Fatalf("work and primary disagree: %v", item)
				}
				if k == "f" && len(item.Keys) != 0 || k != "f" && (len(item.Keys) != 1 || string(item.Keys[0]) != "zz") {
					t.Fatalf("wrong participants: %v", item)
				}
				actual = append(actual, k)
			}
			if next == nil {
				break
			}
			if len(actual) >= len(want) || len(page) == 0 || !bytes.Equal(next, workKey(page[len(page)-1].Transaction)) {
				t.Fatalf("bad continuation %q after %q", next, actual)
			}
			cursor = next
		}
		if !slices.Equal(actual, want) {
			t.Fatalf("got %q, want %q", actual, want)
		}
	}
	for _, n := range []int{1, 2, len(want), maxRecovery} {
		check(n)
	}
	if page, cursor, err := m.RecoveryWork(ctx, workKey(tx["n"]), 1); err != nil || len(page) != 0 || cursor != nil {
		t.Fatalf("trailing tombstone produced another page: %v %q %v", page, cursor, err)
	}
	if _, _, err := m.RecoveryWork(ctx, primaryKey(tx["a"]), 1); !errors.Is(err, ErrInvalid) {
		t.Fatalf("invalid cursor accepted: %v", err)
	}
	m.readMu.Lock()
	view, err := m.appliedView()
	m.readMu.Unlock()
	requireNoError(t, err)
	defer view.base.Close()
	if !watchdog.Stop() {
		t.Fatal("recovery waited for durable storage")
	}
	release()
	requireNoError(t, <-done)
	check(2)

	// Keep the cut alive through retirement and later writes. Both the
	// pending and persisted sides of the half-open interval are immutable.
	apply(complete("a"), finish("f", 27), complete("d"))
	requireNoError(t, m.FlushApplied(index))
	lo := workBound(PhysicalPosition("default", []byte("c")), workFamily)
	hi := workBound(PhysicalPosition("default", []byte("g")), workFamily+1)
	var retained []string
	for key, err := range view.recoveryKeys(ctx, lo, hi) {
		requireNoError(t, err)
		primary := bytes.Clone(key)
		primary[0] = primaryFamily
		raw, err := view.GetContext(ctx, primary)
		requireNoError(t, err)
		record, err := decodePrimary(raw)
		requireNoError(t, err)
		k := string(record.txn.PrimaryKey)
		if !bytes.Equal(workKey(record.txn), key) || record.status.GetCommitted().GetCommitTs() != committed[k] {
			t.Fatalf("old cut changed: %v", record)
		}
		retained = append(retained, k)
	}
	if !slices.Equal(retained, []string{"c", "c\x00", "d", "f"}) {
		t.Fatalf("bounded historical keys: %q", retained)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := m.RecoveryWork(cancelled, nil, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
}

func TestRecoveryWorkDeduplicatesPublishedUnretiredFrame(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	m.EnablePersistence()
	stored, allowRetire := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(allowRetire) })
	t.Cleanup(release)
	write := m.persist.write
	var first sync.Once
	m.persist.write = func(db *tarp.DB, b *tarp.WriteBatch) error {
		err := write(db, b)
		first.Do(func() { close(stored); <-allowRetire })
		return err
	}
	key := []byte("k")
	txn := transaction(m, "default", key, 1)
	pre, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target: m.target, Transaction: txn,
		Primary:  &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{key, []byte("s")}},
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(key, []byte("v"))}},
	})
	requireNoError(t, err)
	out, err := m.ApplyBatch([]BatchEntry{{Index: 1, Data: pre}})
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(out[0]))
	<-stored
	watchdog := time.AfterFunc(5*time.Second, release)
	defer watchdog.Stop()
	finish, err := FinishPrimaryCommand(&cluster.FinishPrimaryRequest{Target: m.target, Transaction: txn,
		Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR}}}, false)
	requireNoError(t, err)
	out, err = m.ApplyBatch([]BatchEntry{{Index: 2, Data: finish}})
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(out[0]))
	page, cursor, err := m.RecoveryWork(t.Context(), nil, 1)
	requireNoError(t, err)
	if len(page) != 1 || cursor != nil || page[0].Status.GetRolledBack() == nil {
		t.Fatalf("duplicate or stale result: %v %q", page, cursor)
	}
	complete, err := RecoveryCompleteCommand(m.target, txn)
	requireNoError(t, err)
	out, err = m.ApplyBatch([]BatchEntry{{Index: 3, Data: complete}})
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(out[0]))
	page, cursor, err = m.RecoveryWork(t.Context(), nil, 1)
	requireNoError(t, err)
	if len(page) != 0 || cursor != nil {
		t.Fatalf("deleted work reappeared: %v %q", page, cursor)
	}
	if !watchdog.Stop() {
		t.Fatal("recovery waited for retirement")
	}
	release()
	requireNoError(t, m.FlushApplied(3))
}
