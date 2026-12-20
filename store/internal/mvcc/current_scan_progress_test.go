package mvcc

import (
	"context"
	"errors"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

type scanPinResult struct {
	pin *ReadPin
	err error
}

// Wait for the Scan to demand persistence before probing any other operation.
func startWaitingScan(t *testing.T, ctx context.Context, m *Machine, q *cluster.ScanRequest) <-chan scanPinResult {
	t.Helper()
	done := make(chan scanPinResult, 1)
	go func() {
		pin, err := m.PinCurrentRead(ctx, q)
		done <- scanPinResult{pin, err}
	}()
	timeout := time.After(3 * time.Second)
	for {
		m.persist.mu.Lock()
		waiting := m.persist.waiters > 0
		m.persist.mu.Unlock()
		if waiting {
			return done
		}
		select {
		case got := <-done:
			t.Fatalf("Scan completed before its applied prefix persisted: pin=%t err=%v", got.pin != nil, got.err)
		case <-timeout:
			t.Fatal("Scan never requested a drain")
		case <-time.After(time.Millisecond):
		}
	}
}

func applyScanBatchEntry(t *testing.T, m *Machine, index uint64, cmd []byte) {
	t.Helper()
	out, err := m.ApplyBatch([]BatchEntry{{Index: index, Data: cmd}})
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(out[0]))
}

func stalledScan(t *testing.T, fault error) (*Machine, *cluster.ScanRequest, func()) {
	t.Helper()
	m := openTestMachine(t, t.TempDir())
	applyTestPut(t, m, 1, "default", []byte("z"), []byte("unrelated"), 1)
	q := &cluster.ScanRequest{Target: m.Target(), Keyspace: "default",
		PhysicalRange: &cluster.PhysicalKeyRange{Start: PhysicalPosition("default", nil), End: PhysicalPosition("default", []byte("m"))},
	}
	release, started, _ := suspendStorage(t, m, fault)
	cmd, err := ApplyCommand(singlePut(m, "default", []byte("a"), []byte("applied"), 3), 4)
	requireNoError(t, err)
	applyScanBatchEntry(t, m, 2, cmd)
	<-started
	return m, q, release
}

func TestCurrentScanProgressDuringPersistenceWait(t *testing.T) {
	m, q, release := stalledScan(t, nil)
	ctx := t.Context()
	done := startWaitingScan(t, ctx, m, q)
	// Release the injected fault even if an operation regresses and blocks.
	timer := time.AfterFunc(3*time.Second, release)
	defer timer.Stop()
	get := &cluster.GetRequest{Target: m.Target(), Request: &kv.GetRequest{Keyspace: "default", Key: []byte("z")}}
	debt := m.PersistenceDebt()
	pin, err := m.PinCurrentRead(ctx, get)
	requireNoError(t, err)
	r, err := pin.Get(ctx, get)
	requireNoError(t, err)
	requireNoError(t, pin.Close())
	if !timer.Stop() {
		t.Fatal("Scan blocked route lookup, admission, point read or pin release")
	}
	if debt.Frames != 1 || string(r.GetResponse().GetRecord().GetValue()) != "unrelated" {
		t.Fatalf("point read or debt changed during Scan: %v, %+v", r, debt)
	}
	release()
	got := <-done
	requireNoError(t, got.err)
	defer got.pin.Close()
	page, err := got.pin.Scan(ctx, q)
	requireNoError(t, err)
	if len(page.Records) != 1 || string(page.Records[0].Value) != "applied" || len(page.ReadView) == 0 {
		t.Fatalf("Scan lost the applied prefix: %v", page)
	}
	requireNoError(t, got.pin.Close())
	requireNoError(t, m.Close())
	reopened := openTestMachine(t, m.dir)
	again, err := reopened.PinCurrentRead(ctx, q)
	requireNoError(t, err)
	defer again.Close()
	recovered, err := again.Scan(ctx, q)
	requireNoError(t, err)
	if !proto.Equal(page, recovered) {
		t.Fatalf("reopened Scan disagrees with the original page: %v", recovered)
	}
}

func TestCurrentScanCancelsDuringPersistenceWait(t *testing.T) {
	m, q, release := stalledScan(t, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := startWaitingScan(t, ctx, m, q)
	cancel()
	select {
	case got := <-done:
		if got.pin != nil || !errors.Is(got.err, context.Canceled) {
			t.Fatalf("canceled Scan: %+v", got)
		}
	case <-time.After(2 * time.Second):
		release()
		<-done
		t.Fatal("canceled Scan still waited for storage")
	}
	m.persist.mu.Lock()
	waiters := m.persist.waiters
	m.persist.mu.Unlock()
	if waiters != 0 || len(m.currentPins) != 0 || len(m.readPins) != 0 {
		t.Fatal("canceled Scan retained a pin or persistence waiter")
	}
	release()
	requireNoError(t, m.FlushApplied(2))
}

func TestCurrentScanFailureDuringPersistenceWait(t *testing.T) {
	fault := errors.New("failed current Scan drain")
	m, q, release := stalledScan(t, fault)
	done := startWaitingScan(t, t.Context(), m, q)
	release()
	got := <-done
	if got.pin != nil || !errors.Is(got.err, fault) || len(m.currentPins) != 0 {
		t.Errorf("storage failure escaped Scan: %+v", got)
	}
	if err := m.Close(); !errors.Is(err, fault) {
		t.Fatalf("lost persistence failure on close: %v", err)
	}
}

func TestCurrentScanRechecksPinBudgetAfterWait(t *testing.T) {
	m, q, release := stalledScan(t, nil)
	done := startWaitingScan(t, t.Context(), m, q)
	// A stuck acquisition must fail the test without blocking cleanup.
	timer := time.AfterFunc(3*time.Second, release)
	defer timer.Stop()
	for i := range maxReadPins {
		pin, err := m.PinFencedRead(uint64(i + 1))
		requireNoError(t, err)
		defer pin.Close()
	}
	// A second Scan must reject a full pin budget before waiting.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if pin, err := m.PinCurrentRead(ctx, q); pin != nil || !errors.Is(err, ErrTooLarge) {
		t.Fatalf("full budget should reject immediately, got %v", err)
	}
	if !timer.Stop() {
		t.Fatal("Scan blocked unrelated pin registration")
	}
	release()
	got := <-done
	if got.pin != nil || !errors.Is(got.err, ErrTooLarge) || len(m.currentPins) != 0 {
		t.Fatalf("Scan bypassed a full pin budget: %+v", got)
	}
}

func TestCurrentScanRechecksGuardAgainstCoalescedPrefix(t *testing.T) {
	m, q, release := stalledScan(t, nil)
	ctx := t.Context()
	get := getRequest(m, "default", []byte("a"))
	pin, err := m.PinCurrentRead(ctx, get)
	requireNoError(t, err)
	r, err := pin.Get(ctx, get)
	requireNoError(t, err)
	requireNoError(t, pin.Close())
	q.ReadView = r.GetResponse().GetReadView()
	if len(q.ReadView) == 0 {
		t.Fatal("missing guard before the intent")
	}

	// Frame 2 is in flight. Frame 3 is the Scan's observed prefix. The
	// worker will persist it with frame 4, which adds an unrelated intent.
	applyScanBatchEntry(t, m, 3, nil)
	cmd, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target: m.Target(), Transaction: transaction(m, "default", []byte("remote"), 10),
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put([]byte("z"), []byte("pending"))}},
	})
	requireNoError(t, err)
	done := startWaitingScan(t, ctx, m, q)
	timer := time.AfterFunc(3*time.Second, release)
	defer timer.Stop()
	applyScanBatchEntry(t, m, 4, cmd)
	if !timer.Stop() {
		t.Fatal("Scan blocked the concurrent intent")
	}
	release()
	got := <-done
	if got.pin != nil || got.err != nil || len(m.currentPins) != 0 {
		t.Fatalf("guarded Scan did not request the fenced path: %+v", got)
	}
}

// A Scan can read its complete post-barrier prefix while newer writes are
// pending. Intent scope and the read view must describe that same prefix.
func TestCurrentScanProgressWithNewerPendingFrame(t *testing.T) {
	for _, tc := range []struct {
		name    string
		resolve bool
	}{
		{"newer-intent", false},
		{"newer-resolution", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := openTestMachine(t, t.TempDir())
			key := []byte("k")
			q := &cluster.ScanRequest{Target: m.Target(), Keyspace: "default",
				PhysicalRange: &cluster.PhysicalKeyRange{Start: PhysicalPosition("default", nil), End: KeyspaceEnd("default")},
			}
			txn := transaction(m, "default", []byte("remote"), 10)
			prepare, err := PrewriteCommand(&cluster.PrewriteRequest{
				Target: m.Target(), Transaction: txn,
				WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(key, []byte("prepared"))}},
			})
			requireNoError(t, err)
			first, err := ApplyCommand(singlePut(m, "default", key, []byte("before"), 1), 2)
			requireNoError(t, err)
			next := prepare
			if tc.resolve {
				first = prepare
				next, err = ResolveCommand(SingleResolveRequest(m.Target(), txn, [][]byte{key}), committedStatus(12))
				requireNoError(t, err)
			}

			release, started, writes := suspendStorage(t, m, nil)
			write := m.persist.write
			secondStarted, secondRelease := make(chan struct{}), make(chan struct{})
			defer close(secondRelease)
			m.persist.write = func(db *tarp.DB, b *tarp.WriteBatch) error {
				if writes.Load() == 1 {
					close(secondStarted)
					<-secondRelease
				}
				return write(db, b)
			}
			applyScanBatchEntry(t, m, 1, first)
			<-started
			done := startWaitingScan(t, t.Context(), m, q)
			timer := time.AfterFunc(3*time.Second, release)
			defer timer.Stop()
			applyScanBatchEntry(t, m, 2, next)
			if !timer.Stop() {
				t.Fatal("Scan blocked publication of a later frame")
			}
			wantIntents := uint64(1)
			if tc.resolve {
				wantIntents = 0
			}
			if n := m.AppliedIntents(); n != wantIntents {
				t.Fatalf("newer frame has %d intents, want %d", n, wantIntents)
			}
			release()
			select {
			case <-secondStarted:
			case <-time.After(3 * time.Second):
				t.Fatal("worker did not attempt the newer frame")
			}

			var got scanPinResult
			select {
			case got = <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("Scan waited for a frame published after its barrier")
			}
			if tc.resolve {
				if got.pin != nil || !errors.Is(got.err, ErrReadIntentOverlap) || len(m.currentPins) != 0 {
					t.Fatalf("Scan missed the pinned prefix's unresolved intent: %+v", got)
				}
				return
			}
			requireNoError(t, got.err)
			if got.pin == nil || got.pin.HasUnrelatedIntents() {
				t.Fatal("newer unpersisted intent contaminated the pinned prefix")
			}
			defer got.pin.Close()
			page, err := got.pin.Scan(t.Context(), q)
			requireNoError(t, err)
			if len(page.Records) != 1 || string(page.Records[0].Value) != "before" || len(page.ReadView) == 0 {
				t.Fatalf("unexpected Scan result for the first prefix: %v", page)
			}
		})
	}
}

func TestGuardedCurrentScanFallsBackBeforePersistenceWait(t *testing.T) {
	m, q, release := stalledScan(t, nil)
	defer release()
	cmd, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target: m.Target(), Transaction: transaction(m, "default", []byte("remote"), 10),
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put([]byte("z"), []byte("pending"))}},
	})
	requireNoError(t, err)
	applyScanBatchEntry(t, m, 3, cmd)
	q.ReadView = []byte("guard")
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if pin, err := m.PinCurrentRead(ctx, q); pin != nil || err != nil {
		t.Fatalf("expected immediate fenced fallback, got pin=%t err=%v", pin != nil, err)
	}
}
