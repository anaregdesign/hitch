package mvcc

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/tarp"
)

func TestPersistencePressureBoundaries(t *testing.T) {
	// Check every combination both at the original admission limits and
	// beyond them. All inactive dimensions stay immediately below the limit.
	for want := PersistencePressure(0); want < PressureLimit; want++ {
		for _, step := range []int{1, 2} {
			d := PersistenceDebt{
				Failed:  want&PressureFailed != 0,
				Frames:  47,
				Bytes:   (24 << 20) - 1,
				Entries: 49150,
				Oldest:  250*time.Millisecond - time.Nanosecond,
			}
			if want&PressureFrames != 0 {
				d.Frames += step
			}
			if want&PressureBytes != 0 {
				d.Bytes += step
			}
			if want&PressureEntries != 0 {
				d.Entries += step
			}
			if want&PressureOldest != 0 {
				d.Oldest += time.Duration(step)
			}
			if got := d.Pressure(); got != want || d.Pressured() != (want != 0) {
				t.Fatalf("debt %+v reported %b, want %b", d, got, want)
			}
		}
	}
}

// Hold the physical write until the test releases it. A successful
// application must make progress even if the storage worker cannot.
func suspendStorage(t *testing.T, m *Machine, fail error) (func(), <-chan struct{}, *atomic.Int32) {
	t.Helper()
	m.EnablePersistence()
	block, started := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(block) })
	t.Cleanup(release)
	var count atomic.Int32
	write := m.persist.write
	m.persist.write = func(db *tarp.DB, b *tarp.WriteBatch) error {
		if count.Add(1) == 1 {
			close(started)
			<-block
		}
		if fail != nil {
			return fail
		}
		return write(db, b)
	}
	return release, started, &count
}

func TestAppliedPrefixSurvivesDrainAndReopen(t *testing.T) {
	dir := t.TempDir()
	m := openTestMachine(t, dir)
	release, started, count := suspendStorage(t, m, nil)
	key := []byte("x")
	send := func(index uint64, value string) {
		req := singlePut(m, "default", key, []byte(value), index)
		if index > 1 {
			req.Request.Checks = []*kv.Check{{Key: key, Condition: &kv.Check_Revision{Revision: Revision(m.target.ClusterIncarnation, index-1)}}}
		}
		cmd, err := ApplyCommand(req, index)
		requireNoError(t, err)
		_, err = m.ApplyBatch([]BatchEntry{{Index: index, Data: cmd}})
		requireNoError(t, err)
	}
	send(1, "one")
	<-started
	request := getRequest(m, "default", key)
	pin, err := m.PinCurrentRead(t.Context(), request)
	requireNoError(t, err)
	defer pin.Close()
	read := func(p *ReadPin, want string) []byte {
		r, err := p.Get(t.Context(), request)
		requireNoError(t, err)
		if string(r.Response.GetRecord().GetValue()) != want {
			t.Fatalf("read %v; want %s", r, want)
		}
		if len(r.Response.ReadView) == 0 {
			t.Fatal("missing view")
		}
		r.Response.Record.Value[0] = '!'
		return r.Response.ReadView
	}
	before := read(pin, "one")
	send(2, "two")
	send(3, "three")
	raw, err := m.db.Get(stateKey)
	requireNoError(t, err)
	s, err := decodeState(raw)
	requireNoError(t, err)
	if s.applied != 0 || m.Applied() != 3 {
		t.Fatalf("persisted %d visible %d", s.applied, m.Applied())
	}
	latest, err := m.PinCurrentRead(t.Context(), request)
	requireNoError(t, err)
	if bytes.Equal(before, read(latest, "three")) {
		t.Fatal("old token used for new state")
	}
	read(pin, "one")
	requireNoError(t, latest.Close())
	_, err = m.ApplyBatch([]BatchEntry{{Index: 4}})
	requireNoError(t, err)
	done := make(chan error, 1)
	go func() { done <- m.FlushApplied(4) }()
	select {
	case <-done:
		t.Fatal("early flush")
	case <-time.After(10 * time.Millisecond):
	}
	release()
	requireNoError(t, <-done)
	if count.Load() != 2 {
		t.Fatalf("writes %d", count.Load())
	}
	read(pin, "one")
	requireNoError(t, pin.Close())
	requireNoError(t, m.Close())
	m = openTestMachine(t, dir)
	if m.Applied() != 4 {
		t.Fatalf("recovered %d", m.Applied())
	}
	reopened, err := m.PinCurrentRead(t.Context(), request)
	requireNoError(t, err)
	defer reopened.Close()
	read(reopened, "three")
}

func TestStorageErrorFencesUntilReopen(t *testing.T) {
	dir := t.TempDir()
	m := openTestMachine(t, dir)
	fault := errors.New("injected uncertain write")
	release, started, _ := suspendStorage(t, m, fault)
	entries := []BatchEntry{{Index: 1}}
	_, err := m.ApplyBatch(entries)
	requireNoError(t, err)
	<-started
	release()
	if err := m.FlushApplied(1); !errors.Is(err, fault) {
		t.Fatalf("flush: %v", err)
	}
	if _, err = m.ApplyBatch([]BatchEntry{{Index: 2}}); !errors.Is(err, fault) {
		t.Fatalf("next apply: %v", err)
	}
	if _, err = m.PinCurrentRead(t.Context(), getRequest(m, "default", []byte("k"))); !errors.Is(err, fault) {
		t.Fatalf("read: %v", err)
	}
	if err = m.Close(); !errors.Is(err, fault) {
		t.Fatalf("close: %v", err)
	}
	m = openTestMachine(t, dir)
	if m.Applied() != 0 {
		t.Fatal("lost durable prefix")
	}
	_, err = m.ApplyBatch(entries)
	requireNoError(t, err)
}

func TestPendingBatchLimitBackpressuresProducer(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	release, started, _ := suspendStorage(t, m, nil)
	for i := 1; i <= maxPendingBatches; i++ {
		_, err := m.ApplyBatch([]BatchEntry{{Index: uint64(i)}})
		requireNoError(t, err)
	}
	<-started
	if d := m.PersistenceDebt(); !d.Pressured() || d.Frames != maxPendingBatches || d.Lag != maxPendingBatches || d.Bytes == 0 {
		t.Fatalf("unreported saturated queue %+v", d)
	}
	done := make(chan error, 1)
	go func() { _, err := m.ApplyBatch([]BatchEntry{{Index: maxPendingBatches + 1}}); done <- err }()
	select {
	case <-done:
		t.Fatal("queue limit bypassed")
	case <-time.After(10 * time.Millisecond):
	}
	// Backpressure applies to the producer, not a read of the last
	// published prefix or the release of the resulting pin.
	read := make(chan error, 1)
	go func() {
		req := getRequest(m, "default", []byte("k"))
		pin, err := m.PinCurrentRead(t.Context(), req)
		if err == nil {
			_, err = pin.Get(t.Context(), req)
			err = errors.Join(err, pin.Close())
		}
		read <- err
	}()
	select {
	case err := <-read:
		requireNoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("full queue blocked current point read")
	}
	release()
	requireNoError(t, <-done)
	requireNoError(t, m.FlushApplied(maxPendingBatches+1))
	if d := m.PersistenceDebt(); d != (PersistenceDebt{}) {
		t.Fatalf("debt remained after flush %+v", d)
	}
}

func TestBarrierStorageErrorFencesUntilReopen(t *testing.T) {
	dir := t.TempDir()
	m := openTestMachine(t, dir)
	m.EnablePersistence()
	_, err := m.ApplyBatch([]BatchEntry{{Index: 1}})
	requireNoError(t, err)
	requireNoError(t, m.FlushApplied(1))
	req := getRequest(m, "default", []byte("k"))
	old, err := m.PinCurrentRead(t.Context(), req)
	requireNoError(t, err)
	// Simulate an error after the write reached persistent storage. The RAM
	// state still describes the previous prefix and must not be served.
	write := m.persist.write
	fault := errors.New("uncertain barrier")
	m.persist.write = func(db *tarp.DB, b *tarp.WriteBatch) error {
		if err := write(db, b); err != nil {
			return err
		}
		return fault
	}
	if _, err := m.Apply(2, nil); !errors.Is(err, fault) {
		t.Fatalf("barrier error: %v", err)
	}
	if _, err := old.Get(t.Context(), req); !errors.Is(err, fault) {
		t.Fatalf("old pin: %v", err)
	}
	requireNoError(t, old.Close())
	if _, err := m.PinFencedRead(4); !errors.Is(err, fault) {
		t.Fatalf("new pin: %v", err)
	}
	if _, err := m.ApplyBatch([]BatchEntry{{Index: 3}}); !errors.Is(err, fault) {
		t.Fatalf("next apply: %v", err)
	}
	if err := m.Close(); !errors.Is(err, fault) {
		t.Fatalf("close: %v", err)
	}
	m = openTestMachine(t, dir)
	if m.Applied() != 2 {
		t.Fatalf("recovered index %d", m.Applied())
	}
}

func TestDrainReleasesReallocatedQueuePrefix(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	m.EnablePersistence()
	p := m.persist
	write := p.write
	started := make(chan struct{}, 2)
	next := make(chan struct{})
	t.Cleanup(func() { close(next) })
	p.write = func(db *tarp.DB, b *tarp.WriteBatch) error {
		started <- struct{}{}
		<-next
		return write(db, b)
	}
	send := func(i uint64) {
		cmd, err := ApplyCommand(singlePut(m, "default", []byte("x"), []byte{byte(i)}, i), i)
		requireNoError(t, err)
		_, err = m.ApplyBatch([]BatchEntry{{Index: i, Data: cmd}})
		requireNoError(t, err)
	}
	send(1)
	<-started
	// Force append to copy the prefix even on platforms where the first
	// allocation initially has spare capacity.
	p.mu.Lock()
	p.queue = p.queue[:1:1]
	p.mu.Unlock()
	send(2)
	p.mu.Lock()
	backing := p.queue
	p.mu.Unlock()
	next <- struct{}{}
	<-started
	p.mu.Lock()
	retired := backing[0]
	entries, size := p.entries, p.bytes
	live := p.queue[0]
	p.mu.Unlock()
	if retired.ops != nil || retired.state != nil || retired.index.records != nil || retired.index.versions != nil {
		t.Fatal("retired payloads retained in the live backing array")
	}
	if entries != len(live.ops)+1 || size != live.size {
		t.Fatalf("retained entries=%d bytes=%d, want %d and %d", entries, size, len(live.ops)+1, live.size)
	}
	next <- struct{}{}
	requireNoError(t, m.FlushApplied(2))
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.queue != nil || p.bytes != 0 || p.entries != 0 {
		t.Fatal("retained queue after drain")
	}
}

func TestImmutablePendingHistorySurvivesDrain(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	key := []byte("hot")
	applyTestPut(t, m, 1, "default", key, []byte("first"), 1)
	release, started, _ := suspendStorage(t, m, nil)
	entry := func(i uint64, value string) BatchEntry {
		request := singlePut(m, "default", key, []byte(value), i)
		if value == "" {
			request.Request.Mutations[0].Operation = &kv.Mutation_Delete{Delete: &kv.Delete{}}
		}
		cmd, err := ApplyCommand(request, i*2)
		requireNoError(t, err)
		return BatchEntry{Index: i, Data: cmd}
	}
	_, err := m.ApplyBatch([]BatchEntry{entry(2, "second"), entry(3, "")})
	requireNoError(t, err)
	<-started
	req := getRequest(m, "default", key)
	pin, err := m.PinCurrentRead(t.Context(), req)
	requireNoError(t, err)
	defer pin.Close()
	_, err = m.ApplyBatch([]BatchEntry{entry(4, "new"), entry(5, "last")})
	requireNoError(t, err)
	m.mu.Lock()
	view, err := m.appliedView()
	m.mu.Unlock()
	requireNoError(t, err)
	defer view.base.Close()
	check := func() {
		t.Helper()
		res, err := pin.Get(t.Context(), req)
		requireNoError(t, err)
		if res.Response.GetRecord() != nil {
			t.Fatalf("pinned tombstone lost: %v", res)
		}
		stateBytes, err := view.GetContext(t.Context(), stateKey)
		requireNoError(t, err)
		s, err := decodeState(stateBytes)
		requireNoError(t, err)
		if s.applied != 5 {
			t.Fatalf("captured applied %d", s.applied)
		}
		for i, want := range []string{"first", "second", "", "new", "last"} {
			ts := uint64(2 * (i + 1))
			got, err := view.latestVersion(t.Context(), "default", key, ts+1)
			requireNoError(t, err)
			if got.timestamp != ts || got.deleted != (want == "") || string(got.value) != want {
				t.Fatalf("history at %d: %+v, want %q", ts+1, got, want)
			}
		}
	}
	check()
	release()
	requireNoError(t, m.FlushApplied(5))
	_, err = m.ApplyBatch([]BatchEntry{entry(6, "after")})
	requireNoError(t, err)
	requireNoError(t, m.FlushApplied(6))
	check()
}

func TestFrameIndexOutOfOrderResolutions(t *testing.T) {
	view := newBatchOverlayView(nil)
	prefix := orderedKey(versionFamily, "default", []byte("key"))
	for _, ts := range []uint64{9, 1, 6, 8, 6} {
		key := binary.BigEndian.AppendUint64(bytes.Clone(prefix), ts)
		view.applyStaged([]stagedOp{{key: key, value: []byte{0, byte(ts)}}})
	}
	if len(view.versions[string(prefix)]) != 4 {
		t.Fatal("duplicate version")
	}
	for i, want := range []uint64{0, 1, 1, 1, 1, 1, 6, 6, 8, 9, 9} {
		got := view.latest(string(prefix), uint64(i))
		if got.timestamp != want {
			t.Fatalf("history at %d: got %d, want %d", i, got.timestamp, want)
		}
	}
}

func TestPendingPrechecksAndIntentPinsObserveOnePrefix(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	ctx := t.Context()
	a, b := []byte("a"), []byte("b")
	secondary := func(key []byte, start uint64) *cluster.PrewriteRequest {
		return &cluster.PrewriteRequest{
			Target: m.target, Transaction: transaction(m, "default", []byte("external-primary"), start),
			WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(key, []byte("prepared"))}},
		}
	}
	apply := func(index uint64, cmd []byte) {
		t.Helper()
		out, err := m.ApplyBatch([]BatchEntry{{Index: index, Data: cmd}})
		requireNoError(t, err)
		requireNoError(t, CheckOutcome(out[0]))
	}
	first := secondary(a, 10)
	prep, err := PrewriteCommand(first)
	requireNoError(t, err)
	apply(1, prep)
	getA := getRequest(m, "default", a)
	past := pinTestRead(t, m, 2, 11, getA)
	release, started, _ := suspendStorage(t, m, nil)
	// Unblock any accidental wait so that regression fails instead of hanging.
	timer := time.AfterFunc(10*time.Second, release)
	defer timer.Stop()
	second := secondary(b, 14)
	prep, err = PrewriteCommand(second)
	requireNoError(t, err)
	apply(3, prep)
	<-started
	resolve, err := ResolveCommand(SingleResolveRequest(m.target, first.Transaction, [][]byte{a}), committedStatus(12))
	requireNoError(t, err)
	apply(4, resolve)
	// The durable base contains only the old intent on a. The applied
	// prefix instead contains a committed value on a and a new intent on b.
	pin, err := m.PinCurrentReadWithIntents(ctx, getA)
	requireNoError(t, err)
	defer pin.Close()
	if !pin.HasUnrelatedIntents() {
		t.Fatal("lost shard intent")
	}
	batch := &cluster.BatchGetRequest{Target: m.target, Request: &kv.BatchGetRequest{Keyspace: "default", Keys: [][]byte{a, b, b}}}
	var overlap *ReadIntentOverlap
	if _, err := m.PinCurrentReadWithIntents(ctx, batch); !errors.As(err, &overlap) || len(overlap.Intents) != 1 || len(overlap.Intents[0].Keys) != 1 || !bytes.Equal(overlap.Intents[0].Keys[0], b) || overlap.Intents[0].Transaction.StartTs != 14 {
		t.Fatalf("wrong pending batch overlap: %+v, %v", overlap, err)
	}
	if _, err := m.PinCurrentRead(ctx, getRequest(m, "default", b)); !errors.Is(err, ErrReadIntentOverlap) {
		t.Fatalf("missing pending point overlap: %v", err)
	}
	cas := singlePut(m, "default", a, []byte("overwritten"), 15)
	cas.Request.Checks = []*kv.Check{{Key: a, Condition: &kv.Check_Revision{Revision: Revision(m.target.ClusterIncarnation, 12)}}}
	result, err := m.PrecheckApply(ctx, cas, true)
	requireNoError(t, err)
	if result.Outcome != ApplyPrecheckPass {
		t.Fatalf("stale precheck: %+v", result)
	}
	blocked := singlePut(m, "default", b, []byte("blocked"), 16)
	blocked.Request.Checks = []*kv.Check{{Key: b, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}}}
	if _, err := m.PrecheckApply(ctx, blocked, true); !errors.As(err, &overlap) || overlap.Intents[0].Transaction.StartTs != 14 {
		t.Fatalf("missed pending precheck intent: %v", err)
	}
	precheck, err := m.CheckPrewriteLocal(ctx, secondary(b, 17))
	requireNoError(t, err)
	if len(precheck.Blocking) != 1 || precheck.Blocking[0].Transaction.StartTs != 14 {
		t.Fatalf("wrong blocking groups: %+v", precheck)
	}
	_, err = m.CheckPrewriteLocal(ctx, first)
	requireNoError(t, err) // retry finds the matching pending decision
	if _, err = m.CheckPrewriteLocal(ctx, secondary(a, 11)); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("stale transaction missed pending commit: %v", err)
	}
	replace, err := ApplyCommand(cas, 18)
	requireNoError(t, err)
	apply(5, replace)
	result, err = m.PrecheckApply(ctx, cas, false)
	requireNoError(t, err)
	if result.Outcome != ApplyPrecheckFallthroughTerminal {
		t.Fatalf("missed pending terminal: %+v", result)
	}
	rollback, err := ResolveCommand(SingleResolveRequest(m.target, second.Transaction, [][]byte{b}), abortedStatus())
	requireNoError(t, err)
	apply(6, rollback)
	if _, err = m.CheckPrewriteLocal(ctx, second); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("missed pending rollback: %v", err)
	}
	if !timer.Stop() {
		t.Fatal("point read or precheck waited on physical storage")
	}
	release()
	requireNoError(t, m.FlushApplied(6))
	current, err := pin.Get(ctx, getA)
	requireNoError(t, err)
	if string(current.Response.GetRecord().GetValue()) != "prepared" {
		t.Fatalf("point pin changed on drain: %v", current)
	}
	var unresolved *PendingIntentError
	if _, err := past.Get(ctx, getA); !errors.As(err, &unresolved) || unresolved.Transaction.StartTs != 10 {
		t.Fatalf("fenced pin used a later decision: %v", err)
	}
	now, err := m.PinCurrentRead(ctx, getA)
	requireNoError(t, err)
	defer now.Close()
	latest, err := now.Get(ctx, getA)
	requireNoError(t, err)
	if string(latest.Response.GetRecord().GetValue()) != "overwritten" {
		t.Fatalf("latest commit missing: %v", latest)
	}
}

func TestCollectionStopsAtOldestDeadlineOrDemand(t *testing.T) {
	for _, trigger := range []string{"age", "bytes", "frames", "entries", "barrier"} {
		t.Run(trigger, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				p := &persistence{queue: []stateFrame{{queued: start}}}
				p.changed = sync.NewCond(&p.mu)
				done := make(chan time.Duration, 1)
				go func() {
					p.mu.Lock()
					defer p.mu.Unlock()
					p.collect()
					p.queue = nil
					p.changed.Broadcast()
					done <- time.Since(start)
				}()
				synctest.Wait()
				time.Sleep(time.Millisecond)
				want := time.Millisecond
				if trigger == "barrier" {
					requireNoError(t, p.wait())
				} else {
					p.mu.Lock()
					p.queue = append(p.queue, stateFrame{queued: time.Now()})
					switch trigger {
					case "bytes":
						p.bytes = targetPersistBytes
					case "entries":
						p.entries = (maxPendingEntries + 3) / 4
					case "frames":
						p.queue = append(p.queue, make([]stateFrame, targetPersistFrames-2)...)
					case "age":
						want = maxPersistAge
					}
					if p.ready() {
						p.interrupt()
					}
					p.mu.Unlock()
				}
				if elapsed := <-done; elapsed != want {
					t.Fatalf("collection took %v, want %v", elapsed, want)
				}
			})
		})
	}
}
