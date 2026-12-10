package mvcc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func TestCurrentPointReadUsesOneSnapshotAndPreservesReadView(t *testing.T) {
	machine := openTestMachine(t, t.TempDir())
	key := []byte("record")
	applyTestPut(t, machine, 1, "default", key, []byte("before"), 1)
	get := getRequest(machine, "default", key)
	first, err := machine.PinCurrentRead(t.Context(), get)
	requireNoError(t, err)
	defer first.Close()
	initial, err := first.Get(t.Context(), get)
	requireNoError(t, err)
	if len(initial.GetResponse().GetReadView()) == 0 {
		t.Fatal("quiet current state returned no read view")
	}
	batch := &cluster.BatchGetRequest{Target: machine.Target(), Request: &kv.BatchGetRequest{
		Keyspace: "default", Keys: [][]byte{key, []byte("missing"), key}, ReadView: initial.GetResponse().GetReadView(),
	}}
	pin, err := machine.PinCurrentRead(t.Context(), batch)
	requireNoError(t, err)
	defer pin.Close()
	// A one-phase write ordered after capture is free to commit. The current
	// read owns its chosen state without raising the durable timestamp fence.
	applyTestPut(t, machine, 2, "default", key, []byte("after"), 3)
	if machine.state.readFence != 0 {
		t.Fatalf("current reads advanced the durable fence to %d", machine.state.readFence)
	}
	guarded, err := pin.BatchGet(t.Context(), batch)
	requireNoError(t, err)
	results := guarded.GetResponse().GetResults()
	if len(results) != 3 || string(results[0].GetRecord().GetValue()) != "before" ||
		results[1].GetRecord() != nil || string(results[2].GetRecord().GetValue()) != "before" ||
		!bytes.Equal(guarded.GetResponse().GetReadView(), batch.Request.ReadView) {
		t.Fatalf("current BatchGet changed its snapshot or result order: %v", guarded)
	}
	next, err := machine.PinCurrentRead(t.Context(), batch)
	requireNoError(t, err)
	defer next.Close()
	if _, err := next.BatchGet(t.Context(), batch); !errors.Is(err, ErrReadView) {
		t.Fatalf("new snapshot accepted an old read view: %v", err)
	}
}

func TestCurrentPointReadRejectsBatchOverResponseBudget(t *testing.T) {
	machine := openTestMachine(t, t.TempDir())
	key := []byte("large")
	applyTestPut(t, machine, 1, "default", key, make([]byte, MaxValueBytes), 1)
	keys := make([][]byte, MaxPublicBytes/MaxValueBytes)
	for i := range keys {
		keys[i] = key
	}
	request := &cluster.BatchGetRequest{Target: machine.Target(), Request: &kv.BatchGetRequest{Keyspace: "default", Keys: keys}}
	pin, err := machine.PinCurrentRead(t.Context(), request)
	requireNoError(t, err)
	defer pin.Close()
	if got, err := pin.BatchGet(t.Context(), request); got != nil || !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized current batch returned partial results or wrong error: %v, %v", got != nil, err)
	}
}

func TestCurrentScanUsesPinnedPageAndReadView(t *testing.T) {
	machine := openTestMachine(t, t.TempDir())
	const keyspace = "zzz"
	keys := [][]byte{{'a'}, {'a', 0}, {'a', 0xff}, {0xff}}
	for i, key := range keys {
		applyTestPut(t, machine, uint64(i+1), keyspace, key, key, uint64(2*i+1))
	}
	applyTestPut(t, machine, 5, "default", keys[0], []byte("other Keyspace"), 9)
	request := &cluster.ScanRequest{
		Target: machine.Target(), Keyspace: keyspace, Limit: 1,
		PhysicalRange: &cluster.PhysicalKeyRange{Start: PhysicalPosition(keyspace, nil), End: KeyspaceEnd(keyspace)},
	}
	pin, err := machine.PinCurrentRead(t.Context(), request)
	requireNoError(t, err)
	defer pin.Close()
	first, err := pin.Scan(t.Context(), request)
	requireNoError(t, err)
	if len(first.GetRecords()) != 1 || !bytes.Equal(first.GetRecords()[0].GetKey(), keys[0]) ||
		!first.GetHasMore() || len(first.GetReadView()) == 0 {
		t.Fatalf("first current page = %v", first)
	}
	resume := proto.CloneOf(request)
	resume.PhysicalRange.Start = PhysicalPosition(keyspace, keys[0])
	resume.PhysicalAfterKey = resume.PhysicalRange.Start
	resume.ReadView = first.GetReadView()
	resume.Limit = uint32(len(keys) - 1)
	continuation, err := machine.PinCurrentRead(t.Context(), resume)
	requireNoError(t, err)
	defer continuation.Close()
	applyTestPut(t, machine, 6, keyspace, keys[1], []byte("new value"), 11)
	next, err := continuation.Scan(t.Context(), resume)
	requireNoError(t, err)
	if next.GetHasMore() || !bytes.Equal(next.GetReadView(), first.GetReadView()) || len(next.GetRecords()) != len(keys)-1 {
		t.Fatalf("current continuation changed its pinned page: %v", next)
	}
	for i, record := range next.GetRecords() {
		if !bytes.Equal(record.GetKey(), keys[i+1]) || !bytes.Equal(record.GetValue(), keys[i+1]) {
			t.Fatalf("continuation lost an ordered binary key or observed a later write: %v", next)
		}
	}
	stale, err := machine.PinCurrentRead(t.Context(), resume)
	requireNoError(t, err)
	defer stale.Close()
	if _, err := stale.Scan(t.Context(), resume); !errors.Is(err, ErrReadView) {
		t.Fatalf("new current page accepted the invalidated view: %v", err)
	}
	wrongAfter := proto.CloneOf(resume)
	wrongAfter.PhysicalAfterKey = PhysicalPosition("default", keys[0])
	if pin, err := machine.PinCurrentRead(t.Context(), wrongAfter); pin != nil || !errors.Is(err, ErrInvalid) {
		t.Fatalf("current page accepted a resume position outside its Keyspace: %v, %v", pin, err)
	}
}

func TestCurrentScanRetainsResponseBudgetAndContinuation(t *testing.T) {
	machine := openTestMachine(t, t.TempDir())
	value := make([]byte, MaxValueBytes)
	for i := range MaxPublicBytes / MaxValueBytes {
		applyTestPut(t, machine, uint64(i+1), "default", []byte{byte(i + 1)}, value, uint64(2*i+1))
	}
	request := &cluster.ScanRequest{
		Target: machine.Target(), Keyspace: "default", PhysicalRange: &cluster.PhysicalKeyRange{Start: PhysicalPosition("default", nil), End: KeyspaceEnd("default")},
	}
	pin, err := machine.PinCurrentRead(t.Context(), request)
	requireNoError(t, err)
	defer pin.Close()
	page, err := pin.Scan(t.Context(), request)
	requireNoError(t, err)
	if len(page.GetRecords()) != 7 || !page.GetHasMore() || proto.Size(page) > MaxPublicBytes {
		t.Fatalf("current page exceeded the encoded budget or lost its continuation: records=%d hasMore=%t bytes=%d",
			len(page.GetRecords()), page.GetHasMore(), proto.Size(page))
	}
	resume := proto.CloneOf(request)
	resume.PhysicalRange.Start = PhysicalPosition("default", page.GetRecords()[6].GetKey())
	resume.PhysicalAfterKey = resume.PhysicalRange.Start
	lastPin, err := machine.PinCurrentRead(t.Context(), resume)
	requireNoError(t, err)
	defer lastPin.Close()
	last, err := lastPin.Scan(t.Context(), resume)
	requireNoError(t, err)
	if len(last.GetRecords()) != 1 || !bytes.Equal(last.GetRecords()[0].GetKey(), []byte{8}) || last.GetHasMore() {
		t.Fatal("encoded budget continuation did not return the last record exactly once")
	}
}

func TestCurrentReadRejectsOldTargetAndMovedRange(t *testing.T) {
	machine := openTestMachine(t, t.TempDir())
	moved := []byte("moved")
	applyTestPut(t, machine, 1, "default", moved, []byte("before split"), 1)
	oldRequest := getRequest(machine, "default", moved)
	source := machine.Route()
	oldScan := &cluster.ScanRequest{Target: source.Target, Keyspace: "default",
		PhysicalRange: &cluster.PhysicalKeyRange{Start: PhysicalPosition("default", nil), End: KeyspaceEnd("default")},
	}
	beforeCut, err := machine.PinCurrentRead(t.Context(), oldScan)
	requireNoError(t, err)
	defer beforeCut.Close()
	step := &cluster.TopologyStep{
		Id: topologyID(machine, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT), Source: source,
		Assignment: &cluster.TopologyStep_Child{Child: &cluster.ShardRoute{
			Target: &cluster.ShardTarget{ShardId: 7, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: source.Target.ClusterIncarnation},
			Range:  &cluster.PhysicalKeyRange{Start: PhysicalPosition("default", moved)},
		}},
	}
	proof, err := machine.ProveSplit(t.Context(), step)
	requireNoError(t, err)
	applyTopologyTest(t, machine, 2, proof.Command)
	if pin, err := machine.PinCurrentRead(t.Context(), oldRequest); pin != nil || !errors.Is(err, ErrStaleTarget) {
		t.Fatalf("parent accepted the pre-split target: %v, %v", pin, err)
	}
	if pin, err := machine.PinCurrentRead(t.Context(), getRequest(machine, "default", moved)); pin != nil || !errors.Is(err, ErrWrongShard) {
		t.Fatalf("current parent target accepted the moved key: %v, %v", pin, err)
	}
	page, err := beforeCut.Scan(t.Context(), oldScan)
	requireNoError(t, err)
	if len(page.GetRecords()) != 1 || !bytes.Equal(page.GetRecords()[0].GetKey(), moved) {
		t.Fatalf("page pinned before the split lost its boundary record: %v", page)
	}
	if pin, err := machine.PinCurrentRead(t.Context(), oldScan); pin != nil || !errors.Is(err, ErrStaleTarget) {
		t.Fatalf("parent accepted a scan against the pre-split target: %v, %v", pin, err)
	}
	oldScan.Target = machine.Target()
	if pin, err := machine.PinCurrentRead(t.Context(), oldScan); pin != nil || !errors.Is(err, ErrWrongShard) {
		t.Fatalf("parent accepted a scan whose end covers the new child: %v, %v", pin, err)
	}
}

func TestCurrentPointReadFallsBackForAcknowledgedSecondary(t *testing.T) {
	primary := openTestMachine(t, t.TempDir())
	secondary := openTestMachine(t, t.TempDir())
	key := []byte("secondary")
	txn := transaction(primary, "default", []byte("primary"), 3)
	prepareTest(t, primary, 1, txn, [][]byte{txn.PrimaryKey, key}, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{put(txn.PrimaryKey, []byte("committed primary"))},
	})
	prepareTest(t, secondary, 1, txn, nil, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{put(key, []byte("committed secondary"))},
	})
	commit := &cluster.FinishPrimaryRequest{Target: primary.Target(), Transaction: txn,
		Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: 4}},
	}
	if status := finishTest(t, primary, 2, commit, false); status.GetCommitted() == nil {
		t.Fatalf("primary did not durably commit: %v", status)
	}
	request := getRequest(secondary, "default", key)
	// A read may start just before an applied intent is published to the hint.
	// Its exact snapshot check still sees the durable secondary intent.
	secondary.appliedIntents.Store(0)
	if pin, err := secondary.PinCurrentRead(t.Context(), request); pin != nil || !errors.Is(err, ErrReadIntentOverlap) {
		t.Fatalf("unresolved secondary was eligible for a current point read: %v, %v", pin, err)
	}
	primaryQuery := &cluster.GetPrimaryStatusRequest{Target: primary.Target(), Transaction: txn}
	primaryPin := pinTestRead(t, primary, 3, 6, primaryQuery)
	ctx := WithPrimaryResolver(t.Context(), func(ctx context.Context, _ *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
		result, err := primaryPin.PrimaryStatus(ctx, primaryQuery)
		return result.GetStatus(), err
	})
	read, err := pinTestRead(t, secondary, 2, 5, request).Get(ctx, request)
	requireNoError(t, err)
	if string(read.GetResponse().GetRecord().GetValue()) != "committed secondary" || len(read.GetResponse().GetReadView()) != 0 {
		t.Fatalf("timestamped fallback read the wrong committed state: %v", read)
	}
	scan := &cluster.ScanRequest{Target: secondary.Target(), Keyspace: "default",
		PhysicalRange: &cluster.PhysicalKeyRange{Start: PhysicalPosition("default", nil), End: KeyspaceEnd("default")},
	}
	if pin, err := secondary.PinCurrentRead(t.Context(), scan); pin != nil || !errors.Is(err, ErrReadIntentOverlap) {
		t.Fatalf("current page could skip the intent-only key: %v, %v", pin, err)
	}
	page, err := pinTestRead(t, secondary, 3, 7, scan).Scan(ctx, scan)
	requireNoError(t, err)
	if len(page.GetRecords()) != 1 || !bytes.Equal(page.GetRecords()[0].GetKey(), key) ||
		string(page.GetRecords()[0].GetValue()) != "committed secondary" || page.GetHasMore() || len(page.GetReadView()) != 0 {
		t.Fatalf("timestamped Scan skipped or misreported an acknowledged secondary-only key: %v", page)
	}
}

func TestAppliedIntentHintFollowsDurableState(t *testing.T) {
	dir := t.TempDir()
	machine := openTestMachine(t, dir)
	key := []byte("secondary")
	txn := transaction(machine, "default", []byte("primary"), 3)
	prepareTest(t, machine, 1, txn, nil, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{put(key, []byte("pending"))},
	})
	if count := machine.AppliedIntents(); count != 1 {
		t.Fatalf("prewrite published %d intents", count)
	}
	snapshot, err := machine.Snapshot(1)
	requireNoError(t, err)
	requireNoError(t, machine.Close())
	machine = openTestMachine(t, dir)
	if count := machine.AppliedIntents(); count != 1 {
		t.Fatalf("reopen reported %d durable intents", count)
	}
	restored := openTestMachine(t, t.TempDir())
	if err := restored.Restore(1, snapshot[:len(snapshot)-1]); err == nil || restored.AppliedIntents() != 0 {
		t.Fatalf("failed restore published an intent count: %d, %v", restored.AppliedIntents(), err)
	}
	requireNoError(t, restored.Restore(1, snapshot))
	if count := restored.AppliedIntents(); count != 1 {
		t.Fatalf("restore reported %d durable intents", count)
	}
	resolution, err := ResolveCommand(&cluster.ResolveLocksRequest{
		Target: restored.Target(), Transaction: txn, Keys: [][]byte{key},
	}, abortedStatus())
	requireNoError(t, err)
	applyTopologyTest(t, restored, 2, resolution)
	if count := restored.AppliedIntents(); count != 0 {
		t.Fatalf("rollback published %d intents", count)
	}
}

func TestConcurrentApplyBatchAndPinCurrentRead(t *testing.T) {
	machine := openTestMachine(t, t.TempDir())
	hotKey := []byte("hot")
	intentKey := []byte("intent-key")
	applyTestPut(t, machine, 1, "default", hotKey, []byte("v-0"), 1)

	stopReaders := make(chan struct{})
	errCh := make(chan error, 16)
	var readersWG sync.WaitGroup
	for r := range 8 {
		readersWG.Add(1)
		go func(readerID int) {
			defer readersWG.Done()
			var lastView []byte
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				key := hotKey
				if readerID%2 == 1 {
					key = intentKey
				}
				req := getRequest(machine, "default", key)
				if readerID == 0 && len(lastView) != 0 {
					req.Request.ReadView = lastView
				}
				pin, err := machine.PinCurrentRead(t.Context(), req)
				if errors.Is(err, ErrReadIntentOverlap) {
					continue
				}
				if err != nil {
					errCh <- fmt.Errorf("PinCurrentRead: %w", err)
					return
				}
				if pin == nil {
					lastView = nil
					continue
				}
				resp, err := pin.Get(t.Context(), req)
				_ = pin.Close()
				if errors.Is(err, ErrReadView) {
					lastView = nil
					continue
				}
				if err != nil {
					errCh <- fmt.Errorf("ReadPin.Get: %w", err)
					return
				}
				if key := req.Request.Key; bytes.Equal(key, intentKey) && resp.GetResponse().GetRecord() != nil &&
					bytes.Equal(resp.GetResponse().GetRecord().GetValue(), []byte("uncommitted")) {
					errCh <- errors.New("current read observed uncommitted intent")
					return
				}
				if readerID == 0 {
					lastView = resp.GetResponse().GetReadView()
				}
			}
		}(r)
	}

	nextIndex := uint64(2)
	nextTS := uint64(3)
	for batchNum := range 40 {
		entries := make([]BatchEntry, 0, 8)
		for j := range 6 {
			cmd, err := ApplyCommand(singlePut(machine, "default", hotKey, fmt.Appendf(nil, "v-%d-%d", batchNum, j), nextTS), nextTS+1)
			requireNoError(t, err)
			entries = append(entries, BatchEntry{Index: nextIndex, Data: cmd})
			nextIndex++
			nextTS += 2
		}
		txn := transaction(machine, "default", []byte("primary"), nextTS)
		nextTS += 2
		prep, err := PrewriteCommand(&cluster.PrewriteRequest{
			Target: machine.Target(), Transaction: txn,
			WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(intentKey, []byte("uncommitted"))}},
		})
		requireNoError(t, err)
		res, err := ResolveCommand(&cluster.ResolveLocksRequest{
			Target: machine.Target(), Transaction: txn, Keys: [][]byte{intentKey},
		}, abortedStatus())
		requireNoError(t, err)
		if batchNum%2 == 0 {
			entries = append(entries, BatchEntry{Index: nextIndex, Data: prep})
			nextIndex++
			if _, err := machine.ApplyBatch(entries); err != nil {
				close(stopReaders)
				readersWG.Wait()
				t.Fatalf("ApplyBatch prepare: %v", err)
			}
			if _, err := machine.ApplyBatch([]BatchEntry{{Index: nextIndex, Data: res}}); err != nil {
				close(stopReaders)
				readersWG.Wait()
				t.Fatalf("ApplyBatch resolve: %v", err)
			}
			nextIndex++
		} else {
			entries = append(entries,
				BatchEntry{Index: nextIndex, Data: prep},
				BatchEntry{Index: nextIndex + 1, Data: res},
			)
			nextIndex += 2
			if _, err := machine.ApplyBatch(entries); err != nil {
				close(stopReaders)
				readersWG.Wait()
				t.Fatalf("ApplyBatch combined: %v", err)
			}
		}
	}

	close(stopReaders)
	readersWG.Wait()
	select {
	case err := <-errCh:
		t.Fatal(err)
	default:
	}
}
