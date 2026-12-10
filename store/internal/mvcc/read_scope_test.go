package mvcc

import (
	"bytes"
	"context"
	"errors"
	"math"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func TestCurrentReadSeparatesUnrelatedIntentsAndReadViewEligibility(t *testing.T) {
	machine := openTestMachine(t, t.TempDir())
	key := []byte("record")
	applyTestPut(t, machine, 1, "default", key, []byte("current"), 1)
	request := getRequest(machine, "default", key)
	quiet, err := machine.PinCurrentRead(t.Context(), request)
	requireNoError(t, err)
	defer quiet.Close()
	previous, err := quiet.Get(t.Context(), request)
	requireNoError(t, err)
	prepareTest(t, machine, 2, transaction(machine, "secondary", []byte("remote"), 3), nil, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{put(key, []byte("other Keyspace"))},
	})
	prepareTest(t, machine, 3, transaction(machine, "default", []byte("remote"), 5), nil, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{put([]byte("separate"), []byte("pending"))},
	})

	point, err := machine.PinCurrentRead(t.Context(), request)
	requireNoError(t, err)
	defer point.Close()
	got, err := point.Get(t.Context(), request)
	requireNoError(t, err)
	if !point.HasUnrelatedIntents() || string(got.GetResponse().GetRecord().GetValue()) != "current" ||
		len(got.GetResponse().GetReadView()) != 0 {
		t.Fatalf("unrelated locks changed the point result or certified a view: %v", got)
	}

	batch := &cluster.BatchGetRequest{Target: machine.Target(), Request: &kv.BatchGetRequest{
		Keyspace: "default", Keys: [][]byte{key, []byte("missing"), key},
	}}
	multi, err := machine.PinCurrentRead(t.Context(), batch)
	requireNoError(t, err)
	defer multi.Close()
	result, err := multi.BatchGet(t.Context(), batch)
	requireNoError(t, err)
	results := result.GetResponse().GetResults()
	if !multi.HasUnrelatedIntents() || len(results) != 3 ||
		string(results[0].GetRecord().GetValue()) != "current" || results[1].GetRecord() != nil ||
		!proto.Equal(results[0], results[2]) || len(result.GetResponse().GetReadView()) != 0 {
		t.Fatalf("unrelated locks changed the exact BatchGet or certified a view: %v", result)
	}
	lockedBatch := proto.CloneOf(batch)
	lockedBatch.Request.Keys = append(lockedBatch.Request.Keys, []byte("separate"))
	if pin, err := machine.PinCurrentRead(t.Context(), lockedBatch); pin != nil || !errors.Is(err, ErrReadIntentOverlap) {
		t.Fatalf("BatchGet accepted an intent-only member: %v, %v", pin, err)
	}

	guarded := proto.CloneOf(request)
	guarded.Request.ReadView = previous.GetResponse().GetReadView()
	if len(guarded.Request.ReadView) == 0 {
		t.Fatal("quiet read issued no view")
	}
	if pin, err := machine.PinCurrentRead(t.Context(), guarded); pin != nil || err != nil {
		t.Fatalf("a previously valid guard skipped the fence on a shard with unrelated intents: %v, %v", pin, err)
	}
	fenced := pinTestRead(t, machine, 4, 7, guarded)
	if _, err := fenced.Get(t.Context(), guarded); !errors.Is(err, ErrReadView) {
		t.Fatalf("fenced read did not reject the uncertifiable view: %v", err)
	}
}

func TestCurrentScanTestsExactLockIntervalOfItsSnapshot(t *testing.T) {
	machine := openTestMachine(t, t.TempDir())
	const keyspace = "zzz"
	applyTestPut(t, machine, 1, keyspace, []byte("b"), []byte("visible"), 1)
	prepareTest(t, machine, 2, transaction(machine, keyspace, []byte("remote"), 3), nil, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{put([]byte("a"), []byte("after-key lock")), put([]byte("c"), []byte("end lock"))},
	})
	prepareTest(t, machine, 3, transaction(machine, "default", []byte("remote"), 5), nil, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{put([]byte("b"), []byte("other Keyspace"))},
	})
	query := &cluster.ScanRequest{Target: machine.Target(), Keyspace: keyspace,
		PhysicalRange:    &cluster.PhysicalKeyRange{Start: PhysicalPosition(keyspace, []byte("a")), End: PhysicalPosition(keyspace, []byte("c"))},
		PhysicalAfterKey: PhysicalPosition(keyspace, []byte("a")),
	}
	pin, err := machine.PinCurrentRead(t.Context(), query)
	requireNoError(t, err)
	defer pin.Close()
	if !pin.HasUnrelatedIntents() {
		t.Fatal("scope did not remember that the shard contained unrelated locks")
	}
	includingLower := proto.CloneOf(query)
	includingLower.PhysicalAfterKey = nil
	includingUpper := proto.CloneOf(query)
	includingUpper.PhysicalRange.End = KeyspaceEnd(keyspace)
	for _, request := range []*cluster.ScanRequest{includingLower, includingUpper} {
		if scope, err := machine.PinCurrentRead(t.Context(), request); scope != nil || !errors.Is(err, ErrReadIntentOverlap) {
			t.Fatalf("scan ignored an intent on a now-included boundary: %v, %v", scope, err)
		}
	}
	if _, err := pin.Scan(t.Context(), includingLower); err == nil {
		t.Fatal("a certified scope was reused for a different request")
	}

	// A prefix extension is strictly after the exclusive cursor and can
	// create an intent-only key. The old snapshot remains eligible.
	prepareTest(t, machine, 4, transaction(machine, keyspace, []byte("remote"), 7), nil, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{put([]byte{'a', 0}, []byte("prefix extension"))},
	})
	page, err := pin.Scan(t.Context(), query)
	requireNoError(t, err)
	if len(page.GetRecords()) != 1 || !bytes.Equal(page.GetRecords()[0].GetKey(), []byte("b")) ||
		page.GetHasMore() || len(page.GetReadView()) != 0 {
		t.Fatalf("an unrelated lock or later intent changed the pinned page: %v", page)
	}
	if scope, err := machine.PinCurrentRead(t.Context(), query); scope != nil || !errors.Is(err, ErrReadIntentOverlap) {
		t.Fatalf("new scan pin missed the intent-only binary extension: %v, %v", scope, err)
	}
}

func TestCurrentReadFencesOverlappingDeleteBeforeResolving(t *testing.T) {
	machine := openTestMachine(t, t.TempDir())
	key := []byte("record")
	applyTestPut(t, machine, 1, "default", key, []byte("before"), 1)
	prepareTest(t, machine, 2, transaction(machine, "default", []byte("remote"), 3), nil, &cluster.TxnWriteSet{
		Mutations: []*kv.Mutation{{Key: key, Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}}}},
	})
	query := getRequest(machine, "default", key)
	if pin, err := machine.PinCurrentRead(t.Context(), query); pin != nil || !errors.Is(err, ErrReadIntentOverlap) {
		t.Fatalf("current read ignored an unresolved delete: %v, %v", pin, err)
	}
	calls := 0
	ctx := WithPrimaryResolver(t.Context(), func(context.Context, *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
		calls++
		return committedStatus(5), nil
	})
	fenced := pinTestRead(t, machine, 3, 4, query)
	old, err := fenced.Get(ctx, query)
	requireNoError(t, err)
	if string(old.GetResponse().GetRecord().GetValue()) != "before" || len(old.GetResponse().GetReadView()) != 0 {
		t.Fatalf("fenced read before delete commit lost the previous value: %v", old)
	}
	// Even a fenced max-timestamp pin must resolve the intent. Its numeric
	// timestamp does not grant the intent-free current-read certificate.
	maximum := pinTestRead(t, machine, 4, math.MaxUint64, query)
	deleted, err := maximum.Get(ctx, query)
	requireNoError(t, err)
	if deleted.GetResponse().GetRecord() != nil || calls != 1 {
		t.Fatalf("fenced read later than the delete did not apply its decision: %v, primary calls=%d", deleted, calls)
	}
}
