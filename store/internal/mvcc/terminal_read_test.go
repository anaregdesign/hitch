package mvcc

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func TestReadIntentCollectionRespectsScopeAndBounds(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	keys := make([][]byte, 9)
	refs := make([]*cluster.TxnRef, len(keys))
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("b/%02d", i))
		refs[i] = transaction(m, "default", []byte(fmt.Sprintf("p/%02d", i)), uint64(10+i))
		prepareTest(t, m, uint64(i+1), refs[i], nil, &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{put(keys[i], []byte("locked"))},
		})
	}
	scope := &cluster.ScanRequest{Target: m.Target(), Keyspace: "default", Limit: 1, PhysicalRange: &cluster.PhysicalKeyRange{
		Start: PhysicalPosition("default", keys[0]), End: PhysicalPosition("default", append(bytes.Clone(keys[8]), 0)),
	}}
	if pin, err := m.PinCurrentReadWithIntents(t.Context(), scope); pin != nil || err != ErrReadIntentOverlap || len(m.currentPins) != 0 {
		t.Fatalf("nine transactions were collected or leaked the pin: %v, %v", pin, err)
	}
	scope.PhysicalAfterKey = PhysicalPosition("default", keys[0])
	pin, err := m.PinCurrentReadWithIntents(t.Context(), scope)
	var details *ReadIntentOverlap
	if pin != nil || !errors.As(err, &details) || len(details.Intents) != 8 || len(m.currentPins) != 0 {
		t.Fatalf("wrong exclusive-cursor population: %v, %v", pin, err)
	}
	for i, group := range details.Intents {
		if !proto.Equal(group.Transaction, refs[i+1]) || len(group.Keys) != 1 || !bytes.Equal(group.Keys[0], keys[i+1]) {
			t.Fatalf("unexpected scope %d: %+v", i, group)
		}
	}
	batch := &cluster.BatchGetRequest{Target: m.Target(), Request: &kv.BatchGetRequest{Keyspace: "default", Keys: [][]byte{keys[4], keys[4]}}}
	if pin, err := m.PinCurrentReadWithIntents(t.Context(), batch); pin != nil || !errors.As(err, &details) ||
		len(details.Intents) != 1 || len(details.Intents[0].Keys) != 1 {
		t.Fatalf("duplicated BatchGet keys did not create a single resolution key: %v, %v", pin, err)
	}
	pk := []byte("primary-here")
	ref := transaction(m, "default", pk, 40)
	prepareTest(t, m, 10, ref, [][]byte{pk}, &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(pk, nil)}})
	if pin, err := m.PinCurrentReadWithIntents(t.Context(), getRequest(m, "default", pk)); pin != nil || err != ErrReadIntentOverlap {
		t.Fatalf("a primary was admitted to terminal secondary resolution: %v, %v", pin, err)
	}
}

func TestReadIntentCollectionRejectsTooManyKeysForOneTransaction(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	txn := transaction(m, "default", []byte("z/primary"), 10)
	var set cluster.TxnWriteSet
	for i := range MaxOperations + 1 {
		set.Mutations = append(set.Mutations, put([]byte(fmt.Sprintf("k/%03d", i)), []byte("value")))
	}
	prepareTest(t, m, 1, txn, nil, &cluster.TxnWriteSet{Mutations: set.Mutations[:MaxOperations]})
	prepareTest(t, m, 2, txn, nil, &cluster.TxnWriteSet{Mutations: set.Mutations[MaxOperations:]})
	read := &cluster.ScanRequest{Target: m.Target(), Keyspace: "default", Limit: 1, PhysicalRange: &cluster.PhysicalKeyRange{
		Start: PhysicalPosition("default", []byte("k")), End: PhysicalPosition("default", []byte("l")),
	}}
	if pin, err := m.PinCurrentReadWithIntents(t.Context(), read); pin != nil || err != ErrReadIntentOverlap || len(m.currentPins) != 0 {
		t.Fatalf("oversized transaction was collected or kept the pin open: %v, %v", pin, err)
	}
}
