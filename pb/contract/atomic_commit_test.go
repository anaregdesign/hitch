package contract

import (
	"bytes"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func TestSecondaryReceipt(t *testing.T) {
	put := func(k, v string) *kv.Mutation {
		return &kv.Mutation{Key: []byte(k), Operation: &kv.Mutation_PutValue{PutValue: []byte(v)}}
	}
	txn := &cluster.TxnRef{Keyspace: "shop", PrimaryKey: []byte("a"), StartTs: 5, ClusterIncarnation: []byte("active"), CoordinatorId: "app"}
	primary, secondary := put("a", ""), put("z", "data")
	digest := PutDigest(primary)
	r := SecondaryReceipt(txn, digest, secondary, 7)
	if !CheckSecondaryReceipt(txn, primary, r) || !proto.Equal(r, SecondaryReceipt(proto.CloneOf(txn), digest, secondary, 7)) {
		t.Fatal("valid receipt lost")
	}
	if CheckSecondaryReceipt(txn, put("a", "different"), r) || CheckSecondaryReceipt(txn, primary, nil) ||
		SecondaryReceipt(txn, digest, primary, 7) != nil || SecondaryReceipt(txn, digest, secondary, 5) != nil ||
		SecondaryReceipt(nil, digest, secondary, 7) != nil || SecondaryReceipt(txn, nil, secondary, 7) != nil ||
		SecondaryReceipt(txn, digest, nil, 7) != nil || PutDigest(&kv.Mutation{Key: []byte("a")}) != nil ||
		bytes.Equal(PutDigest(put("a", "bc")), PutDigest(put("ab", "c"))) {
		t.Fatal("invalid receipt input accepted")
	}
	for _, change := range []func(*cluster.SecondaryReceipt){
		func(r *cluster.SecondaryReceipt) { r.MinCommitTs++ },
		func(r *cluster.SecondaryReceipt) { r.SecondaryKey = []byte("y") },
		func(r *cluster.SecondaryReceipt) { r.SecondaryPutDigest[0] ^= 1 },
		func(r *cluster.SecondaryReceipt) { r.Binding[0] ^= 1 },
	} {
		changed := proto.CloneOf(r)
		change(changed)
		if CheckSecondaryReceipt(txn, primary, changed) {
			t.Fatal("changed receipt accepted")
		}
	}
	for _, change := range []func(*cluster.TxnRef){
		func(t *cluster.TxnRef) { t.StartTs++ },
		func(t *cluster.TxnRef) { t.Keyspace = "other" },
		func(t *cluster.TxnRef) { t.CoordinatorId = "other" },
		func(t *cluster.TxnRef) { t.ClusterIncarnation = []byte("other") },
		func(t *cluster.TxnRef) { t.OperationId = []byte("prepared") },
	} {
		changed := proto.CloneOf(txn)
		change(changed)
		if CheckSecondaryReceipt(changed, primary, r) {
			t.Fatal("changed attempt accepted")
		}
	}
}
