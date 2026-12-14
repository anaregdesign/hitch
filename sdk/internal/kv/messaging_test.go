package kv

import (
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"testing"
)

func TestMessagingPartitionOrdinalAndAnchor(t *testing.T) {
	put := func(k string) *pb.Mutation {
		return &pb.Mutation{Key: []byte(k), Operation: &pb.Mutation_PutValue{PutValue: []byte("value")}}
	}
	a, b := put("a"), put("b")
	in := &pb.ApplyRequest{Keyspace: "shop", Mutations: []*pb.Mutation{b, a}, Publications: []*pb.Publication{{TopicId: "one", Key: b.Key}, {TopicId: "one", Key: a.Key}, {TopicId: "two", Key: b.Key}}}
	keys, err := applyKeys(in)
	if err != nil {
		t.Fatal(err)
	}
	tx := transactionKeys(in, keys)
	if len(tx[0].mutation.Publications) != 1 || tx[0].mutation.Publications[0].Ordinal != 1 || len(tx[1].mutation.Publications) != 2 || tx[1].mutation.Publications[1].Ordinal != 2 {
		t.Fatalf("lost cross-shard ordinal: %v", tx)
	}
	if len(a.Publications) != 0 || len(b.Publications) != 0 || in.Publications[1].Ordinal != 0 {
		t.Fatal("input mutated")
	}
	in.Publications[1].Key = []byte("c")
	if _, err := applyKeys(in); err == nil {
		t.Fatal("missing mutation accepted")
	}
}
