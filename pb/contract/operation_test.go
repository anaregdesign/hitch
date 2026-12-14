package contract

import (
	"bytes"
	"testing"

	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func TestOperationIdentityScopes(t *testing.T) {
	body := &kv.ApplyRequest{Keyspace: "a", Mutations: []*kv.Mutation{{Key: []byte("k"), Operation: &kv.Mutation_PutValue{PutValue: []byte("v")}}}}
	epoch := []byte("epoch")
	id, e := NewOperationID(body, "subject", epoch, 1000, 37)
	if e != nil {
		t.Fatal(e)
	}
	body.OperationId = id
	if !CheckOperationID(body, "subject", epoch, id) || CheckOperationID(body, "other", epoch, id) || CheckOperationID(body, "subject", []byte("restore"), id) {
		t.Fatal("authentication or restore binding changed")
	}
	clone := proto.CloneOf(body)
	clone.Mutations[0].Key[0] = 'z'
	if CheckOperationID(clone, "subject", epoch, id) {
		t.Fatal("redirected primary accepted")
	}
	clone = proto.CloneOf(body)
	clone.Keyspace = "b"
	if CheckOperationID(clone, "subject", epoch, id) {
		t.Fatal("different keyspace accepted")
	}
	for i := range id {
		corrupt := bytes.Clone(id)
		corrupt[i] ^= 1
		if CheckOperationID(body, "subject", epoch, corrupt) || CheckOperationID(body, "subject", epoch, id[:i]) {
			t.Fatalf("malformed ID accepted at %d", i)
		}
	}
}
