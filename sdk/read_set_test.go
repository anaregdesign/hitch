package sdk

import (
	"bytes"
	"errors"
	"testing"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

func TestReadSetLowersPresentAndAbsentObservationsDeterministically(t *testing.T) {
	rs := NewReadSet()
	keyA := []byte("acct/a")
	revA := []byte("inc-00000001")
	keyB := []byte("acct/b")
	keyC := []byte("acct/c")
	revC := []byte("inc-00000009")

	if err := rs.ObserveGet(keyA, &pb.GetResponse{
		Record: &pb.Record{Key: keyA, Value: []byte("100"), Revision: revA},
	}); err != nil {
		t.Fatalf("ObserveGet(keyA): %v", err)
	}
	if err := rs.ObserveAbsent(keyB); err != nil {
		t.Fatalf("ObserveAbsent(keyB): %v", err)
	}
	if err := rs.ObserveBatchGet([][]byte{keyA, keyB, keyC}, &pb.BatchGetResponse{
		Results: []*pb.BatchGetResult{
			{Record: &pb.Record{Key: keyA, Value: []byte("100"), Revision: revA}},
			{},
			{Record: &pb.Record{Key: keyC, Value: []byte("200"), Revision: revC}},
		},
	}); err != nil {
		t.Fatalf("idempotent ObserveBatchGet: %v", err)
	}

	// Mutating caller buffers after Observe must not mutate the ReadSet.
	keyA[0] = 'X'
	revA[0] = 'X'

	if rs.Len() != 3 {
		t.Fatalf("ReadSet.Len() = %d, want 3", rs.Len())
	}
	req := rs.ApplyRequest(PutMutation([]byte("acct/b"), []byte("new")))
	if len(req.Checks) != 3 || len(req.Mutations) != 1 {
		t.Fatalf("ApplyRequest checks=%d mutations=%d, want 3 and 1", len(req.Checks), len(req.Mutations))
	}
	if !bytes.Equal(req.Checks[0].GetKey(), []byte("acct/a")) || !bytes.Equal(req.Checks[0].GetRevision(), []byte("inc-00000001")) {
		t.Fatalf("check[0] = %v, want acct/a @ inc-00000001", req.Checks[0])
	}
	if !bytes.Equal(req.Checks[1].GetKey(), []byte("acct/b")) || req.Checks[1].GetExistence() != pb.Existence_EXISTENCE_ABSENT {
		t.Fatalf("check[1] = %v, want acct/b EXISTENCE_ABSENT", req.Checks[1])
	}
	if !bytes.Equal(req.Checks[2].GetKey(), []byte("acct/c")) || !bytes.Equal(req.Checks[2].GetRevision(), revC) {
		t.Fatalf("check[2] = %v, want acct/c @ %q", req.Checks[2], revC)
	}
}

func TestReadSetRejectsConflictingAndMalformedObservations(t *testing.T) {
	rs := NewReadSet()
	if err := rs.Observe([]byte("k"), &pb.Record{Key: []byte("k"), Revision: []byte("r1")}); err != nil {
		t.Fatal(err)
	}
	err := rs.Observe([]byte("k"), &pb.Record{Key: []byte("k"), Revision: []byte("r2")})
	if !errors.Is(err, ErrReadSetConflict) || connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("revision mismatch err = %v, want ErrReadSetConflict InvalidArgument", err)
	}
	err = rs.ObserveAbsent([]byte("k"))
	if !errors.Is(err, ErrReadSetConflict) {
		t.Fatalf("present->absent mismatch err = %v, want ErrReadSetConflict", err)
	}
	if err := rs.Observe(nil, nil); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("empty key err = %v, want InvalidArgument", err)
	}
	if err := rs.Observe([]byte("missing-rev"), &pb.Record{Key: []byte("missing-rev")}); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("empty revision err = %v, want InvalidArgument", err)
	}
	if err := rs.ObserveBatchGetResults([][]byte{[]byte("a")}, nil); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("mismatched BatchGet length err = %v, want InvalidArgument", err)
	}
}
