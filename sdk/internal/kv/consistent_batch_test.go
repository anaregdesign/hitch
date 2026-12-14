package kv

import (
	"bytes"
	"context"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func TestBatchGetValidatesCrossShardObservationsAndMisses(t *testing.T) {
	split := physicalPosition("a", []byte("m"))
	routes := []*cluster.ShardRoute{makeRoute(2, nil, split), makeRoute(3, split, nil)}
	count := 0
	store := batchGetFixtureStore{batchGet: func(_ context.Context, req *cluster.BatchGetRequest) (*cluster.BatchGetResponse, error) {
		r := &pb.BatchGetResult{}
		key := req.Request.Keys[0]
		if key[0] == 'z' {
			r.Record = &pb.Record{Key: key, Revision: []byte{byte(1 + count)}, Value: []byte{byte(count)}}
		}
		return &cluster.BatchGetResponse{Response: &pb.BatchGetResponse{Results: []*pb.BatchGetResult{r}}}, nil
	}}
	h := Coordinator{routes: testRouter{shardRoutes: routes, store: store}}
	h.applyTwoPhase = func(_ context.Context, req *pb.ApplyRequest, _ bool) (*pb.ApplyResponse, error) {
		if len(req.Mutations) != 0 || len(req.Checks) != 2 || req.Checks[1].GetExistence() != pb.Existence_EXISTENCE_ABSENT ||
			!bytes.Equal(req.Checks[0].GetRevision(), []byte{byte(count + 1)}) {
			t.Fatalf("bad guards: %v", req)
		}
		count++
		if count == 1 {
			return &pb.ApplyResponse{Result: &pb.ApplyResponse_ConditionFailed{ConditionFailed: &pb.ConditionFailed{}}}, nil
		}
		return &pb.ApplyResponse{Result: &pb.ApplyResponse_Applied{Applied: &pb.Applied{}}}, nil
	}
	args := &pb.BatchGetRequest{Keyspace: "a", Keys: [][]byte{[]byte("z"), []byte("a"), []byte("z")}}
	resp, err := h.BatchGet(t.Context(), args)
	if err != nil || count != 2 || len(resp.Results) != 3 || resp.Results[1].Record != nil ||
		resp.Results[0].Record.Value[0] != 1 || resp.Results[0].Record == resp.Results[2].Record {
		t.Fatalf("mixed read %v: %v", resp, err)
	}
	raw, err := h.BatchGetRaw(t.Context(), args)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Release()
	got := new(pb.BatchGetResponse)
	if err := proto.Unmarshal(raw.Bytes(), got); err != nil || count != 3 || len(got.Results) != 3 || got.Results[0].Record.Value[0] != 2 {
		t.Fatalf("%v, %v", got, err)
	}
	args.ReadView = []byte{1}
	if _, err = h.BatchGet(t.Context(), args); failureOf(err) == nil || failureOf(err).Code != CodeAborted || count != 3 {
		t.Fatalf("unexpected validation %v", err)
	}
}

func TestScanEmptyPageResumesPastInvisibleCandidate(t *testing.T) {
	route := makeRoute(2, nil, nil)
	pos := physicalPosition("a", []byte("key"))
	s := scanStore{scan: func(req *cluster.ScanRequest) *cluster.ScanResponse {
		if req.PhysicalAfterKey != nil {
			if !bytes.Equal(req.PhysicalAfterKey, pos) {
				t.Errorf("wrong position %x", req.PhysicalAfterKey)
			}
			return &cluster.ScanResponse{Records: []*pb.Record{{Key: []byte("next")}}}
		}
		return &cluster.ScanResponse{HasMore: true, PhysicalAfterKey: pos}
	}}
	h := Coordinator{routes: testRouter{shardRoutes: []*cluster.ShardRoute{route}, store: s}}
	first, err := h.Scan(t.Context(), &pb.ScanRequest{Keyspace: "a"})
	if err != nil || len(first.Records) > 0 || len(first.NextPageToken) == 0 {
		t.Fatalf("first %v %v", first, err)
	}
	next, err := h.Scan(t.Context(), &pb.ScanRequest{Keyspace: "a", PageToken: first.NextPageToken})
	if err != nil || len(next.Records) != 1 || len(next.NextPageToken) > 0 {
		t.Fatalf("next %v %v", next, err)
	}
}
