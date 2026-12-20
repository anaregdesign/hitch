package kv

import (
	"bytes"
	"context"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

type rawFixtureStore struct {
	Replica
	getRaw      func(*cluster.GetRequest) (*RawBuffer, error)
	batchGetRaw func(*cluster.BatchGetRequest) (*RawBuffer, error)
	scanRaw     func(*cluster.ScanRequest) (*RawBuffer, error)
	get         func(*cluster.GetRequest) (*cluster.GetResponse, error)
	batchGet    func(*cluster.BatchGetRequest) (*cluster.BatchGetResponse, error)
	scan        func(*cluster.ScanRequest) (*cluster.ScanResponse, error)
}

func (s rawFixtureStore) Get(_ context.Context, req *cluster.GetRequest) (*cluster.GetResponse, error) {
	return s.get(req)
}

func (s rawFixtureStore) BatchGet(_ context.Context, req *cluster.BatchGetRequest) (*cluster.BatchGetResponse, error) {
	return s.batchGet(req)
}

func (s rawFixtureStore) Scan(_ context.Context, req *cluster.ScanRequest) (*cluster.ScanResponse, error) {
	return s.scan(req)
}

func (s rawFixtureStore) GetRaw(_ context.Context, req *cluster.GetRequest) (*RawBuffer, error) {
	if s.getRaw != nil {
		return s.getRaw(req)
	}
	reply, err := s.get(req)
	if err != nil {
		return nil, err
	}
	return marshalProtoToRawBuffer(reply)
}

func (s rawFixtureStore) BatchGetRaw(_ context.Context, req *cluster.BatchGetRequest) (*RawBuffer, error) {
	if s.batchGetRaw != nil {
		return s.batchGetRaw(req)
	}
	reply, err := s.batchGet(req)
	if err != nil {
		return nil, err
	}
	return marshalProtoToRawBuffer(reply)
}

func (s rawFixtureStore) ScanRaw(_ context.Context, req *cluster.ScanRequest) (*RawBuffer, error) {
	if s.scanRaw != nil {
		return s.scanRaw(req)
	}
	reply, err := s.scan(req)
	if err != nil {
		return nil, err
	}
	return marshalProtoToRawBuffer(reply)
}

func TestRawBufferSlicePreservesBackingCapacityAndIdempotentRelease(t *testing.T) {
	buf := AcquireRawBuffer(128)
	initialCap := cap(buf.buf)
	if initialCap < minPooledCodecBufferCap {
		t.Fatalf("initial cap = %d, want >= %d", initialCap, minPooledCodecBufferCap)
	}
	buf.Append([]byte{0x0a, 0x03, 'a', 'b', 'c', 0x12, 0x01, 'z'})
	buf.Slice(2, 5)
	if !bytes.Equal(buf.Bytes(), []byte("abc")) {
		t.Fatalf("sliced bytes = %q, want abc", buf.Bytes())
	}
	if view := buf.Bytes(); cap(view) != len(view) {
		t.Fatalf("visible capacity %d exceeds response size %d", cap(view), len(view))
	}
	if cap(buf.buf) != initialCap {
		t.Fatalf("backing cap changed after Slice: got %d, want %d", cap(buf.buf), initialCap)
	}
	buf.Release()
	buf.Release() // idempotent second release
}

func TestGetRawAndBatchGetRawMatchDecodedResponsesAndRejectInvalidWire(t *testing.T) {
	route := makeRoute(2, nil, nil)
	store := rawFixtureStore{
		get: func(req *cluster.GetRequest) (*cluster.GetResponse, error) {
			if string(req.Request.Key) == "missing" {
				return &cluster.GetResponse{Response: &pb.GetResponse{ReadView: []byte("rv-miss")}}, nil
			}
			if string(req.Request.Key) == "bare-miss" {
				return &cluster.GetResponse{Response: &pb.GetResponse{}}, nil
			}
			return &cluster.GetResponse{
				Response: &pb.GetResponse{
					Record:   &pb.Record{Key: req.Request.Key, Value: []byte("val-1"), Revision: []byte("rev-1")},
					ReadView: []byte("rv-hit"),
				},
			}, nil
		},
		batchGet: func(req *cluster.BatchGetRequest) (*cluster.BatchGetResponse, error) {
			results := make([]*pb.BatchGetResult, len(req.Request.Keys))
			for i, k := range req.Request.Keys {
				if i%2 == 0 {
					results[i] = &pb.BatchGetResult{
						Record: &pb.Record{Key: k, Value: append([]byte("v:"), k...), Revision: []byte("r1")},
					}
				} else {
					results[i] = &pb.BatchGetResult{}
				}
			}
			return &cluster.BatchGetResponse{
				Response: &pb.BatchGetResponse{
					Results:  results,
					ReadView: []byte("rv-batch"),
				},
			}, nil
		},
	}
	coord := &Coordinator{routes: testRouter{shardRoutes: []*cluster.ShardRoute{route}, store: store}}

	for _, keyspaceName := range []string{"default", "a"} {
		for _, key := range []string{"hit", "missing", "bare-miss"} {
			req := &pb.GetRequest{Keyspace: keyspaceName, Key: []byte(key)}
			want, err := coord.Get(t.Context(), req)
			if err != nil {
				t.Fatalf("Get(%s/%s) err = %v", keyspaceName, key, err)
			}
			raw, err := coord.GetRaw(t.Context(), req)
			if err != nil {
				t.Fatalf("GetRaw(%s/%s) err = %v", keyspaceName, key, err)
			}
			var got pb.GetResponse
			if err := proto.Unmarshal(raw.Bytes(), &got); err != nil {
				raw.Release()
				t.Fatalf("unmarshal GetRaw(%s/%s): %v", keyspaceName, key, err)
			}
			raw.Release()
			if !proto.Equal(&got, want) {
				t.Fatalf("GetRaw(%s/%s) = %v, want %v", keyspaceName, key, &got, want)
			}
		}

		batchReq := &pb.BatchGetRequest{
			Keyspace: keyspaceName,
			Keys:     [][]byte{[]byte("x"), []byte("k1"), []byte("x"), []byte("k3")},
		}
		wantBatch, err := coord.BatchGet(t.Context(), batchReq)
		if err != nil {
			t.Fatalf("BatchGet(%s) err = %v", keyspaceName, err)
		}
		rawBatch, err := coord.BatchGetRaw(t.Context(), batchReq)
		if err != nil {
			t.Fatalf("BatchGetRaw(%s) err = %v", keyspaceName, err)
		}
		var gotBatch pb.BatchGetResponse
		if err := proto.Unmarshal(rawBatch.Bytes(), &gotBatch); err != nil {
			rawBatch.Release()
			t.Fatalf("unmarshal BatchGetRaw(%s): %v", keyspaceName, err)
		}
		rawBatch.Release()
		if !proto.Equal(&gotBatch, wantBatch) {
			t.Fatalf("BatchGetRaw(%s) = %v, want %v", keyspaceName, &gotBatch, wantBatch)
		}
	}

	// Empty outer cluster.GetResponse (nil inner response) -> CodeInternal.
	emptyGetCoord := &Coordinator{routes: testRouter{
		shardRoutes: []*cluster.ShardRoute{route},
		store: rawFixtureStore{
			getRaw: func(*cluster.GetRequest) (*RawBuffer, error) {
				return AcquireRawBuffer(0), nil
			},
		},
	}}
	if _, err := emptyGetCoord.GetRaw(t.Context(), &pb.GetRequest{Keyspace: "default", Key: []byte("k")}); failureOf(err) == nil || failureOf(err).Code != CodeInternal {
		t.Fatalf("empty GetResponse = %v, want CodeInternal", err)
	}

	// Malformed inner Record bytes -> CodeInternal.
	malformedInner := protowire.AppendTag(nil, 1, protowire.BytesType)
	malformedInner = protowire.AppendBytes(malformedInner, []byte{0x0a, 0x05, 'x'}) // truncated Record.key
	outerMalformed := protowire.AppendTag(nil, 1, protowire.BytesType)
	outerMalformed = protowire.AppendBytes(outerMalformed, malformedInner)
	badGetCoord := &Coordinator{routes: testRouter{
		shardRoutes: []*cluster.ShardRoute{route},
		store: rawFixtureStore{
			getRaw: func(*cluster.GetRequest) (*RawBuffer, error) {
				return NewRawBufferFrom(outerMalformed), nil
			},
		},
	}}
	if _, err := badGetCoord.GetRaw(t.Context(), &pb.GetRequest{Keyspace: "default", Key: []byte("k")}); failureOf(err) == nil || failureOf(err).Code != CodeInternal {
		t.Fatalf("malformed GetResponse = %v, want CodeInternal", err)
	}

	// Incomplete BatchGet result count -> CodeInternal.
	incompleteBatchCoord := &Coordinator{routes: testRouter{
		shardRoutes: []*cluster.ShardRoute{route},
		store: rawFixtureStore{
			batchGet: func(*cluster.BatchGetRequest) (*cluster.BatchGetResponse, error) {
				return &cluster.BatchGetResponse{
					Response: &pb.BatchGetResponse{Results: []*pb.BatchGetResult{{}}},
				}, nil
			},
		},
	}}
	if _, err := incompleteBatchCoord.BatchGetRaw(t.Context(), &pb.BatchGetRequest{
		Keyspace: "default",
		Keys:     [][]byte{[]byte("a"), []byte("b")},
	}); failureOf(err) == nil || failureOf(err).Code != CodeInternal {
		t.Fatalf("incomplete BatchGetRaw = %v, want CodeInternal", err)
	}
}

func TestScanRawMultiShardContinuationTruncationAndNonContiguousWire(t *testing.T) {
	boundary := physicalPosition("a", []byte("m"))
	left, right := makeRoute(2, nil, boundary), makeRoute(3, boundary, nil)
	store := rawFixtureStore{
		scan: func(req *cluster.ScanRequest) (*cluster.ScanResponse, error) {
			if req.Target.ShardId == 2 {
				if req.PhysicalAfterKey == nil {
					return &cluster.ScanResponse{
						Records:          []*pb.Record{{Key: []byte("a"), Value: []byte("va"), Revision: []byte("r1")}},
						HasMore:          true,
						PhysicalAfterKey: physicalPosition("a", []byte("a")),
						ReadView:         []byte("rv-left-1"),
					}, nil
				}
				return &cluster.ScanResponse{ReadView: []byte("rv-left-empty")}, nil
			}
			return &cluster.ScanResponse{
				Records:  []*pb.Record{{Key: []byte("m"), Value: []byte("vm"), Revision: []byte("r2")}},
				ReadView: []byte("rv-right"),
			}, nil
		},
	}
	coord := &Coordinator{routes: testRouter{shardRoutes: []*cluster.ShardRoute{left, right}, store: store}}

	var tokenDecoded, tokenRaw []byte
	for step := range 3 {
		want, err := coord.Scan(t.Context(), &pb.ScanRequest{Keyspace: "a", PageToken: tokenDecoded})
		if err != nil {
			t.Fatalf("step %d Scan err = %v", step, err)
		}
		raw, err := coord.ScanRaw(t.Context(), &pb.ScanRequest{Keyspace: "a", PageToken: tokenRaw})
		if err != nil {
			t.Fatalf("step %d ScanRaw err = %v", step, err)
		}
		var got pb.ScanResponse
		if err := proto.Unmarshal(raw.Bytes(), &got); err != nil {
			raw.Release()
			t.Fatalf("step %d unmarshal ScanRaw: %v", step, err)
		}
		raw.Release()
		if !proto.Equal(&got, want) {
			t.Fatalf("step %d ScanRaw = %v, want %v", step, &got, want)
		}
		tokenDecoded = want.NextPageToken
		tokenRaw = got.NextPageToken
	}
	if len(tokenRaw) != 0 {
		t.Fatalf("expected final token to be empty, got %x", tokenRaw)
	}

	// Oversized 8 * 512 KiB Scan page must truncate identically to scanPage (7 records + cursor <= 4 MiB).
	singleRoute := makeRoute(2, nil, nil)
	start, end := physicalPosition("default", nil), keyspaceEnd("default")
	bounds := &cluster.PhysicalKeyRange{Start: start, End: end}
	large := &cluster.ScanResponse{ReadView: []byte("rv-large")}
	for i := range 8 {
		large.Records = append(large.Records, &pb.Record{
			Key:   []byte{byte('a' + i)},
			Value: make([]byte, maxValueBytes),
		})
	}
	wantPage, err := scanPage("default", start, end, scanCursor{position: start}, singleRoute, bounds, proto.CloneOf(large))
	if err != nil {
		t.Fatalf("scanPage err = %v", err)
	}
	rawIn, err := marshalProtoToRawBuffer(large)
	if err != nil {
		t.Fatal(err)
	}
	rawOut, err := scanPageRaw("default", start, end, scanCursor{position: start}, singleRoute, bounds, rawIn)
	if err != nil {
		t.Fatalf("scanPageRaw err = %v", err)
	}
	if rawOut.Len() > MaxMessageBytes {
		rawOut.Release()
		t.Fatalf("scanPageRaw exceeded 4 MiB: %d", rawOut.Len())
	}
	var gotPage pb.ScanResponse
	if err := proto.Unmarshal(rawOut.Bytes(), &gotPage); err != nil {
		rawOut.Release()
		t.Fatalf("unmarshal truncated ScanRaw: %v", err)
	}
	rawOut.Release()
	if !proto.Equal(&gotPage, wantPage) {
		t.Fatalf("truncated ScanRaw record count = %d, want %d", len(gotPage.Records), len(wantPage.Records))
	}

	// Interleaved/non-contiguous wire fields (record, has_more, record, read_view) still assemble cleanly.
	rec1, _ := proto.Marshal(&pb.Record{Key: []byte("a"), Value: []byte("1")})
	rec2, _ := proto.Marshal(&pb.Record{Key: []byte("b"), Value: []byte("2")})
	var interleaved []byte
	interleaved = protowire.AppendTag(interleaved, 1, protowire.BytesType)
	interleaved = protowire.AppendBytes(interleaved, rec1)
	interleaved = protowire.AppendTag(interleaved, 2, protowire.VarintType)
	interleaved = protowire.AppendVarint(interleaved, 1)
	interleaved = protowire.AppendTag(interleaved, 1, protowire.BytesType)
	interleaved = protowire.AppendBytes(interleaved, rec2)
	interleaved = protowire.AppendTag(interleaved, 3, protowire.BytesType)
	interleaved = protowire.AppendBytes(interleaved, []byte("rv"))
	interleaved = protowire.AppendTag(interleaved, 4, protowire.BytesType)
	interleaved = protowire.AppendBytes(interleaved, physicalPosition("default", []byte("b")))
	nonContigOut, err := scanPageRaw("default", start, end, scanCursor{position: start}, singleRoute, bounds, NewRawBufferFrom(interleaved))
	if err != nil {
		t.Fatalf("interleaved scanPageRaw err = %v", err)
	}
	var gotInterleaved pb.ScanResponse
	if err := proto.Unmarshal(nonContigOut.Bytes(), &gotInterleaved); err != nil {
		nonContigOut.Release()
		t.Fatal(err)
	}
	nonContigOut.Release()
	if len(gotInterleaved.Records) != 2 || string(gotInterleaved.Records[0].Key) != "a" ||
		string(gotInterleaved.Records[1].Key) != "b" || len(gotInterleaved.NextPageToken) == 0 ||
		string(gotInterleaved.ReadView) != "rv" {
		t.Fatalf("unexpected interleaved ScanResponse: %+v", &gotInterleaved)
	}
}
