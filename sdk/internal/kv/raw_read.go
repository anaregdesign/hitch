package kv

import (
	"bytes"
	"context"
	"fmt"
	"sync"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	minPooledCodecBufferCap = 64 << 10
	maxPooledRawBufferCap   = MaxMessageBytes + (64 << 10)
)

var rawBufferPool = sync.Pool{
	New: func() any {
		return &RawBuffer{
			buf: make([]byte, 0, minPooledCodecBufferCap),
		}
	},
}

// RawBuffer holds a pooled slice window of serialized Protobuf wire bytes.
// Keeping start/end indices separate from buf preserves the full backing-slice
// capacity across zero-copy subslicing when the buffer is returned to the pool.
type RawBuffer struct {
	buf      []byte
	start    int
	end      int
	released bool
}

// AcquireRawBuffer returns a pooled RawBuffer with capacity at least sizeHint.
func AcquireRawBuffer(sizeHint int) *RawBuffer {
	b := rawBufferPool.Get().(*RawBuffer)
	b.released = false
	b.start = 0
	b.end = 0
	if cap(b.buf) < sizeHint {
		allocCap := max(sizeHint, minPooledCodecBufferCap)
		b.buf = make([]byte, 0, allocCap)
	} else {
		b.buf = b.buf[:0]
	}
	return b
}

// NewRawBufferFrom copies src into a pooled RawBuffer.
func NewRawBufferFrom(src []byte) *RawBuffer {
	b := AcquireRawBuffer(len(src))
	b.Append(src)
	return b
}

// Bytes returns the active serialized payload window.
func (b *RawBuffer) Bytes() []byte {
	if b == nil {
		return nil
	}
	// Limit callers to the active window even when storage is reused.
	return b.buf[b.start:b.end:b.end]
}

// Len returns the active byte length.
func (b *RawBuffer) Len() int {
	if b == nil {
		return 0
	}
	return b.end - b.start
}

// Slice narrows the active window to [relStart:relEnd] within Bytes() without copying.
func (b *RawBuffer) Slice(relStart, relEnd int) {
	if relStart < 0 || relEnd < relStart || b.start+relEnd > b.end {
		panic("kv: invalid RawBuffer slice bounds")
	}
	b.end = b.start + relEnd
	b.start += relStart
}

// Append appends p to the active window (requires start == 0).
func (b *RawBuffer) Append(p []byte) {
	if len(p) == 0 {
		return
	}
	b.buf = append(b.buf[:b.end], p...)
	b.end = len(b.buf)
}

// AppendTagBytes appends a length-delimited Protobuf field (fieldNum, wire type BytesType).
func (b *RawBuffer) AppendTagBytes(fieldNum protowire.Number, val []byte) {
	out := b.buf[:b.end]
	out = protowire.AppendTag(out, fieldNum, protowire.BytesType)
	out = protowire.AppendBytes(out, val)
	b.buf = out
	b.end = len(out)
}

// UnmarshalRaw copies wire bytes directly into the pooled buffer without struct decoding.
func (b *RawBuffer) UnmarshalRaw(src []byte) error {
	b.released = false
	b.start = 0
	if cap(b.buf) < len(src) {
		b.buf = make([]byte, len(src), max(len(src), minPooledCodecBufferCap))
	} else {
		b.buf = b.buf[:len(src)]
	}
	copy(b.buf, src)
	b.end = len(src)
	return nil
}

// Release returns the backing slice to the pool if within maxPooledRawBufferCap.
// Release is idempotent after the first call before reuse.
func (b *RawBuffer) Release() {
	if b == nil || b.released {
		return
	}
	b.released = true
	b.start = 0
	b.end = 0
	if cap(b.buf) <= maxPooledRawBufferCap {
		b.buf = b.buf[:0]
		rawBufferPool.Put(b)
	} else {
		b.buf = nil
	}
}

// RawBufferSlot is a lightweight Connect client response target that acquires
// a pooled RawBuffer only when response wire bytes are unmarshaled.
type RawBufferSlot struct {
	Buf *RawBuffer
}

// UnmarshalRaw implements RawWireTarget by copying wire bytes into a pooled RawBuffer.
func (s *RawBufferSlot) UnmarshalRaw(src []byte) error {
	if s.Buf != nil {
		s.Buf.Release()
	}
	s.Buf = NewRawBufferFrom(src)
	return nil
}

// RawWireSource is implemented by response wrappers that already hold serialized
// binary Protobuf message bytes.
type RawWireSource interface {
	RawWireBytes() []byte
	ReleaseAfterMarshal()
}

// RawWireTarget is implemented by response containers that capture raw wire bytes
// during Connect client unmarshaling.
type RawWireTarget interface {
	UnmarshalRaw([]byte) error
}

// PooledProtoCodec implements connect.Codec (plus Connect's optional MarshalAppend
// and MarshalStable interfaces) with 64 KiB minimum buffer growth and zero-re-marshal
// support for RawWireSource / RawWireTarget messages.
type PooledProtoCodec struct{}

func (PooledProtoCodec) Name() string { return "proto" }

func (PooledProtoCodec) IsBinary() bool { return true }

func (c PooledProtoCodec) Marshal(message any) ([]byte, error) {
	return c.MarshalAppend(nil, message)
}

func (PooledProtoCodec) MarshalAppend(dst []byte, message any) ([]byte, error) {
	if raw, ok := message.(RawWireSource); ok {
		src := raw.RawWireBytes()
		dst = appendWithMinCap(dst, src)
		raw.ReleaseAfterMarshal()
		return dst, nil
	}
	pbMsg, ok := message.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("%T does not implement proto.Message", message)
	}
	opts := proto.MarshalOptions{}
	size := opts.Size(pbMsg)
	if cap(dst)-len(dst) < size {
		grown := make([]byte, len(dst), max(len(dst)+size, minPooledCodecBufferCap))
		copy(grown, dst)
		dst = grown
	}
	return opts.MarshalAppend(dst, pbMsg)
}

func (PooledProtoCodec) MarshalStable(message any) ([]byte, error) {
	if raw, ok := message.(RawWireSource); ok {
		out := bytes.Clone(raw.RawWireBytes())
		raw.ReleaseAfterMarshal()
		return out, nil
	}
	pbMsg, ok := message.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("%T does not implement proto.Message", message)
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(pbMsg)
}

func (PooledProtoCodec) Unmarshal(src []byte, message any) error {
	if raw, ok := message.(RawWireTarget); ok {
		return raw.UnmarshalRaw(src)
	}
	pbMsg, ok := message.(proto.Message)
	if !ok {
		return fmt.Errorf("%T does not implement proto.Message", message)
	}
	return proto.Unmarshal(src, pbMsg)
}

func appendWithMinCap(dst, src []byte) []byte {
	need := len(dst) + len(src)
	if cap(dst) < need {
		grown := make([]byte, len(dst), max(need, minPooledCodecBufferCap))
		copy(grown, dst)
		dst = grown
	}
	return append(dst, src...)
}

// RawReplica is an optional Replica extension that returns unparsed binary Protobuf
// Store read responses in pooled RawBuffers.
type RawReplica interface {
	Replica
	GetRaw(context.Context, *cluster.GetRequest) (*RawBuffer, error)
	BatchGetRaw(context.Context, *cluster.BatchGetRequest) (*RawBuffer, error)
	ScanRaw(context.Context, *cluster.ScanRequest) (*RawBuffer, error)
}

func (h *Coordinator) GetRaw(ctx context.Context, input *pb.GetRequest) (*RawBuffer, error) {
	if err := validateRequest(input.GetKeyspace(), input); err != nil {
		return nil, err
	}
	if !validKey(input.Key) {
		return nil, status(CodeInvalidArgument, "invalid logical key")
	}
	if err := validateReadView(input.ReadView); err != nil {
		return nil, err
	}
	return readReplica(ctx, h.routes, physicalPosition(input.Keyspace, input.Key),
		func(ctx context.Context, route *cluster.ShardRoute, store Replica) (*RawBuffer, error) {
			raw, err := invokeStoreGetRaw(ctx, store, &cluster.GetRequest{Target: route.Target, Request: input})
			if err != nil {
				return nil, err
			}
			return extractClusterGetResponse(raw)
		})
}

func (h *Coordinator) BatchGetRaw(ctx context.Context, input *pb.BatchGetRequest) (*RawBuffer, error) {
	buf, err := h.batchGetShardRaw(ctx, input)
	if f := failureOf(err); f == nil || f.Reason != pb.ErrorReason_ERROR_REASON_CROSS_SHARD {
		return buf, err
	}
	result, err := h.consistentBatch(ctx, input)
	if err != nil {
		return nil, err
	}
	payload, err := proto.Marshal(result)
	if err != nil {
		return nil, err
	}
	return NewRawBufferFrom(payload), nil
}

func (h *Coordinator) batchGetShardRaw(ctx context.Context, input *pb.BatchGetRequest) (*RawBuffer, error) {
	if err := validateRequest(input.GetKeyspace(), input); err != nil {
		return nil, err
	}
	if len(input.Keys) > maxOperations {
		return nil, status(CodeResourceExhausted, "BatchGet key count exceeds 128")
	}
	if len(input.Keys) == 0 {
		return nil, status(CodeInvalidArgument, "BatchGet requires one to 128 keys")
	}
	physicalKeys := make([][]byte, len(input.Keys))
	for i, key := range input.Keys {
		if !validKey(key) {
			return nil, status(CodeInvalidArgument, "invalid logical key")
		}
		physicalKeys[i] = physicalPosition(input.Keyspace, key)
	}
	if err := validateReadView(input.ReadView); err != nil {
		return nil, err
	}
	return readReplica(ctx, h.routes, physicalKeys[0],
		func(ctx context.Context, route *cluster.ShardRoute, store Replica) (*RawBuffer, error) {
			for _, physicalKey := range physicalKeys {
				if !contains(route.Range, physicalKey) {
					return nil, detail(CodeFailedPrecondition, pb.ErrorReason_ERROR_REASON_CROSS_SHARD, "BatchGet spans shards")
				}
			}
			raw, err := invokeStoreBatchGetRaw(ctx, store, &cluster.BatchGetRequest{Target: route.Target, Request: input})
			if err != nil {
				return nil, err
			}
			return extractClusterBatchGetResponse(raw, len(input.Keys))
		})
}

func (h *Coordinator) ScanRaw(ctx context.Context, input *pb.ScanRequest) (*RawBuffer, error) {
	if err := validateRequest(input.GetKeyspace(), input); err != nil {
		return nil, err
	}
	if input.Limit > maxOperations {
		return nil, status(CodeResourceExhausted, "Scan page limit exceeds 128")
	}
	if err := validateReadView(input.ReadView); err != nil {
		return nil, err
	}
	start, end, err := physicalRangeBounds(input.Keyspace, input.Range)
	if err != nil {
		return nil, err
	}
	cursor, err := parseScanCursor(input.PageToken, input.Keyspace, start, end)
	if err != nil {
		return nil, err
	}
	if cursor.incarnation != nil {
		route, err := h.routes.Lookup(ctx, cursor.position)
		if err == nil && !bytes.Equal(cursor.incarnation, route.Target.ClusterIncarnation) {
			route, err = h.routes.Refresh(ctx, cursor.position)
			if err != nil {
				return nil, unavailable(ctx)
			}
			if !bytes.Equal(cursor.incarnation, route.Target.ClusterIncarnation) {
				return nil, invalidScanCursor()
			}
		}
	}
	return readReplica(ctx, h.routes, cursor.position,
		func(ctx context.Context, route *cluster.ShardRoute, store Replica) (*RawBuffer, error) {
			if cursor.incarnation != nil && !bytes.Equal(cursor.incarnation, route.Target.ClusterIncarnation) {
				return nil, invalidScanCursor()
			}
			bounds := &cluster.PhysicalKeyRange{
				Start: cursor.position,
				End:   upperBound(end, route.Range.End),
			}
			request := &cluster.ScanRequest{
				Target: route.Target, Keyspace: input.Keyspace, PhysicalRange: bounds, Limit: input.Limit, ReadView: input.ReadView,
			}
			if cursor.exclusive {
				request.PhysicalAfterKey = cursor.position
			}
			raw, err := invokeStoreScanRaw(ctx, store, request)
			if err != nil {
				return nil, err
			}
			return scanPageRaw(input.Keyspace, start, end, cursor, route, bounds, raw)
		})
}

func invokeStoreGetRaw(ctx context.Context, store Replica, req *cluster.GetRequest) (*RawBuffer, error) {
	if rawStore, ok := store.(RawReplica); ok {
		return rawStore.GetRaw(ctx, req)
	}
	reply, err := store.Get(ctx, req)
	if err != nil {
		return nil, err
	}
	return marshalProtoToRawBuffer(reply)
}

func invokeStoreBatchGetRaw(ctx context.Context, store Replica, req *cluster.BatchGetRequest) (*RawBuffer, error) {
	if rawStore, ok := store.(RawReplica); ok {
		return rawStore.BatchGetRaw(ctx, req)
	}
	reply, err := store.BatchGet(ctx, req)
	if err != nil {
		return nil, err
	}
	return marshalProtoToRawBuffer(reply)
}

func invokeStoreScanRaw(ctx context.Context, store Replica, req *cluster.ScanRequest) (*RawBuffer, error) {
	if rawStore, ok := store.(RawReplica); ok {
		return rawStore.ScanRaw(ctx, req)
	}
	reply, err := store.Scan(ctx, req)
	if err != nil {
		return nil, err
	}
	return marshalProtoToRawBuffer(reply)
}

func marshalProtoToRawBuffer(msg proto.Message) (*RawBuffer, error) {
	opts := proto.MarshalOptions{}
	size := opts.Size(msg)
	out := AcquireRawBuffer(size)
	encoded, err := opts.MarshalAppend(out.buf[:0], msg)
	if err != nil {
		out.Release()
		return nil, err
	}
	out.buf = encoded
	out.end = len(encoded)
	return out, nil
}

func extractClusterGetResponse(raw *RawBuffer) (*RawBuffer, error) {
	out, sawResponse, ok := extractField1Message(raw)
	if !ok {
		return nil, status(CodeInternal, "Store returned a malformed Get response")
	}
	if !sawResponse {
		return nil, status(CodeInternal, "Store returned an empty response")
	}
	if !validateKVGetResponseWire(out.Bytes()) {
		out.Release()
		return nil, status(CodeInternal, "Store returned a malformed Get response")
	}
	if out.Len() > MaxMessageBytes {
		out.Release()
		return nil, status(CodeResourceExhausted, "response exceeds the encoded budget")
	}
	return out, nil
}

func extractClusterBatchGetResponse(raw *RawBuffer, wantKeys int) (*RawBuffer, error) {
	out, sawResponse, ok := extractField1Message(raw)
	if !ok {
		return nil, status(CodeInternal, "Store returned a malformed BatchGet response")
	}
	if !sawResponse {
		return nil, status(CodeInternal, "Store returned incomplete batch results")
	}
	count, valid := countAndValidateKVBatchGetResultsWire(out.Bytes())
	if !valid {
		out.Release()
		return nil, status(CodeInternal, "Store returned a malformed BatchGet response")
	}
	if count != wantKeys {
		out.Release()
		return nil, status(CodeInternal, "Store returned incomplete batch results")
	}
	if out.Len() > MaxMessageBytes {
		out.Release()
		return nil, status(CodeResourceExhausted, "response exceeds the encoded budget")
	}
	return out, nil
}

// extractField1Message extracts singular message field 1 (BytesType) from raw.
// On a normal single-occurrence wire payload, it slices raw in place with zero copy.
// On malformed wire bytes or !sawResponse, raw is released before returning.
func extractField1Message(raw *RawBuffer) (out *RawBuffer, sawField1 bool, valid bool) {
	src := raw.Bytes()
	rem := src
	var (
		singleStart int
		singleEnd   int
		merged      []byte
	)
	for len(rem) > 0 {
		fieldOffset := len(src) - len(rem)
		num, typ, tagLen := protowire.ConsumeTag(rem)
		if tagLen < 0 {
			raw.Release()
			return nil, false, false
		}
		if num == 1 && typ == protowire.BytesType {
			val, valLen := protowire.ConsumeBytes(rem[tagLen:])
			if valLen < 0 {
				raw.Release()
				return nil, false, false
			}
			valEnd := fieldOffset + tagLen + valLen
			valStart := valEnd - len(val)
			if !sawField1 {
				sawField1 = true
				singleStart = valStart
				singleEnd = valEnd
			} else {
				if merged == nil {
					merged = make([]byte, 0, (singleEnd-singleStart)+len(val))
					merged = append(merged, src[singleStart:singleEnd]...)
				}
				merged = append(merged, val...)
			}
			rem = rem[tagLen+valLen:]
			continue
		}
		valLen := protowire.ConsumeFieldValue(num, typ, rem[tagLen:])
		if valLen < 0 {
			raw.Release()
			return nil, false, false
		}
		rem = rem[tagLen+valLen:]
	}
	if !sawField1 {
		raw.Release()
		return nil, false, true
	}
	if merged != nil {
		raw.Release()
		return NewRawBufferFrom(merged), true, true
	}
	raw.Slice(singleStart, singleEnd)
	return raw, true, true
}

func validateKVGetResponseWire(src []byte) bool {
	rem := src
	for len(rem) > 0 {
		num, typ, tagLen := protowire.ConsumeTag(rem)
		if tagLen < 0 {
			return false
		}
		switch {
		case num == 1 && typ == protowire.BytesType:
			recBytes, valLen := protowire.ConsumeBytes(rem[tagLen:])
			if valLen < 0 || !validateRecordWire(recBytes) {
				return false
			}
			rem = rem[tagLen+valLen:]
		default:
			valLen := protowire.ConsumeFieldValue(num, typ, rem[tagLen:])
			if valLen < 0 {
				return false
			}
			rem = rem[tagLen+valLen:]
		}
	}
	return true
}

func countAndValidateKVBatchGetResultsWire(src []byte) (int, bool) {
	count := 0
	rem := src
	for len(rem) > 0 {
		num, typ, tagLen := protowire.ConsumeTag(rem)
		if tagLen < 0 {
			return 0, false
		}
		if num == 1 && typ == protowire.BytesType {
			resBytes, valLen := protowire.ConsumeBytes(rem[tagLen:])
			if valLen < 0 || !validateBatchGetResultWire(resBytes) {
				return 0, false
			}
			count++
			rem = rem[tagLen+valLen:]
			continue
		}
		valLen := protowire.ConsumeFieldValue(num, typ, rem[tagLen:])
		if valLen < 0 {
			return 0, false
		}
		rem = rem[tagLen+valLen:]
	}
	return count, true
}

func validateBatchGetResultWire(src []byte) bool {
	rem := src
	for len(rem) > 0 {
		num, typ, tagLen := protowire.ConsumeTag(rem)
		if tagLen < 0 {
			return false
		}
		if num == 1 && typ == protowire.BytesType {
			recBytes, valLen := protowire.ConsumeBytes(rem[tagLen:])
			if valLen < 0 || !validateRecordWire(recBytes) {
				return false
			}
			rem = rem[tagLen+valLen:]
			continue
		}
		valLen := protowire.ConsumeFieldValue(num, typ, rem[tagLen:])
		if valLen < 0 {
			return false
		}
		rem = rem[tagLen+valLen:]
	}
	return true
}

func validateRecordWire(src []byte) bool {
	_, ok := extractRecordKeyWire(src)
	return ok
}

func extractRecordKeyWire(src []byte) ([]byte, bool) {
	var key []byte
	rem := src
	for len(rem) > 0 {
		num, typ, tagLen := protowire.ConsumeTag(rem)
		if tagLen < 0 {
			return nil, false
		}
		if num == 1 && typ == protowire.BytesType {
			val, valLen := protowire.ConsumeBytes(rem[tagLen:])
			if valLen < 0 {
				return nil, false
			}
			key = val
			rem = rem[tagLen+valLen:]
			continue
		}
		valLen := protowire.ConsumeFieldValue(num, typ, rem[tagLen:])
		if valLen < 0 {
			return nil, false
		}
		rem = rem[tagLen+valLen:]
	}
	return key, true
}

type rawRecordSpan struct {
	raw []byte
	key []byte
}

func scanPageRaw(
	keyspace string,
	start, end []byte,
	cursor scanCursor,
	route *cluster.ShardRoute,
	bounds *cluster.PhysicalKeyRange,
	raw *RawBuffer,
) (*RawBuffer, error) {
	defer raw.Release()

	src := raw.Bytes()
	var recordsStack [maxOperations]rawRecordSpan
	records := recordsStack[:0]
	recordsContiguous := true
	contigStart := 0
	contigEnd := 0

	var (
		hasMore  bool
		after    []byte
		readView []byte
	)
	rem := src
	for len(rem) > 0 {
		fieldStart := len(src) - len(rem)
		num, typ, tagLen := protowire.ConsumeTag(rem)
		if tagLen < 0 {
			return nil, status(CodeInternal, "Store returned a malformed Scan response")
		}
		switch {
		case num == 1 && typ == protowire.BytesType:
			recBytes, valLen := protowire.ConsumeBytes(rem[tagLen:])
			if valLen < 0 {
				return nil, status(CodeInternal, "Store returned a malformed Scan response")
			}
			if len(records) >= maxOperations {
				return nil, status(CodeInternal, "Store returned a Scan page without a valid continuation")
			}
			key, ok := extractRecordKeyWire(recBytes)
			if !ok {
				return nil, status(CodeInternal, "Store returned a malformed Scan response")
			}
			fieldEnd := fieldStart + tagLen + valLen
			if len(records) == 0 {
				contigStart = fieldStart
				contigEnd = fieldEnd
			} else if recordsContiguous && contigEnd == fieldStart {
				contigEnd = fieldEnd
			} else {
				recordsContiguous = false
			}
			records = append(records, rawRecordSpan{
				raw: rem[:tagLen+valLen],
				key: key,
			})
			rem = rem[tagLen+valLen:]
		case num == 2 && typ == protowire.VarintType:
			v, valLen := protowire.ConsumeVarint(rem[tagLen:])
			if valLen < 0 {
				return nil, status(CodeInternal, "Store returned a malformed Scan response")
			}
			hasMore = protowire.DecodeBool(v)
			rem = rem[tagLen+valLen:]
		case num == 4 && typ == protowire.BytesType:
			v, n := protowire.ConsumeBytes(rem[tagLen:])
			if n < 0 || after != nil {
				return nil, status(CodeInternal, "invalid Scan position")
			}
			after = v
			rem = rem[tagLen+n:]
		case num == 3 && typ == protowire.BytesType:
			v, valLen := protowire.ConsumeBytes(rem[tagLen:])
			if valLen < 0 {
				return nil, status(CodeInternal, "Store returned a malformed Scan response")
			}
			readView = v
			rem = rem[tagLen+valLen:]
		default:
			valLen := protowire.ConsumeFieldValue(num, typ, rem[tagLen:])
			if valLen < 0 {
				return nil, status(CodeInternal, "Store returned a malformed Scan response")
			}
			rem = rem[tagLen+valLen:]
		}
	}

	var last []byte
	if len(records) > 0 {
		last = physicalPosition(keyspace, records[len(records)-1].key)
	}
	if !validResume(keyspace, cursor, bounds, last, after, hasMore) || len(records) > maxOperations ||
		len(route.Target.ClusterIncarnation) == 0 || len(route.Target.ClusterIncarnation) > maxClusterIncarnationBytes {
		return nil, status(CodeInternal, "Store returned a Scan page without a valid continuation")
	}

	var posScratch [MaxKeyspaceBytes + 1 + 256]byte
	prefixLen := copy(posScratch[:], keyspace)
	posScratch[prefixLen] = 0
	prefixLen++
	for i, rec := range records {
		if !validKey(rec.key) {
			return nil, status(CodeInternal, "Store returned an out-of-range or unordered key")
		}
		var keyPos []byte
		if need := prefixLen + len(rec.key); need <= len(posScratch) {
			copy(posScratch[prefixLen:need], rec.key)
			keyPos = posScratch[:need]
		} else {
			keyPos = physicalPosition(keyspace, rec.key)
		}
		if !contains(bounds, keyPos) ||
			(cursor.exclusive && bytes.Compare(keyPos, cursor.position) <= 0) ||
			(i > 0 && bytes.Compare(records[i-1].key, rec.key) >= 0) {
			return nil, status(CodeInternal, "Store returned an out-of-range or unordered key")
		}
	}

	keepCount := len(records)
	recordsBytesLen := 0
	for _, rec := range records {
		recordsBytesLen += len(rec.raw)
	}
	readViewWireLen := 0
	if len(readView) > 0 {
		readViewWireLen = protowire.SizeTag(3) + protowire.SizeBytes(len(readView))
	}

	for {
		var token []byte
		next := scanCursor{incarnation: route.Target.ClusterIncarnation}
		switch {
		case hasMore && keepCount == len(records):
			next.position = after
			next.exclusive = true
		case keepCount < len(records):
			if keepCount == 0 {
				return nil, status(CodeResourceExhausted, "Scan record and cursor exceed the response budget")
			}
			next.position = physicalPosition(keyspace, records[keepCount-1].key)
			next.exclusive = true
		case route.Range.End != nil && (end == nil || bytes.Compare(route.Range.End, end) < 0):
			next.position = route.Range.End
		}
		if next.position != nil {
			token = encodeScanCursor(next, keyspace, start, end)
		}
		tokenWireLen := 0
		if len(token) > 0 {
			tokenWireLen = protowire.SizeTag(2) + protowire.SizeBytes(len(token))
		}
		totalLen := recordsBytesLen + tokenWireLen + readViewWireLen
		if totalLen <= MaxMessageBytes {
			out := AcquireRawBuffer(totalLen)
			if keepCount > 0 {
				if recordsContiguous {
					out.Append(src[contigStart : contigStart+recordsBytesLen])
				} else {
					for i := range keepCount {
						out.Append(records[i].raw)
					}
				}
			}
			if len(token) > 0 {
				out.AppendTagBytes(2, token)
			}
			if len(readView) > 0 {
				out.AppendTagBytes(3, readView)
			}
			return out, nil
		}
		if keepCount == 0 {
			return nil, status(CodeResourceExhausted, "Scan response exceeds the encoded budget")
		}
		keepCount--
		recordsBytesLen -= len(records[keepCount].raw)
	}
}
