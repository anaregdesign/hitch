package node

import (
	"fmt"

	"google.golang.org/protobuf/proto"
)

const (
	minPooledCodecBytes      = 64 << 10
	minCompressResponseBytes = 1 << 20
)

// pooledProtoCodec implements connect.Codec plus Connect's optional MarshalAppend
// and MarshalStable methods so Connect's per-handler/client bufferPool grows
// directly to 64 KiB+ and reuses backing slices without per-RPC allocations.
type pooledProtoCodec struct{}

func (pooledProtoCodec) Name() string { return "proto" }

func (pooledProtoCodec) IsBinary() bool { return true }

func (c pooledProtoCodec) Marshal(message any) ([]byte, error) {
	return c.MarshalAppend(nil, message)
}

func (pooledProtoCodec) MarshalAppend(dst []byte, message any) ([]byte, error) {
	pbMsg, ok := message.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("%T does not implement proto.Message", message)
	}
	opts := proto.MarshalOptions{}
	size := opts.Size(pbMsg)
	if cap(dst)-len(dst) < size {
		grown := make([]byte, len(dst), max(len(dst)+size, minPooledCodecBytes))
		copy(grown, dst)
		dst = grown
	}
	return opts.MarshalAppend(dst, pbMsg)
}

func (pooledProtoCodec) MarshalStable(message any) ([]byte, error) {
	pbMsg, ok := message.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("%T does not implement proto.Message", message)
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(pbMsg)
}

func (pooledProtoCodec) Unmarshal(src []byte, message any) error {
	pbMsg, ok := message.(proto.Message)
	if !ok {
		return fmt.Errorf("%T does not implement proto.Message", message)
	}
	return proto.Unmarshal(src, pbMsg)
}
