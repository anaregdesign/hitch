package kv

import (
	"context"

	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

// SnapshotBatchGet partitions by owner, including on a concurrent split.
// All partitions use the same pinned cut and share one response budget.
func (h *Coordinator) SnapshotBatchGet(ctx context.Context, q *pb.BatchGetRequest) (*pb.BatchGetResponse, error) {
	if err := validateRequest(q.GetKeyspace(), q); err != nil {
		return nil, err
	}
	if len(q.Keys) > maxOperations {
		return nil, status(CodeResourceExhausted, "BatchGet key count exceeds 128")
	}
	results, err := h.BatchGetKeys(ctx, q.Keyspace, q.Keys)
	if err != nil {
		return nil, err
	}
	out := &pb.BatchGetResponse{Results: results}
	if proto.Size(out) > MaxMessageBytes {
		return nil, status(CodeResourceExhausted, "snapshot BatchGet response exceeds the encoded budget")
	}
	return out, nil
}
