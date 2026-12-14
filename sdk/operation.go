package sdk

import (
	"context"

	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
)

// PrepareApply returns a standalone request that can be saved before its
// first dispatch and handed to another process with the same credential.
// It may reserve a timestamp, but makes no changes to the selected keys.
func (s *Keyspace) PrepareApply(ctx context.Context, in *pb.ApplyRequest) (*pb.ApplyRequest, error) {
	return execute(ctx, s, in, func(r *pb.ApplyRequest, name string) { r.Keyspace = name }, (*kv.Coordinator).PrepareApply)
}

// LookupApply checks a saved request without executing it. Neither an
// expired identity nor an unknown outcome proves the operation aborted.
func (s *Keyspace) LookupApply(ctx context.Context, in *pb.ApplyRequest) (*pb.ApplyResponse, error) {
	return execute(ctx, s, in, func(r *pb.ApplyRequest, name string) { r.Keyspace = name }, (*kv.Coordinator).LookupApply)
}
