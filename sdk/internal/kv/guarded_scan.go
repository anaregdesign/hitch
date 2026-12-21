package kv

import (
	"bytes"
	"context"

	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

// GuardedScan returns a complete bounded scan with a guard for every visited
// shard, including empty intervals. It is speculative until Apply validates
// all guards. Never return a partial list when a page cannot be certified.
func GuardedScan(ctx context.Context, space string, bounds *pb.KeyRange, scan func(context.Context, *pb.ScanRequest) (*pb.ScanResponse, error)) ([]*pb.Record, []*pb.Check, error) {
	// Start routing at the first possible record. A split at 00 leaves the
	// bare prefix on a different shard, with no logical key for its view.
	if bounds.GetStart() == nil {
		first := []byte{0}
		if bytes.Equal(bounds.GetEnd(), first) {
			// The range cannot contain a record. Still enforce access checks.
			_, err := scan(ctx, &pb.ScanRequest{Keyspace: space, Range: bounds})
			return nil, nil, err
		}
		bounds = &pb.KeyRange{Start: first, End: bounds.GetEnd()}
	}
	start, end, err := physicalRangeBounds(space, bounds)
	if err != nil {
		return nil, nil, err
	}
	req := &pb.ScanRequest{Keyspace: space, Range: bounds, Limit: maxOperations}
	var rows []*pb.Record
	var guards []*pb.Check
	var size int
	seen := map[string]bool{}
	for pages := 0; pages < maxOperations; pages++ {
		cursor, err := parseScanCursor(req.PageToken, space, start, end)
		if err != nil {
			return nil, nil, err
		}
		page, err := scan(ctx, req)
		if err != nil {
			return nil, nil, err
		}
		if len(page.ReadView) != 32 {
			return nil, nil, detail(CodeAborted, pb.ErrorReason_ERROR_REASON_READ_VIEW_CHANGED, "range could not be certified")
		}
		if !seen[string(page.ReadView)] {
			// Views are domain-separated by incarnation, Keyspace, shard and
			// range epoch. A changed generation yields another mandatory guard.
			anchor := cursor.position[len(space)+1:]
			if !validKey(anchor) {
				return nil, nil, status(CodeInvalidArgument, "unrepresentable scan anchor")
			}
			g := &pb.Check{Key: bytes.Clone(anchor), ReadView: bytes.Clone(page.ReadView)}
			guards = append(guards, g)
			seen[string(page.ReadView)] = true
			size += proto.Size(g) + 5
		}
		size += proto.Size(page)
		if size > MaxMessageBytes {
			return nil, nil, status(CodeResourceExhausted, "guarded scan exceeds 4 MiB")
		}
		rows = append(rows, page.Records...)
		if len(page.NextPageToken) == 0 {
			return rows, guards, nil
		}
		req.PageToken = page.NextPageToken
	}
	return nil, nil, status(CodeResourceExhausted, "guarded scan exceeds 128 pages")
}
