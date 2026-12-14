package kv

import (
	"bytes"
	"context"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func (h *Coordinator) Scan(ctx context.Context, input *pb.ScanRequest) (*pb.ScanResponse, error) {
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
		func(ctx context.Context, route *cluster.ShardRoute, store Replica) (*pb.ScanResponse, error) {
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
			reply, err := store.Scan(ctx, request)
			if err != nil {
				return nil, err
			}
			return scanPage(input.Keyspace, start, end, cursor, route, bounds, reply)
		})
}

func scanPage(keyspace string, start, end []byte, cursor scanCursor, route *cluster.ShardRoute, bounds *cluster.PhysicalKeyRange, result *cluster.ScanResponse) (*pb.ScanResponse, error) {
	if len(result.Records) > maxOperations ||
		len(route.Target.ClusterIncarnation) == 0 || len(route.Target.ClusterIncarnation) > maxClusterIncarnationBytes {
		return nil, status(CodeInternal, "Store returned a Scan page without a valid continuation")
	}
	physicalKeys := make([][]byte, 0, len(result.Records))
	for _, record := range result.Records {
		physicalKey := physicalPosition(keyspace, record.GetKey())
		if !validKey(record.GetKey()) || !contains(bounds, physicalKey) ||
			(cursor.exclusive && bytes.Compare(physicalKey, cursor.position) <= 0) ||
			(len(physicalKeys) != 0 && bytes.Compare(physicalKeys[len(physicalKeys)-1], physicalKey) >= 0) {
			return nil, status(CodeInternal, "Store returned an out-of-range or unordered key")
		}
		physicalKeys = append(physicalKeys, physicalKey)
	}
	var last []byte
	if len(physicalKeys) > 0 {
		last = physicalKeys[len(physicalKeys)-1]
	}
	if !validResume(keyspace, cursor, bounds, last, result.PhysicalAfterKey, result.HasMore) {
		return nil, status(CodeInternal, "invalid Scan position")
	}
	page := &pb.ScanResponse{Records: result.Records, ReadView: result.ReadView}
	for {
		page.NextPageToken = nil
		next := scanCursor{incarnation: route.Target.ClusterIncarnation}
		switch {
		case result.HasMore && len(page.Records) == len(result.Records):
			next.position = result.PhysicalAfterKey
			next.exclusive = true
		case len(page.Records) < len(result.Records):
			if len(page.Records) == 0 {
				return nil, status(CodeResourceExhausted, "Scan record and cursor exceed the response budget")
			}
			next.position = physicalKeys[len(page.Records)-1]
			next.exclusive = true
		case route.Range.End != nil && (end == nil || bytes.Compare(route.Range.End, end) < 0):
			next.position = route.Range.End
		}
		if next.position != nil {
			page.NextPageToken = encodeScanCursor(next, keyspace, start, end)
		}
		if proto.Size(page) <= MaxMessageBytes {
			return page, nil
		}
		if len(page.Records) == 0 {
			return nil, status(CodeResourceExhausted, "Scan response exceeds the encoded budget")
		}
		page.Records = page.Records[:len(page.Records)-1]
	}
}

// after is the last fully examined candidate, which may be invisible. If
// the public response was truncated, resume from the last delivered row.
func validResume(space string, cursor scanCursor, bounds *cluster.PhysicalKeyRange, last, after []byte, more bool) bool {
	if !more {
		return after == nil
	}
	prefix := physicalPosition(space, nil)
	return bytes.HasPrefix(after, prefix) && validKey(after[len(prefix):]) &&
		contains(bounds, after) && (!cursor.exclusive || bytes.Compare(after, cursor.position) > 0) && bytes.Compare(after, last) >= 0
}
