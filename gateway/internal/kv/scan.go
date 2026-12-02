package kv

import (
	"bytes"
	"context"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func (h *Handler) Scan(ctx context.Context, req *connect.Request[pb.ScanRequest]) (*connect.Response[pb.ScanResponse], error) {
	ctx, cancel := context.WithTimeout(ctx, callDeadline)
	defer cancel()
	input := req.Msg
	if err := validateRequest(input.GetKeyspaceId(), input); err != nil {
		return nil, err
	}
	if input.Limit > maxOperations {
		return nil, status(connect.CodeResourceExhausted, "Scan page limit exceeds 128")
	}
	if err := validateReadView(input.ReadView); err != nil {
		return nil, err
	}
	start, end, err := physicalRangeBounds(input.KeyspaceId, input.Range)
	if err != nil {
		return nil, err
	}
	cursor, err := parseScanCursor(input.PageToken, input.KeyspaceId, start, end)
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
		func(ctx context.Context, route *cluster.ShardRoute, client clusterv1connect.StoreKVServiceClient) (*pb.ScanResponse, error) {
			if cursor.incarnation != nil && !bytes.Equal(cursor.incarnation, route.Target.ClusterIncarnation) {
				return nil, invalidScanCursor()
			}
			bounds := &cluster.PhysicalKeyRange{
				Start: cursor.position,
				End:   upperBound(end, route.Range.End),
			}
			request := &cluster.ScanRequest{
				Target: route.Target, KeyspaceId: input.KeyspaceId, PhysicalRange: bounds, Limit: input.Limit, ReadView: input.ReadView,
			}
			if cursor.exclusive {
				request.PhysicalAfterKey = cursor.position
			}
			reply, err := client.Scan(ctx, connect.NewRequest(request))
			if err != nil {
				return nil, err
			}
			return scanPage(input.KeyspaceId, start, end, cursor, route, bounds, reply.Msg)
		})
}

func scanPage(id uint32, start, end []byte, cursor scanCursor, route *cluster.ShardRoute, bounds *cluster.PhysicalKeyRange, result *cluster.ScanResponse) (*pb.ScanResponse, error) {
	if (result.HasMore && len(result.Records) == 0) || len(result.Records) > maxOperations ||
		len(route.Target.ClusterIncarnation) == 0 || len(route.Target.ClusterIncarnation) > maxClusterIncarnationBytes {
		return nil, status(connect.CodeInternal, "Store returned a Scan page without a valid continuation")
	}
	physicalKeys := make([][]byte, 0, len(result.Records))
	for _, record := range result.Records {
		physicalKey := physicalPosition(id, record.GetKey())
		if !validKey(record.GetKey()) || !contains(bounds, physicalKey) ||
			(cursor.exclusive && bytes.Compare(physicalKey, cursor.position) <= 0) ||
			(len(physicalKeys) != 0 && bytes.Compare(physicalKeys[len(physicalKeys)-1], physicalKey) >= 0) {
			return nil, status(connect.CodeInternal, "Store returned an out-of-range or unordered key")
		}
		physicalKeys = append(physicalKeys, physicalKey)
	}
	page := &pb.ScanResponse{Records: result.Records, ReadView: result.ReadView}
	for {
		page.NextPageToken = nil
		next := scanCursor{incarnation: route.Target.ClusterIncarnation}
		switch {
		case result.HasMore || len(page.Records) < len(result.Records):
			if len(page.Records) == 0 {
				return nil, status(connect.CodeResourceExhausted, "Scan record and cursor exceed the response budget")
			}
			next.position = physicalKeys[len(page.Records)-1]
			next.exclusive = true
		case route.Range.End != nil && (end == nil || bytes.Compare(route.Range.End, end) < 0):
			next.position = route.Range.End
		}
		if next.position != nil {
			page.NextPageToken = encodeScanCursor(next, id, start, end)
		}
		if proto.Size(page) <= MaxMessageBytes {
			return page, nil
		}
		if len(page.Records) == 0 {
			return nil, status(connect.CodeResourceExhausted, "Scan response exceeds the encoded budget")
		}
		page.Records = page.Records[:len(page.Records)-1]
	}
}
