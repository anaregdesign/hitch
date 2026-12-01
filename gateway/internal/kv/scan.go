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
	if err := validateView(input.ReadView); err != nil {
		return nil, err
	}
	start, end, err := rangeBounds(input.KeyspaceId, input.Range)
	if err != nil {
		return nil, err
	}
	pos, err := parseCursor(input.PageToken, input.KeyspaceId, start, end)
	if err != nil {
		return nil, err
	}
	if pos.incarnation != nil {
		route, err := h.routes.Lookup(ctx, pos.key)
		if err == nil && !bytes.Equal(pos.incarnation, route.Target.ClusterIncarnation) {
			route, err = h.routes.Refresh(ctx, pos.key)
			if err != nil {
				return nil, unavailable(ctx)
			}
			if !bytes.Equal(pos.incarnation, route.Target.ClusterIncarnation) {
				return nil, invalidCursor()
			}
		}
	}
	return readReplica(ctx, h.routes, pos.key,
		func(ctx context.Context, route *cluster.ShardRoute, store clusterv1connect.StoreKVServiceClient) (*pb.ScanResponse, error) {
			if pos.incarnation != nil && !bytes.Equal(pos.incarnation, route.Target.ClusterIncarnation) {
				return nil, invalidCursor()
			}
			bounds := &cluster.PhysicalKeyRange{
				Start: pos.key,
				End:   upperBound(end, route.Range.End),
			}
			request := &cluster.ScanRequest{
				Target: route.Target, KeyspaceId: input.KeyspaceId, PhysicalRange: bounds, Limit: input.Limit, ReadView: input.ReadView,
			}
			if pos.exclusive {
				request.PhysicalAfterKey = pos.key
			}
			reply, err := store.Scan(ctx, connect.NewRequest(request))
			if err != nil {
				return nil, err
			}
			return scanPage(input.KeyspaceId, start, end, pos, route, bounds, reply.Msg)
		})
}

func scanPage(id uint32, start, end []byte, pos position, route *cluster.ShardRoute, bounds *cluster.PhysicalKeyRange, result *cluster.ScanResponse) (*pb.ScanResponse, error) {
	if (result.HasMore && len(result.Records) == 0) || len(result.Records) > maxOperations ||
		len(route.Target.ClusterIncarnation) == 0 || len(route.Target.ClusterIncarnation) > maxIncarnation {
		return nil, status(connect.CodeInternal, "Store returned a Scan page without a valid continuation")
	}
	addresses := make([][]byte, 0, len(result.Records))
	for _, record := range result.Records {
		key := physical(id, record.GetKey())
		if !validKey(record.GetKey()) || !contains(bounds, key) ||
			(pos.exclusive && bytes.Compare(key, pos.key) <= 0) ||
			(len(addresses) != 0 && bytes.Compare(addresses[len(addresses)-1], key) >= 0) {
			return nil, status(connect.CodeInternal, "Store returned an out-of-range or unordered key")
		}
		addresses = append(addresses, key)
	}
	page := &pb.ScanResponse{Records: result.Records, ReadView: result.ReadView}
	for {
		page.NextPageToken = nil
		next := position{incarnation: route.Target.ClusterIncarnation}
		switch {
		case result.HasMore || len(page.Records) < len(result.Records):
			if len(page.Records) == 0 {
				return nil, status(connect.CodeResourceExhausted, "Scan record and cursor exceed the response budget")
			}
			next.key = addresses[len(page.Records)-1]
			next.exclusive = true
		case route.Range.End != nil && (end == nil || bytes.Compare(route.Range.End, end) < 0):
			next.key = route.Range.End
		}
		if next.key != nil {
			page.NextPageToken = encodeCursor(next, id, start, end)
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
