package node

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"go.etcd.io/raft/v3/raftpb"
)

type transportMetricsService struct {
	clusterv1connect.UnimplementedRaftTransportServiceHandler
}

func (transportMetricsService) SendMessages(_ context.Context, req *connect.Request[cluster.SendMessagesRequest]) (*connect.Response[cluster.SendMessagesResponse], error) {
	if len(req.Msg.Messages) > 1 {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("unavailable test peer"))
	}
	return connect.NewResponse(new(cluster.SendMessagesResponse)), nil
}

func TestRaftPeerTransportMetrics(t *testing.T) {
	const shardGroupID = catalogGroupID + 1
	const peerID = 2
	_, handler := clusterv1connect.NewRaftTransportServiceHandler(transportMetricsService{})
	server := httptest.NewServer(handler)
	defer server.Close()
	p := &storePeer{storeID: peerID, outbound: newRaftPeerQueue(maxInternal - 64),
		raft: clusterv1connect.NewRaftTransportServiceClient(server.Client(), server.URL)}
	instance := &Node{ctx: t.Context(), storePeers: map[uint64]*storePeer{peerID: p}, replicas: map[uint64]*raftReplica{
		catalogGroupID: {replicaID: 1, replicaStores: map[uint64]uint64{peerID: peerID}},
		shardGroupID:   {replicaID: 1, replicaStores: map[uint64]uint64{peerID: peerID}},
	}}
	message := []*raftpb.Message{{From: new(uint64(1)), To: new(uint64(peerID)), Type: raftpb.MsgHeartbeat.Enum()}}
	drain := func(lane peerDispatchLane) {
		batch := make([]delivery, maxRaftBatch)
		batch = batch[:p.outbound.take(t.Context(), lane, batch)]
		instance.raftTransport.observeQueue(lane.role(), batch)
		instance.sendBatch(p, lane, batch)
		p.outbound.complete(lane, batch)
	}
	instance.enqueue(catalogGroupID, message)
	instance.enqueue(shardGroupID, message)
	drain(peerCatalogLane)
	drain(peerShardLane)
	oversized := []*raftpb.Message{{From: new(uint64(1)), To: new(uint64(peerID)), Type: raftpb.MsgApp.Enum(),
		Entries: []*raftpb.Entry{{Data: make([]byte, maxInternal)}},
	}}
	instance.enqueue(catalogGroupID, oversized)
	for range peerShardGroupMessages {
		if result := p.outbound.offer(delivery{group: shardGroupID, msg: message[0], size: 1}); result != peerOfferAccepted {
			t.Fatalf("data setup offer result = %v", result)
		}
	}
	instance.enqueue(shardGroupID, message)

	// The fixture has no real local group to report unreachable. The source
	// IDs in this batch therefore differ from the assigned local replica.
	instance.deliverBatch(p, &cluster.SendMessagesRequest{Messages: []*cluster.RaftMessage{
		{ShardId: shardGroupID, SourceReplicaId: 3}, {ShardId: shardGroupID, SourceReplicaId: 3},
	}})
	var metrics bytes.Buffer
	instance.raftTransport.write(&metrics)
	for _, expected := range []string{
		`hitch_store_raft_peer_queue_duration_seconds_count{group="catalog"} 1`,
		`hitch_store_raft_peer_queue_duration_seconds_count{group="data"} 1`,
		`hitch_store_raft_peer_queue_rejections_total{group="catalog",reason="byte_limit"} 1`,
		`hitch_store_raft_peer_queue_rejections_total{group="data",reason="message_limit"} 1`,
		`hitch_store_raft_peer_send_duration_seconds_count{group="catalog",outcome="ok"} 1`,
		`hitch_store_raft_peer_send_duration_seconds_count{group="data",outcome="ok"} 1`,
		`hitch_store_raft_peer_send_duration_seconds_count{group="data",outcome="unavailable"} 1`,
		`hitch_store_raft_peer_messages_attempted_total{group="catalog"} 1`,
		`hitch_store_raft_peer_messages_attempted_total{group="data"} 3`,
		`hitch_store_raft_peer_standby_batches_total 0`,
	} {
		if !strings.Contains(metrics.String(), expected+"\n") {
			t.Errorf("missing metric %q", expected)
		}
	}
}
