package sdk

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"connectrpc.com/connect"
	messaging "github.com/anaregdesign/hitch/pb/hitch/messaging/v1"
	"google.golang.org/protobuf/proto"
)

type rosterBackend struct {
	positions int
	applied   []*ClusterControlRequest
	fail      int
}

func (b *rosterBackend) Close() {}
func (b *rosterBackend) inspect(_ context.Context, in *messaging.InspectRequest) (*ClusterInspectResponse, error) {
	return &ClusterInspectResponse{Incarnation: []byte("cluster"), RoutingRevision: 9, Partitions: uint32(b.positions)}, nil
}
func (b *rosterBackend) control(_ context.Context, in *ClusterControlRequest) (*ClusterControlResponse, error) {
	if in.RoutingRevision != 9 || in.ExpectedRevision != uint64(in.Topic.Partition) {
		return nil, fmt.Errorf("lost input binding")
	}
	if int(in.Topic.Partition) == b.fail {
		return nil, context.DeadlineExceeded
	}
	b.applied = append(b.applied, proto.CloneOf(in))
	return &ClusterControlResponse{Revision: in.ExpectedRevision + 1}, nil
}
func TestRebalanceAboveBootstrapLimits(t *testing.T) {
	b := &rosterBackend{positions: 1000, fail: 257}
	a := MessagingAdmin{backend: b, timeout: time.Second}
	p := RebalancePlan{Keyspace: "shop", TopicID: "orders", Group: "jobs", Reason: "roster change", Revision: 2, RoutingRevision: 9, ClusterIncarnation: []byte("cluster")}
	for i := range b.positions {
		p.ExpectedRevisions = append(p.ExpectedRevisions, uint64(i))
	}
	for i := range 257 {
		p.Workers = append(p.Workers, Worker{Principal: "principal", Consumer: "worker-" + strconv.Itoa(i)})
	}
	result, err := a.Rebalance(t.Context(), p)
	if err == nil || len(result) != 257 || len(b.applied) != 257 {
		t.Fatalf("partial result=%d %v", len(result), err)
	}
	b.fail = -1
	result, err = a.Rebalance(t.Context(), p)
	if err != nil || len(result) != 1000 {
		t.Fatalf("all positions %d %v", len(result), err)
	}
	for i, r := range b.applied[:257] {
		if r.Assignment.Consumer != b.applied[i+257].Assignment.Consumer {
			t.Fatal("different retry winner")
		}
	}
	p.RoutingRevision = 8
	_, err = a.Rebalance(t.Context(), p)
	if connect.CodeOf(err) != connect.CodeAborted || len(b.applied) != 1257 {
		t.Fatalf("stale layout: %v", err)
	}
}
