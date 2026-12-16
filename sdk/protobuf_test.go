package sdk_test

import (
	"context"
	"testing"

	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

// Existing clients can keep exact method signatures, including callbacks,
// instantiated generic results and both uses of the KV read API.
type reader interface {
	Get(context.Context, *kv.GetRequest) (*kv.GetResponse, error)
	BatchGet(context.Context, *kv.BatchGetRequest) (*kv.BatchGetResponse, error)
	Scan(context.Context, *kv.ScanRequest) (*kv.ScanResponse, error)
}

var (
	_ reader = (*sdk.Keyspace)(nil)
	_ reader = (*sdk.Snapshot)(nil)
	_ interface {
		Apply(context.Context, *kv.ApplyRequest) (*kv.ApplyResponse, error)
		RetryCAS(context.Context, sdk.CASOptions, func(context.Context, int) (*kv.ApplyRequest, error)) (*kv.ApplyResponse, error)
		BulkGet(context.Context, [][]byte) []sdk.BulkResult[kv.GetResponse]
		PreparePublish(context.Context, *kv.Publication) (*kv.ApplyRequest, error)
		Nack(context.Context, sdk.Subscription, []byte, string) (*cluster.NackResponse, error)
	} = (*sdk.Keyspace)(nil)
	_ interface {
		Control(context.Context, *cluster.ControlRequest) (*cluster.ControlResponse, error)
		Inspect(context.Context, *cluster.TopicPartition, string) (*cluster.InspectResponse, error)
	} = (*sdk.MessagingAdmin)(nil)
	_ []*cluster.TopicEvent = sdk.Delivery{}.Events
	_ kv.ErrorReason        = sdk.RPCError{}.Reason
)

func TestProtobufIdentity(t *testing.T) {
	put := &sdk.Mutation_PutValue{PutValue: []byte("value")}
	var wire *kv.Mutation = &sdk.Mutation{Operation: put}
	var alias *sdk.Mutation = wire
	if alias != wire || alias.Operation.(*kv.Mutation_PutValue) != put {
		t.Fatal("changed mutation or oneof identity")
	}
	topic := &sdk.ClusterTopicPartition{TopicId: "jobs", Partition: 3}
	if string(sdk.TopicAnchor(topic)) != string(contract.TopicAnchor(topic)) {
		t.Fatal("topic anchor differs from the routing contract")
	}
}
