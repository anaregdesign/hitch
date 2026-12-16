package sdk_test

import (
	"fmt"

	"github.com/anaregdesign/hitch/sdk"
)

func ExampleApplyRequest() {
	key := []byte("orders/7")
	request := &sdk.ApplyRequest{
		Checks: []*sdk.Check{{
			Key:       key,
			Condition: &sdk.Check_Existence{Existence: sdk.Existence_EXISTENCE_ABSENT},
		}},
		Mutations:    []*sdk.Mutation{sdk.PutMutation(key, []byte("paid"))},
		Publications: []*sdk.Publication{{TopicId: "orders", Key: key, Payload: []byte("paid")}},
	}
	fmt.Printf("%s %s\n", request.Checks[0].GetExistence(), request.Mutations[0].GetPutValue())
	// Output: EXISTENCE_ABSENT paid
}

func ExampleClusterControlRequest() {
	// Use the incarnation and revision from the latest admin.Inspect call.
	create := func(state *sdk.ClusterInspectResponse, topic *sdk.ClusterTopicPartition) *sdk.ClusterControlRequest {
		return &sdk.ClusterControlRequest{
			Topic: topic, Group: "billing", Reason: "process new orders",
			ExpectedIncarnation: state.Incarnation, ExpectedRevision: state.Revision,
			Action: sdk.ClusterControlAction_CONTROL_ACTION_CREATE,
			Start:  &sdk.ClusterControlRequest_Earliest{Earliest: true},
			Policy: &sdk.ClusterSubscriptionPolicy{
				Principals: []string{"billing"}, Kind: sdk.ClusterEventKind_EVENT_KIND_PUBLICATION,
			},
		}
	}
	request := create(&sdk.ClusterInspectResponse{Incarnation: []byte("example")}, &sdk.ClusterTopicPartition{Keyspace: "shop", TopicId: "orders"})
	fmt.Println(request.Topic.TopicId, request.GetEarliest())
	// Output: orders true
}
