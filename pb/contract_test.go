package pb_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"
	admin "github.com/anaregdesign/hitch/pb/hitch/admin/v1"
	"github.com/anaregdesign/hitch/pb/hitch/admin/v1/adminv1connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestPublicKVWireShape(t *testing.T) {
	const keyspace = math.MaxUint32
	apply := &kv.ApplyRequest{
		KeyspaceId: keyspace,
		Checks:     []*kv.Check{{Key: []byte("guard"), Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}}},
		Mutations:  []*kv.Mutation{{Key: []byte("other"), Operation: &kv.Mutation_PutValue{PutValue: []byte{}}}},
	}
	fields := apply.ProtoReflect().Descriptor().Fields()
	if fields.Len() != 3 || fields.ByName("checks") == nil || fields.ByName("mutations") == nil {
		t.Fatal("public Apply must accept exactly keyspace_id, checks and mutations")
	}
	for _, request := range []proto.Message{
		&kv.GetRequest{KeyspaceId: keyspace, Key: []byte("k")},
		&kv.BatchGetRequest{KeyspaceId: keyspace, Keys: [][]byte{[]byte("k")}},
		&kv.ScanRequest{KeyspaceId: keyspace},
		apply,
	} {
		message := request.ProtoReflect().Descriptor()
		t.Run(string(message.Name()), func(t *testing.T) {
			field := message.Fields().ByNumber(1)
			if field == nil || field.Name() != "keyspace_id" || field.Kind() != protoreflect.Uint32Kind || field.Cardinality() != protoreflect.Optional {
				t.Fatalf("%s field 1 must be a singular uint32 keyspace_id", message.Name())
			}
			checkWireRoundTrip(t, request)
		})
	}
}

func TestRaftIncarnationOnTheWire(t *testing.T) {
	incarnation := []byte("restored-cluster")
	checkWireRoundTrip(t, &cluster.SendMessagesRequest{ClusterIncarnation: incarnation})
	checkWireRoundTrip(t, &cluster.InstallSnapshotRequest{Frame: &cluster.InstallSnapshotRequest_Header{
		Header: &cluster.SnapshotHeader{Shard: &cluster.ShardTarget{ClusterIncarnation: incarnation}},
	}})
}

func checkWireRoundTrip(t *testing.T, message proto.Message) {
	t.Helper()
	wire, err := proto.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	got := message.ProtoReflect().New().Interface()
	if err := proto.Unmarshal(wire, got); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(got, message) {
		t.Fatalf("decoded %v, want %v", got, message)
	}
}

func TestTopologyOperationIDOverConnect(t *testing.T) {
	id := &cluster.TopologyChangeId{ClusterIncarnation: []byte("restored-cluster"), RequestId: []byte("0123456789abcdef")}
	split := &cluster.SubmitTopologyChangeRequest{Id: id, Change: &cluster.SubmitTopologyChangeRequest_SplitShard{
		SplitShard: &cluster.SplitShard{
			Target:           &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: id.ClusterIncarnation},
			PhysicalSplitKey: []byte{0, 0, 0, 1, 'm'},
		},
	}}
	mux := http.NewServeMux()
	submit := clusterv1connect.TopologyAdminServiceSubmitTopologyChangeProcedure
	mux.Handle(submit, connect.NewUnaryHandler(submit, func(_ context.Context, req *connect.Request[cluster.SubmitTopologyChangeRequest]) (*connect.Response[cluster.SubmitTopologyChangeResponse], error) {
		if !proto.Equal(req.Msg, split) {
			t.Errorf("decoded topology request %v, want %v", req.Msg, split)
		}
		return connect.NewResponse(&cluster.SubmitTopologyChangeResponse{Operation: &cluster.TopologyChange{Id: req.Msg.Id}}), nil
	}))
	get := clusterv1connect.TopologyAdminServiceGetTopologyChangeProcedure
	mux.Handle(get, connect.NewUnaryHandler(get, func(_ context.Context, req *connect.Request[cluster.GetTopologyChangeRequest]) (*connect.Response[cluster.GetTopologyChangeResponse], error) {
		return connect.NewResponse(&cluster.GetTopologyChangeResponse{Operation: &cluster.TopologyChange{Id: req.Msg.Id}}), nil
	}))
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := clusterv1connect.NewTopologyAdminServiceClient(server.Client(), server.URL)
	submitted, err := client.SubmitTopologyChange(t.Context(), connect.NewRequest(split))
	if err != nil {
		t.Fatal(err)
	}
	observed, err := client.GetTopologyChange(t.Context(), connect.NewRequest(&cluster.GetTopologyChangeRequest{Id: submitted.Msg.GetOperation().GetId()}))
	if err != nil {
		t.Fatal(err)
	}
	if got := observed.Msg.GetOperation().GetId(); !proto.Equal(got, id) {
		t.Fatalf("GetTopologyChange returned %v, want %v", got, id)
	}
}

func TestRotationMismatchOverConnect(t *testing.T) {
	desired := sha256.Sum256([]byte("desired"))
	active := sha256.Sum256([]byte("active"))
	request := &admin.RotateCredentialsRequest{
		Target:            &admin.InstanceTarget{Instance: &admin.InstanceTarget_StoreId{StoreId: 3}},
		DesiredGeneration: desired[:],
	}
	want := &admin.CredentialRotationFailure{
		Reason:           admin.CredentialRotationFailureReason_CREDENTIAL_ROTATION_FAILURE_REASON_GENERATION_MISMATCH,
		ActiveGeneration: active[:],
	}
	detail, err := connect.NewErrorDetail(want)
	if err != nil {
		t.Fatal(err)
	}
	method := adminv1connect.CredentialAdminServiceRotateCredentialsProcedure
	server := httptest.NewServer(connect.NewUnaryHandler(method, func(_ context.Context, req *connect.Request[admin.RotateCredentialsRequest]) (*connect.Response[admin.RotateCredentialsResponse], error) {
		if !proto.Equal(req.Msg, request) {
			t.Errorf("decoded rotation request %v, want %v", req.Msg, request)
		}
		mismatch := connect.NewError(connect.CodeFailedPrecondition, errors.New("staged generation differs"))
		mismatch.AddDetail(detail)
		return nil, mismatch
	}))
	t.Cleanup(server.Close)
	client := adminv1connect.NewCredentialAdminServiceClient(server.Client(), server.URL)
	_, err = client.RotateCredentials(t.Context(), connect.NewRequest(request))
	var rpcErr *connect.Error
	if !errors.As(err, &rpcErr) || rpcErr.Code() != connect.CodeFailedPrecondition || len(rpcErr.Details()) != 1 {
		t.Fatalf("expected a FailedPrecondition with one detail, got %v", err)
	}
	got, err := rpcErr.Details()[0].Value()
	if err != nil || !proto.Equal(got, want) {
		t.Fatalf("decoded detail %v (error %v), want %v", got, err, want)
	}
}
