package node

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestRaftPeerSalvagesValidGroupAfterRetirement(t *testing.T) {
	const source, target, replacement = 1, 2, 3
	const valid, retired = catalogGroupID + 1, catalogGroupID + 2
	incarnation := []byte{1}
	group, err := consensus.Open(consensus.Config{
		ID: target, InitialVoters: []uint64{source, target}, Dir: t.TempDir(), Tick: time.Hour,
		Apply: func(uint64, []byte) ([]byte, error) { return nil, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })
	receiver := &Node{
		cfg:        config.Config{StoreID: target, Incarnation: incarnation},
		storePeers: map[uint64]*storePeer{source: {storeID: source}},
		replicas: map[uint64]*raftReplica{
			valid:   {replicaID: target, raft: group, replicaStores: map[uint64]uint64{source: source}},
			retired: {replicaID: replacement},
		},
	}
	_, handler := clusterv1connect.NewRaftTransportServiceHandler(receiver)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		// The Store HTTP wrapper normally supplies this identity after mTLS.
		ctx := context.WithValue(req.Context(), callerIdentityKey{}, identity.Store(source))
		handler.ServeHTTP(w, req.WithContext(ctx))
	}))
	t.Cleanup(server.Close)
	var attempts [][]uint64
	var deadlines []time.Time
	client := clusterv1connect.NewRaftTransportServiceClient(server.Client(), server.URL,
		connect.WithInterceptors(connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
			return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
				deadline, _ := ctx.Deadline()
				deadlines = append(deadlines, deadline)
				var groups []uint64
				for _, message := range req.Any().(*cluster.SendMessagesRequest).GetMessages() {
					groups = append(groups, message.GetShardId())
				}
				attempts = append(attempts, groups)
				return next(ctx, req)
			}
		})))
	payload, err := marshalPeerMessage(&raftpb.Message{
		Type: raftpb.MsgHeartbeat.Enum(), Term: proto.Uint64(1), From: proto.Uint64(source), To: proto.Uint64(target),
	})
	if err != nil {
		t.Fatal(err)
	}
	message := func(group uint64) *cluster.RaftMessage {
		return &cluster.RaftMessage{ShardId: group, SourceReplicaId: source, TargetReplicaId: target, Payload: payload}
	}
	sender := &Node{ctx: t.Context()}
	sender.deliverBatch(&storePeer{raft: client}, &cluster.SendMessagesRequest{
		SourceStoreId: source, TargetStoreId: target, ClusterIncarnation: incarnation,
		Messages: []*cluster.RaftMessage{message(valid), message(retired), message(valid)},
	})
	if want := [][]uint64{{valid, retired, valid}, {valid, valid}, {retired}}; !reflect.DeepEqual(attempts, want) {
		t.Fatalf("attempts = %v, want %v", attempts, want)
	}
	if deadlines[0].IsZero() || deadlines[0] != deadlines[1] || deadlines[0] != deadlines[2] {
		t.Fatalf("attempts did not share the deadline: %v", deadlines)
	}
	state, err := group.Status(t.Context())
	if err != nil || state.GetTerm() != 1 || state.Lead != source {
		t.Fatalf("valid group's heartbeat was not admitted: state %v, error %v", state, err)
	}
}

type deniedPeerService struct {
	clusterv1connect.UnimplementedRaftTransportServiceHandler
	err error
}

func (s deniedPeerService) SendMessages(context.Context, *connect.Request[cluster.SendMessagesRequest]) (*connect.Response[cluster.SendMessagesResponse], error) {
	return nil, s.err
}

func TestRaftPeerDoesNotSalvageOtherFailures(t *testing.T) {
	const first, second = catalogGroupID + 1, catalogGroupID + 2
	for _, test := range []struct {
		name   string
		groups []uint64
		err    error
		local  bool
	}{
		{name: "role denied", groups: []uint64{first, second}, err: connect.NewError(connect.CodePermissionDenied, errors.New("role denied"))},
		{name: "unavailable", groups: []uint64{first, second}, err: connect.NewError(connect.CodeUnavailable, errors.New("unavailable"))},
		{name: "one group", groups: []uint64{first, first}, err: raftMembershipError("retired")},
		{name: "catalog Raft group", groups: []uint64{catalogGroupID, first}, err: raftMembershipError("retired")},
		{name: "local error", groups: []uint64{first, second}, err: raftMembershipError("local failure"), local: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, handler := clusterv1connect.NewRaftTransportServiceHandler(deniedPeerService{err: test.err})
			server := httptest.NewServer(handler)
			t.Cleanup(server.Close)
			attempts := 0
			client := clusterv1connect.NewRaftTransportServiceClient(server.Client(), server.URL,
				connect.WithInterceptors(connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
					return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
						attempts++
						if test.local {
							return nil, test.err
						}
						return next(ctx, req)
					}
				})))
			batch := &cluster.SendMessagesRequest{}
			for _, group := range test.groups {
				batch.Messages = append(batch.Messages, &cluster.RaftMessage{ShardId: group})
			}
			(&Node{ctx: t.Context()}).deliverBatch(&storePeer{raft: client}, batch)
			if attempts != 1 {
				t.Fatalf("attempts = %d, want 1", attempts)
			}
		})
	}
}
