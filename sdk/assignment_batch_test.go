package sdk

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/sdk/internal/routing"
	"google.golang.org/protobuf/proto"
)

// A real Connect transport around an instrumented per-position state
// machine. After the first RPC fail over to a new owner for one position.
type batchResponder struct {
	clusterv1connect.UnimplementedAssignmentBatchServiceHandler
	clusterv1connect.UnimplementedMessagingServiceHandler
	calls, traffic, active, peak atomic.Int64
	cancel                       context.CancelFunc
	releases                     atomic.Int64
}

func (h *batchResponder) begin(m proto.Message) func(proto.Message) {
	h.calls.Add(1)
	n := h.active.Add(1)
	for peak := h.peak.Load(); n > peak && !h.peak.CompareAndSwap(peak, n); peak = h.peak.Load() {
	}
	h.traffic.Add(int64(proto.Size(m)))
	return func(m proto.Message) { h.traffic.Add(int64(proto.Size(m))); h.active.Add(-1) }
}
func sampleState(topic *ClusterTopicPartition) *ClusterInspectResponse {
	return &ClusterInspectResponse{Incarnation: []byte("live"), RoutingRevision: 1, Owner: "owner", Exists: true, Generation: 3, Epoch: 5, NextOffset: uint64(topic.Partition), LeaseUntilMillis: time.Now().Add(time.Minute).UnixMilli()}
}
func (h *batchResponder) Inspect(_ context.Context, r *connect.Request[cluster.InspectRequest]) (*connect.Response[ClusterInspectResponse], error) {
	done := h.begin(r.Msg)
	out := sampleState(r.Msg.Topic)
	done(out)
	return connect.NewResponse(out), nil
}
func (h *batchResponder) InspectMany(ctx context.Context, r *connect.Request[cluster.InspectManyRequest]) (*connect.Response[cluster.InspectManyResponse], error) {
	done := h.begin(r.Msg)
	res := &cluster.InspectManyResponse{}
	defer done(res)
	if h.cancel != nil {
		h.cancel()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	for _, v := range r.Msg.Items {
		state := sampleState(v.Topic)
		if h.releases.Load() != 0 && v.Topic.Partition == 0 {
			state.Epoch += 2
		}
		res.Results = append(res.Results, &cluster.AssignmentResult{State: state, Attempted: true, Confirmed: true})
	}
	return connect.NewResponse(res), nil
}

func (h *batchResponder) ReleaseAssignments(_ context.Context, r *connect.Request[cluster.ReleaseAssignmentsRequest]) (*connect.Response[cluster.ReleaseAssignmentsResponse], error) {
	if h.releases.Add(1) == 1 {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("reply lost after position zero committed"))
	}
	if len(r.Msg.Items) != 1 || r.Msg.Items[0].Topic.Partition != 1 || r.Msg.Items[0].Epoch != 5 {
		return nil, connect.NewError(connect.CodeInternal, errors.New("retried a changed pin"))
	}
	return connect.NewResponse(&cluster.ReleaseAssignmentsResponse{Results: []*cluster.AssignmentResult{{Attempted: true, Confirmed: true}}}), nil
}

type fixturePlan struct {
	*directBackend
	client *routing.MessageClient
}

func (f *fixturePlan) assignmentPlan(_ context.Context, p []AssignmentPosition, ids []int, out []AssignmentResult, release, _ bool) []assignmentChunk {
	if release {
		return assignmentChunks(ids, func(i int) *cluster.ReleaseAssignmentRequest {
			return &cluster.ReleaseAssignmentRequest{Topic: assignmentTopic(p[i]), Epoch: *p[i].Subscription.ExpectedAssignmentEpoch}
		}, func(items []*cluster.ReleaseAssignmentRequest) *cluster.ReleaseAssignmentsRequest {
			return &cluster.ReleaseAssignmentsRequest{Items: items}
		}, f.client, nil, out)
	}
	return assignmentChunks(ids, func(i int) *cluster.InspectRequest {
		return &cluster.InspectRequest{Topic: assignmentTopic(p[i]), Group: p[i].Subscription.Group}
	}, func(items []*cluster.InspectRequest) *cluster.InspectManyRequest {
		return &cluster.InspectManyRequest{Items: items}
	}, f.client, nil, out)
}

func positionsForTest(n int) []AssignmentPosition {
	p := make([]AssignmentPosition, n)
	for i := range p {
		epoch := uint64(5)
		p[i] = AssignmentPosition{Keyspace: "space", Subscription: Subscription{TopicID: "topic", Group: fmt.Sprintf("group-%d", i), Partition: uint32(i % 32), Consumer: "owner", ClusterIncarnation: []byte("live"), Generation: 3, RoutingRevision: 1, ExpectedAssignmentEpoch: &epoch}}
	}
	return p
}
func TestAssignmentBatchFaults(t *testing.T) {
	h := &batchResponder{}
	f := &fixturePlan{client: &routing.MessageClient{AssignmentBatchServiceClient: h}}
	c := &Client{backend: f, operationTimeout: time.Minute}
	p := positionsForTest(2)
	r, err := c.ReleaseAssignments(t.Context(), p)
	if err != nil || len(r) != 2 || !r[0].Attempted || r[0].Confirmed || !errors.Is(r[0].Err, ErrUnavailable) || !r[1].Confirmed || r[1].Err != nil || h.releases.Load() != 2 {
		t.Fatal("unknown release crossed owner", r, err)
	}
	baseline := h.calls.Load()
	duplicate := append(positionsForTest(257), p[0])
	duplicate[257].Subscription.Consumer = "different"
	if _, err := c.InspectMany(t.Context(), duplicate); !errors.Is(err, ErrInvalidArgument) || h.calls.Load() != baseline {
		t.Fatal("dispatched duplicate")
	}
	for _, bad := range [][]AssignmentPosition{nil, {{}}, {{Keyspace: "k", Subscription: Subscription{TopicID: "test", Group: "group", Consumer: "c"}}}} {
		if _, err := c.ReleaseAssignments(t.Context(), bad); !errors.Is(err, ErrInvalidArgument) || h.releases.Load() != 2 {
			t.Fatal("dispatched malformed")
		}
	}
	expired, cancel := context.WithDeadline(t.Context(), time.Unix(0, 0))
	defer cancel()
	r, err = c.InspectMany(expired, p)
	if err != nil || h.calls.Load() != baseline || len(r) != 2 || r[1].Attempted || !errors.Is(r[0].Err, context.DeadlineExceeded) {
		t.Fatal("expired dispatch", r, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	h.cancel = cancel
	r, err = c.InspectMany(ctx, positionsForTest(8192))
	if err != nil || len(r) != 8192 || h.active.Load() != 0 || h.calls.Load()-baseline > 4 {
		t.Fatal("unbounded execution or missing join", err)
	}
	var dispatched int
	for _, x := range r {
		if x.Confirmed || !errors.Is(x.Err, context.Canceled) {
			t.Fatal("cancelled position lost", x)
		}
		if x.Attempted {
			dispatched++
		}
	}
	if dispatched == 0 || dispatched > 4*256 {
		t.Fatal(dispatched)
	}
}

func TestAssignmentBatchEncoding(t *testing.T) {
	ids := []int{1, 0, 2}
	out := make([]AssignmentResult, len(ids))
	for _, size := range []int{assignmentChunkBytes - 8, assignmentChunkBytes - 7} {
		chunks := assignmentChunks(ids, func(i int) *cluster.InspectRequest {
			if i == 0 {
				return &cluster.InspectRequest{Group: string(make([]byte, size))}
			}
			return &cluster.InspectRequest{}
		}, func(v []*cluster.InspectRequest) *cluster.InspectManyRequest {
			return &cluster.InspectManyRequest{Items: v}
		}, nil, nil, out)
		if size == assignmentChunkBytes-8 {
			if len(chunks) != 3 || proto.Size(chunks[1].request) != assignmentChunkBytes || chunks[1].indices[0] != 0 {
				t.Fatal("lost exact fit", len(chunks))
			}
		} else if !errors.Is(out[0].Err, ErrInvalidArgument) || out[0].Attempted {
			t.Fatal("accepted oversized item")
		}
	}
	x := AssignmentPosition{Subscription: Subscription{ClusterIncarnation: []byte("original")}}
	for _, reply := range []*cluster.AssignmentResult{nil, {Confirmed: true, Attempted: true, State: &ClusterInspectResponse{Incarnation: []byte("restored")}}, {Confirmed: true}, {Code: 100}} {
		if r := assignmentReply(x, reply, false); r.State != nil || r.Confirmed || r.Err == nil {
			t.Fatal("accepted malformed reply", r)
		}
	}
}

func TestAssignmentBatchWire(t *testing.T) {
	h := &batchResponder{}
	_, handler := clusterv1connect.NewAssignmentBatchServiceHandler(h)
	server := httptest.NewServer(handler)
	defer server.Close()
	f := &fixturePlan{client: &routing.MessageClient{AssignmentBatchServiceClient: clusterv1connect.NewAssignmentBatchServiceClient(server.Client(), server.URL)}}
	c := &Client{backend: f, operationTimeout: time.Minute}
	n := 8192
	positions := positionsForTest(n)
	results, err := c.InspectMany(t.Context(), positions)
	if err != nil || len(results) != n || h.calls.Load() != 32 || h.peak.Load() > 4 {
		t.Fatal("wire budget", err, len(results), h.calls.Load(), h.peak.Load())
	}
	for i, r := range results {
		if !r.Confirmed || r.State.NextOffset != uint64(positions[i].Subscription.Partition) {
			t.Fatal(i, r)
		}
	}
}

// Run separately to keep routine CI independent of latency.
// go test -run '^$' -bench AssignmentBatch -benchtime=1x -count=1
func BenchmarkAssignmentBatch(b *testing.B) {
	h := &batchResponder{}
	mux := http.NewServeMux()
	mux.Handle(clusterv1connect.NewAssignmentBatchServiceHandler(h))
	mux.Handle(clusterv1connect.NewMessagingServiceHandler(h))
	server := httptest.NewServer(mux)
	defer server.Close()
	f := &fixturePlan{client: &routing.MessageClient{
		AssignmentBatchServiceClient: clusterv1connect.NewAssignmentBatchServiceClient(server.Client(), server.URL),
		MessagingServiceClient:       clusterv1connect.NewMessagingServiceClient(server.Client(), server.URL),
	}}
	c := &Client{backend: f, operationTimeout: time.Minute}
	for _, n := range []int{1, 256, 8192} {
		positions := positionsForTest(n)
		for _, batch := range []bool{false, true} {
			b.Run(fmt.Sprintf("positions=%d/batch=%t", n, batch), func(b *testing.B) {
				h.calls.Store(0)
				h.traffic.Store(0)
				h.peak.Store(0)
				for b.Loop() {
					if batch {
						r, err := c.InspectMany(b.Context(), positions)
						if err != nil || len(r) != n {
							b.Fatal(err)
						}
						for _, s := range r {
							if !s.Confirmed {
								b.Fatal(s.Err)
							}
						}
					} else {
						for _, p := range positions {
							_, err := f.client.Inspect(b.Context(), connect.NewRequest(&cluster.InspectRequest{Topic: assignmentTopic(p), Group: p.Subscription.Group}))
							if err != nil {
								b.Fatal(err)
							}
						}
					}
				}
				b.ReportMetric(float64(h.calls.Load())/float64(b.N), "RPC/op")
				b.ReportMetric(float64(h.traffic.Load())/float64(b.N), "proto-bytes/op")
				b.ReportMetric(float64(h.peak.Load()), "peak-handlers")
			})
		}
	}
}
