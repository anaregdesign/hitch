package sdk

import (
	"connectrpc.com/connect"
	"context"
	"errors"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/sdk/internal/routing"
	"google.golang.org/protobuf/proto"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

type watchResponder struct {
	count, active atomic.Int32
	proceed       chan struct{}
	invalid       bool
}

func (r *watchResponder) WatchAssignments(ctx context.Context, request *connect.Request[cluster.WatchAssignmentsRequest], stream *connect.ServerStream[cluster.WatchAssignmentsResponse]) error {
	r.active.Add(1)
	defer r.active.Add(-1)
	q := request.Msg
	if len(q.Items) != 1000 || len(q.Consumers) != 1000 {
		return badAssignmentResult()
	}
	if r.invalid {
		return stream.Send(&cluster.WatchAssignmentsResponse{Revision: 1, Assigned: []uint32{1, 1}})
	}
	switch r.count.Add(1) {
	case 1:
		if err := stream.Send(&cluster.WatchAssignmentsResponse{Revision: 1, Assigned: []uint32{0, 999}}); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-r.proceed:
		}
		return stream.Send(&cluster.WatchAssignmentsResponse{Revision: 3, Assigned: []uint32{1}})
	case 2:
		return connect.NewError(connect.CodeUnavailable, errors.New("leadership moved"))
	default:
		if q.ResumeRevision != 2 {
			return badAssignmentResult()
		}
		if err := stream.Send(&cluster.WatchAssignmentsResponse{Revision: 3, Assigned: []uint32{3, 5}}); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}
}

func TestAssignmentWatch(t *testing.T) {
	for _, invalid := range []bool{true, false} {
		r := &watchResponder{proceed: make(chan struct{}), invalid: invalid}
		_, handler := clusterv1connect.NewAssignmentWatchServiceHandler(r)
		server := httptest.NewServer(handler)
		defer server.Close()
		f := &fixturePlan{client: &routing.MessageClient{AssignmentWatchServiceClient: clusterv1connect.NewAssignmentWatchServiceClient(server.Client(), server.URL)}}
		c := newClient(f, time.Minute)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		p := positionsForTest(1000)
		if _, err := c.WatchAssignments(ctx, append(p, p[1])); !errors.Is(err, ErrInvalidArgument) {
			t.Fatal("accepted duplicate")
		}
		w, err := c.WatchAssignments(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		first, err := w.Receive()
		if invalid {
			if connect.CodeOf(err) != connect.CodeDataLoss {
				t.Fatalf("malformed frame %v %v", first, err)
			}
			continue
		}
		if err != nil || first.Revision != 1 || !slices.Equal(first.Assigned, []int{0, 999}) {
			t.Fatal(first, err)
		}
		close(r.proceed)
		lost, err := w.Receive()
		if err != nil || lost.Revision != 2 || len(lost.Assigned) != 0 {
			t.Fatal(lost, err)
		}
		fresh, err := w.Receive()
		if err != nil || fresh.Revision != 3 || !slices.Equal(fresh.Assigned, []int{3, 5}) {
			t.Fatal(fresh, err)
		}
		c.stopStreams()
		if _, err := w.Receive(); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		server.Close()
		if r.active.Load() != 0 || r.count.Load() != 3 {
			t.Fatal("leak or repeated opens")
		}
	}
}

func TestAssignmentWatchPages(t *testing.T) {
	p := positionsForTest(watchPageMembers + 1)
	ids := make([]int, len(p))
	for i := range ids {
		ids[i] = i
	}
	b := &gatewayBackend{}
	chunks := b.assignmentPlan(t.Context(), p, ids, make([]AssignmentResult, len(p)), false, false)
	pages := watchPages(chunks, p, 0)
	if len(pages) != 2 || len(pages[0].indices) != watchPageMembers || pages[1].indices[0] != watchPageMembers {
		t.Fatal("incomplete page coverage")
	}
	for _, page := range pages {
		if len(page.gateway.Consumers) != len(page.gateway.Items) || proto.Size(page.gateway) > watchPageBytes {
			t.Fatal("invalid wire page")
		}
	}
}
