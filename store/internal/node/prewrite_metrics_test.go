package node

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

// Hold Apply so all 256 proposals stay pending when the next one arrives.
func fullRaftProposalQueue(t *testing.T, ctx context.Context) error {
	t.Helper()
	started := make(chan struct{}, 1)
	resume := make(chan struct{})
	group, err := consensus.Open(consensus.Config{
		ID: 1, InitialVoters: []uint64{1}, Dir: t.TempDir(),
		Apply: func(_ uint64, cmd []byte) ([]byte, error) {
			if len(cmd) != 0 {
				select {
				case started <- struct{}{}:
				default:
				}
				<-resume
			}
			return nil, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	defer close(resume)
	campaignForMetricsTest(t, ctx, group)
	commands := make([]consensus.OrderedCommand, 256)
	for i := range commands {
		commands[i].Value = []byte("hold")
	}
	if _, err := group.EnqueueOrderedProposals(ctx, commands); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("ordered proposals never reached Apply")
	}
	_, err = group.Propose(ctx, []byte("next"))
	if !errors.Is(err, consensus.ErrBusy) {
		t.Fatalf("saturated Raft proposal queue returned %v", err)
	}
	return proposalError(err)
}

func TestPrewriteRejectionMetrics(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	instance := &Node{ctx: ctx, cfg: config.Config{DataDir: t.TempDir()}}
	ops := instance.StartMaintenance(MaintenanceOptions{Interval: -1, MinFreeBytes: ^uint64(0)})
	instance.operations = ops
	table := keyLatchTable{
		held:    map[string]chan struct{}{"hot": make(chan struct{})},
		waiters: map[string]int{"hot": maxPrewriteLatchWaitersPerKey},
	}
	_, latchErr := table.acquire(ctx, []string{"cold", "hot"}, nil)
	if _, leaked := table.held["cold"]; !errors.Is(latchErr, errPrewriteLatchFull) || errors.Is(latchErr, consensus.ErrBusy) || leaked {
		t.Fatalf("latch capacity rejection = %v, remaining locks = %v", latchErr, table.held)
	}
	raftErr := fullRaftProposalQueue(t, ctx)
	backlogErr := instance.admission.checkBacklog(mvcc.PersistenceDebt{Frames: 48, Oldest: time.Second})
	_, diskErr := instance.admitWrite(new(mvcc.Machine), 1)

	// Pass independent failures through the actual Connect interceptor and
	// verify that the wire code stays stable while the local cause is retained.
	cases := []struct {
		primary bool
		err     error
		code    connect.Code
		message string
	}{
		{true, proposalError(latchErr), connect.CodeResourceExhausted, "prewrite key latch waiter limit reached"},
		{false, raftErr, connect.CodeResourceExhausted, "Raft replica proposal queue is full"},
		{true, backlogErr, connect.CodeResourceExhausted, "persistence backlog"},
		{false, diskErr, connect.CodeResourceExhausted, "disk reserve"},
		{true, stateError(mvcc.ErrTooLarge, nil), connect.CodeResourceExhausted, "exceeds its limit"},
		{true, stateError(mvcc.ErrTxnConflict, nil), connect.CodeAborted, ""},
		{false, proposalError(context.Canceled), connect.CodeCanceled, ""},
	}
	handler := connect.NewUnaryHandler(clusterv1connect.TransactionServicePrewriteProcedure,
		func(_ context.Context, req *connect.Request[cluster.PrewriteRequest]) (*connect.Response[cluster.PrewriteResponse], error) {
			return nil, cases[req.Msg.Transaction.StartTs].err
		}, connect.WithInterceptors(ops.Interceptor()))
	server := httptest.NewServer(handler)
	defer server.Close()
	client := clusterv1connect.NewTransactionServiceClient(server.Client(), server.URL)
	for i, tc := range cases {
		req := &cluster.PrewriteRequest{Transaction: &cluster.TxnRef{StartTs: uint64(i)}}
		if tc.primary {
			req.Primary = &cluster.PrimaryPrewrite{}
		}
		_, err := client.Prewrite(ctx, connect.NewRequest(req))
		if connect.CodeOf(err) != tc.code || !strings.Contains(err.Error(), tc.message) {
			t.Errorf("case %d got %v, want %s %q", i, err, tc.code, tc.message)
		}
	}
	body := string(ops.renderMetrics())
	const metric = "hitch_store_prewrite_rejected_total"
	if strings.Count(body, metric+"{") != 10 {
		t.Fatal("each role needs one series per cause, including zero counts")
	}
	for _, expected := range []string{
		"# TYPE " + metric + " counter",
		metric + `{role="primary",reason="latch"} 1`,
		metric + `{role="secondary",reason="latch"} 0`,
		metric + `{role="secondary",reason="raft_proposal"} 1`,
		metric + `{role="primary",reason="raft_proposal"} 0`,
		metric + `{role="primary",reason="backlog"} 1`,
		metric + `{role="secondary",reason="backlog"} 0`,
		metric + `{role="secondary",reason="disk"} 1`,
		metric + `{role="primary",reason="disk"} 0`,
		metric + `{role="primary",reason="other"} 1`,
		metric + `{role="secondary",reason="other"} 0`,
		`hitch_store_rpc_requests_total{operation="prewrite",outcome="resource_exhausted"} 5`,
		`hitch_store_rpc_requests_total{operation="prewrite",outcome="transaction_conflict"} 1`,
		`hitch_store_write_backlog_rejected_total 1`,
		`hitch_store_write_backlog_rejected_by_reason_total{reasons="frames+oldest"} 1`,
		`hitch_store_write_disk_rejected_total 1`,
	} {
		if !strings.Contains(body, expected+"\n") {
			t.Errorf("missing metric %q", expected)
		}
	}
}
