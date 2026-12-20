package integration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func TestPercolatorCompose(t *testing.T) {
	env := os.Getenv("HITCH_COMPOSE_TXN_ENV")
	if env == "" {
		t.Skip("set HITCH_COMPOSE_TXN_ENV to the transaction fixture environment")
	}
	f := &fixture{t: t, env: env, setup: make(map[uint64]endpoint)}
	var admins []endpoint
	for id := uint64(1); id <= 3; id++ {
		f.setup[id] = f.client(id, "coordinator", identity.Identity{Role: identity.CoordinatorRole, ID: coordinator})
		admins = append(admins, f.client(id, "operator", identity.Identity{Role: identity.OperatorRole, ID: "test-operator"}))
	}
	public := topologyGateway(t, env)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	left, local, right := []byte{0x40, 'a'}, []byte{0x41, 'a'}, []byte{0xd0, 'a'}
	f.lookup(txnPhysical(left), 0)
	for until := time.Now().Add(5 * time.Second); ; {
		_, err := public.Get(ctx, connect.NewRequest(&kv.GetRequest{Keyspace: "default", Key: left}))
		if err == nil {
			break
		}
		if time.Now().After(until) {
			t.Fatalf("Gateway did not become ready: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	winner := concurrentReservation(t, ctx, public, left, local, right)
	leftRecord := transactionGet(t, ctx, public, "default", left)
	if leftRecord == nil || string(leftRecord.Value) != winner || len(leftRecord.Revision) == 0 {
		t.Fatalf("primary record does not match the committed reservation: %v", leftRecord)
	}
	for _, key := range [][]byte{local, right} {
		record := transactionGet(t, ctx, public, "default", key)
		if record == nil || string(record.Value) != winner || !bytes.Equal(record.Revision, leftRecord.Revision) {
			t.Fatalf("reservation key %x did not match the primary %v: %v", key, leftRecord, record)
		}
	}
	unwritten := []byte{0x44, 'z'}
	failed, err := withoutConflict(ctx, public, &kv.ApplyRequest{
		Keyspace:  "default",
		Checks:    []*kv.Check{{Key: right, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}}},
		Mutations: []*kv.Mutation{{Key: unwritten, Operation: &kv.Mutation_PutValue{PutValue: []byte("must not publish")}}},
	})
	if err != nil || failed.Msg.GetConditionFailed() == nil || failed.Msg.GetConditionFailed().CheckIndex != 0 ||
		transactionGet(t, ctx, public, "default", unwritten) != nil {
		t.Fatalf("secondary guard failure = %v, %v", failed, err)
	}
	deleted, err := withoutConflict(ctx, public, &kv.ApplyRequest{
		Keyspace:  "default",
		Checks:    []*kv.Check{{Key: left, Condition: &kv.Check_Revision{Revision: leftRecord.Revision}}},
		Mutations: []*kv.Mutation{{Key: right, Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}}}},
	})
	if err != nil || deleted.Msg.GetApplied() == nil || len(deleted.Msg.GetApplied().Revision) != 0 ||
		transactionGet(t, ctx, public, "default", right) != nil {
		t.Fatalf("cross-shard guarded delete = %v, %v", deleted, err)
	}
	f.commitAfterSplit(ctx, public, admins)
	f.awaitAbandonedRollback(ctx, public)
}

func txnPhysical(key []byte) []byte { return mvcc.PhysicalPosition("default", key) }

func withoutConflict(ctx context.Context, public kvv1connect.KVServiceClient, request *kv.ApplyRequest) (*connect.Response[kv.ApplyResponse], error) {
	for attempt := 0; ; attempt++ {
		response, err := public.Apply(ctx, connect.NewRequest(request))
		if connect.CodeOf(err) != connect.CodeAborted || attempt == 20 || ctx.Err() != nil {
			return response, err
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func concurrentReservation(t *testing.T, ctx context.Context, public kvv1connect.KVServiceClient, keys ...[]byte) string {
	t.Helper()
	type outcome struct {
		value string
		err   error
	}
	results := make(chan outcome, 2)
	for _, contender := range []string{"first", "second"} {
		go func() {
			request := &kv.ApplyRequest{Keyspace: "default"}
			for _, key := range keys {
				request.Checks = append(request.Checks, &kv.Check{Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}})
				request.Mutations = append(request.Mutations, &kv.Mutation{Key: key, Operation: &kv.Mutation_PutValue{PutValue: []byte(contender)}})
			}
			response, err := public.Apply(ctx, connect.NewRequest(request))
			switch {
			case err == nil && response.Msg.GetApplied() != nil:
				results <- outcome{value: contender}
			case connect.CodeOf(err) == connect.CodeAborted || (err == nil && response.Msg.GetConditionFailed() != nil):
				results <- outcome{}
			default:
				results <- outcome{err: fmt.Errorf("unexpected contender outcome: %v, %v", response, err)}
			}
		}()
	}
	first, second := <-results, <-results
	if first.err != nil || second.err != nil || (first.value == "") == (second.value == "") {
		t.Fatalf("expected exactly one committed reservation: %+v, %+v", first, second)
	}
	return first.value + second.value
}

func transactionGet(t *testing.T, ctx context.Context, public kvv1connect.KVServiceClient, space string, key []byte) *kv.Record {
	t.Helper()
	response, err := public.Get(ctx, connect.NewRequest(&kv.GetRequest{Keyspace: space, Key: key}))
	if err != nil {
		t.Fatalf("read key %x: %v", key, err)
	}
	return response.Msg.Record
}

type prepared struct {
	ref       *cluster.TxnRef
	secondary []byte
	minimum   uint64
}

func (f *fixture) prepareTransaction(primary, secondary []byte, value string) prepared {
	return f.prepareTransactionFor(coordinator, primary, secondary, value)
}

func (f *fixture) prepareTransactionFor(id string, primary, secondary []byte, value string) prepared {
	f.t.Helper()
	primaryRoute := f.lookup(txnPhysical(primary), 0)
	secondaryRoute := f.lookup(txnPhysical(secondary), 0)
	ref := &cluster.TxnRef{
		Keyspace: "default", PrimaryKey: primary, CoordinatorId: id,
		ClusterIncarnation: primaryRoute.Target.ClusterIncarnation, StartTs: f.allocate(),
	}
	result := prepared{ref: ref, secondary: secondary}
	for i, route := range []*cluster.ShardRoute{primaryRoute, secondaryRoute} {
		key := [][]byte{primary, secondary}[i]
		request := &cluster.PrewriteRequest{Target: route.Target, Transaction: ref, WriteSet: &cluster.TxnWriteSet{
			Mutations: []*kv.Mutation{{Key: key, Operation: &kv.Mutation_PutValue{PutValue: []byte(value)}}},
		}}
		if i == 0 {
			request.Primary = &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{primary, secondary}}
		}
		ctx, cancel := context.WithTimeout(f.t.Context(), 5*time.Second)
		response, err := f.setup[leaderStore(route)].txn.Prewrite(ctx, connect.NewRequest(request))
		cancel()
		if err != nil || response.Msg.GetPrepared() == nil {
			f.t.Fatalf("prepare %x: %v, %v", key, response, err)
		}
		result.minimum = max(result.minimum, response.Msg.GetPrepared().MinCommitTs)
	}
	return result
}

func (f *fixture) commitAfterSplit(ctx context.Context, public kvv1connect.KVServiceClient, admins []endpoint) {
	f.t.Helper()
	txn := f.prepareTransaction([]byte{0x70, 'm'}, []byte{0xa1, 'm'}, "primary and secondary after split")
	previous := f.lookup(txnPhysical(txn.ref.PrimaryKey), 0)
	guard := f.client(leaderStore(previous), "coordinator-2", identity.Identity{Role: identity.CoordinatorRole, ID: "test-client"})
	if _, err := guard.txn.FinishPrimary(ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{
		Target: previous.Target, Transaction: txn.ref,
		Decision: &cluster.FinishPrimaryRequest_Rollback{Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR}},
	})); connect.CodeOf(err) != connect.CodePermissionDenied {
		f.t.Fatalf("wrong coordinator rollback returned %v", err)
	}
	independent, err := public.Apply(ctx, connect.NewRequest(&kv.ApplyRequest{
		Keyspace:  "secondary",
		Mutations: []*kv.Mutation{{Key: txn.ref.PrimaryKey, Operation: &kv.Mutation_PutValue{PutValue: []byte("independent")}}},
	}))
	if err != nil || independent.Msg.GetApplied() == nil {
		f.t.Fatalf("same logical key in a different Keyspace: %v, %v", independent, err)
	}
	change := operationID(f.t, txn.ref.ClusterIncarnation)
	submitChange(f.t, admins, &cluster.SubmitTopologyChangeRequest{
		Id: change, Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{
			Target: previous.Target, PhysicalSplitKey: txnPhysical([]byte{0x60}),
		}},
	})
	awaitChange(f.t, admins, change)
	current := f.lookup(txnPhysical(txn.ref.PrimaryKey), 0)
	if current.Target.ShardId == previous.Target.ShardId {
		f.t.Fatal("the pending primary did not move")
	}
	commitTS := f.allocate()
	if commitTS < txn.minimum {
		f.t.Fatalf("allocated commit %d before participant bound %d", commitTS, txn.minimum)
	}
	committed, err := f.setup[leaderStore(current)].txn.FinishPrimary(ctx, connect.NewRequest(&cluster.FinishPrimaryRequest{
		Target: current.Target, Transaction: txn.ref, Decision: &cluster.FinishPrimaryRequest_Commit{
			Commit: &cluster.CommitPrimary{CommitTs: commitTS},
		},
	}))
	if err != nil || committed.Msg.GetStatus().GetCommitted().GetCommitTs() != commitTS {
		f.t.Fatalf("commit after moved primary = %v, %v", committed, err)
	}
	primary := transactionGet(f.t, ctx, public, "default", txn.ref.PrimaryKey)
	secondary := transactionGet(f.t, ctx, public, "default", txn.secondary)
	if primary == nil || secondary == nil || !bytes.Equal(primary.Value, secondary.Value) || !bytes.Equal(primary.Revision, secondary.Revision) {
		f.t.Fatalf("moved primary decision did not reach its secondary: %v, %v", primary, secondary)
	}
	if record := transactionGet(f.t, ctx, public, "secondary", txn.ref.PrimaryKey); record == nil || string(record.Value) != "independent" {
		f.t.Fatalf("resolution leaked across Keyspaces: %v", record)
	}
}

func (f *fixture) awaitAbandonedRollback(ctx context.Context, public kvv1connect.KVServiceClient) {
	f.t.Helper()
	abandoned := f.prepareTransaction([]byte{0x59, 'u'}, []byte{0xf0, 'u'}, "abandoned")
	route := f.lookup(txnPhysical(abandoned.ref.PrimaryKey), 0)
	deadline, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var last error
	for deadline.Err() == nil {
		attempt, cancel := context.WithTimeout(deadline, time.Second)
		response, err := f.setup[leaderStore(route)].txn.GetPrimaryStatus(attempt, connect.NewRequest(&cluster.GetPrimaryStatusRequest{
			Target: route.Target, Transaction: abandoned.ref,
		}))
		cancel()
		if err != nil {
			if !retryPrimaryStatus(err) {
				f.t.Fatal(err)
			}
			last = err
			if deadline.Err() != nil {
				break
			}
			route = f.lookup(txnPhysical(abandoned.ref.PrimaryKey), 0)
			time.Sleep(100 * time.Millisecond)
			continue
		}
		status := response.Msg.Status
		if status.GetRolledBack() != nil {
			if transactionGet(f.t, ctx, public, "default", abandoned.secondary) != nil {
				f.t.Fatal("abandoned secondary published its provisional record")
			}
			return
		}
		if status.GetPending() == nil {
			f.t.Fatalf("abandoned primary did not roll back: %v", status)
		}
		last = nil
		time.Sleep(100 * time.Millisecond)
	}
	f.t.Fatalf("abandoned primary did not roll back before the deadline: %v", last)
}

func retryPrimaryStatus(err error) bool {
	switch connect.CodeOf(err) {
	case connect.CodeUnavailable, connect.CodeDeadlineExceeded:
		return true
	}
	var wire *connect.Error
	if errors.As(err, &wire) {
		for _, detail := range wire.Details() {
			value, err := detail.Value()
			if failure, ok := value.(*cluster.RoutingFailure); err == nil && ok {
				switch failure.GetReason() {
				case cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_NOT_LEADER,
					cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_STALE_SHARD_TARGET,
					cluster.RoutingFailureReason_ROUTING_FAILURE_REASON_WRONG_SHARD:
					return true
				}
			}
		}
	}
	return false
}
