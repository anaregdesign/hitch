package integration

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/proto"
)

// Both transactions start before either can commit. Only one may claim the
// primary. Its private secondary must have the same revision and the other
// secondary must remain absent, even after the loser's rollback is resolved.
func exerciseConcurrentApply(t *testing.T, ctx context.Context, s, peer *sdk.Keyspace, tag string) {
	t.Helper()
	clients := []*sdk.Keyspace{s, peer}
	primary := []byte("\x13claim/" + tag)
	receipts := [][]byte{[]byte("\xf3first/" + tag), []byte("\xf3second/" + tag)}
	var saved [2]*sdk.ApplyRequest
	var results [2]*sdk.ApplyResponse
	var failures [2]error
	for i, space := range clients {
		q := &sdk.ApplyRequest{
			Checks: []*sdk.Check{sdk.CheckAbsent(primary)},
			Mutations: []*sdk.Mutation{
				sdk.PutMutation(primary, receipts[i]),
				sdk.PutMutation(receipts[i], primary),
			},
		}
		var err error
		saved[i], err = space.PrepareApply(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, space := range clients {
		wg.Go(func() {
			<-start
			results[i], failures[i] = space.Apply(ctx, saved[i])
		})
	}
	close(start)
	wg.Wait()

	winner := -1
	for i := range clients {
		result, err := results[i], failures[i]
		observed, lookupErr := clients[1-i].LookupApply(ctx, saved[i])
		if errors.Is(err, sdk.ErrTransactionConflict) {
			if result != nil || observed != nil || !errors.Is(lookupErr, sdk.ErrTransactionConflict) {
				t.Fatalf("writer %d conflict changed at lookup: %v %v", i, observed, lookupErr)
			}
			continue
		}
		if err != nil || lookupErr != nil || !proto.Equal(result, observed) {
			t.Fatalf("writer %d: Apply=(%v, %v), LookupApply=(%v, %v)", i, result, err, observed, lookupErr)
		}
		if failed := result.GetConditionFailed(); failed != nil && failed.CheckIndex == 0 {
			continue
		}
		if len(result.GetApplied().GetRevision()) == 0 || winner != -1 {
			t.Fatalf("expected one winner, got %v", results)
		}
		winner = i
	}
	if winner == -1 {
		t.Fatalf("neither transaction won: %v %v", results, failures)
	}
	claim := flashlightRecord(t, ctx, peer, primary, receipts[winner])
	receipt := flashlightRecord(t, ctx, s, receipts[winner], primary)
	flashlightRecord(t, ctx, s, receipts[1-winner], nil)
	if !bytes.Equal(claim.Revision, receipt.Revision) || !bytes.Equal(claim.Revision, results[winner].GetApplied().Revision) {
		t.Fatal("primary and secondary did not commit at the winning revision")
	}
}

func publishEvent(t *testing.T, ctx context.Context, s, peer *sdk.Keyspace, p *sdk.Publication) {
	t.Helper()
	req, err := s.PreparePublish(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := peer.Publish(ctx, req.OperationId, p); err != nil || result.GetApplied() == nil {
		t.Fatalf("publish: %v %v", result, err)
	}
}

func receiveEvent(t *testing.T, ctx context.Context, space *sdk.Keyspace, sub sdk.Subscription) *sdk.Delivery {
	t.Helper()
	stream, err := space.Subscribe(ctx, sub, nil, 1, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	return nextEvent(t, stream, sub.ClusterIncarnation)
}

func nextEvent(t *testing.T, stream *sdk.SubscriptionStream, incarnation []byte) *sdk.Delivery {
	t.Helper()
	for {
		d, err := stream.Receive()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(d.Incarnation, incarnation) {
			t.Fatal("stream changed cluster incarnation")
		}
		if len(d.Events) == 0 && len(d.AckToken) == 0 {
			continue
		}
		if len(d.Events) != 1 || len(d.AckToken) != 32 || d.OutstandingBytes == 0 || d.OutstandingBytes > 4096 {
			t.Fatalf("invalid delivery or credit: %v", d)
		}
		return d
	}
}

// The limited identity has access to the same Keyspace and even a different
// Group on this Topic. Neither permission confers publish or ACK authority.
func exerciseMessagingDenials(t *testing.T, ctx context.Context, limited, owner *sdk.Keyspace, sub sdk.Subscription, d *sdk.Delivery) {
	t.Helper()
	denied := func(op string, err error) {
		t.Helper()
		var rpc *sdk.RPCError
		if !errors.Is(err, sdk.ErrPermissionDenied) || !errors.As(err, &rpc) || rpc.Code != connect.CodePermissionDenied {
			t.Fatalf("%s should be permission denied, got %v", op, err)
		}
	}
	if _, err := limited.Inspect(ctx, sdk.Subscription{TopicID: sub.TopicID, Group: "workers"}); err != nil {
		t.Fatalf("fixture's limited principal lost its own Group: %v", err)
	}
	_, err := limited.Inspect(ctx, sub)
	denied("inspect", err)
	stream, err := limited.Subscribe(ctx, sub, nil, 1, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	_, err = stream.Receive()
	denied("subscribe", err)

	// Use a new operation belonging to the limited principal to isolate the
	// publisher ACL from operation ownership. No accompanying KV write may land.
	key := []byte("denied/" + sub.Group)
	_, err = limited.Apply(ctx, &sdk.ApplyRequest{
		Mutations:    []*sdk.Mutation{sdk.PutMutation(key, []byte("forbidden"))},
		Publications: []*sdk.Publication{{TopicId: sub.TopicID, Key: key, Payload: []byte("forbidden")}},
	})
	denied("publish with mutation", err)
	flashlightRecord(t, ctx, owner, key, nil)

	_, err = limited.Ack(ctx, sub, d.AckToken)
	denied("stolen ACK", err)
	_, err = limited.Nack(ctx, sub, d.AckToken, "unauthorized")
	denied("stolen NACK", err)
	anchor := sdk.TopicAnchor(&sdk.ClusterTopicPartition{Keyspace: owner.Name(), TopicId: sub.TopicID})
	marker := append(anchor, sub.Group...)
	_, err = limited.AckWithEffects(ctx, sub, d.AckToken, &sdk.ApplyRequest{
		Mutations: []*sdk.Mutation{sdk.PutMutation(marker, []byte("forbidden"))},
	})
	denied("stolen ACK with effects", err)
	flashlightRecord(t, ctx, owner, marker, nil)
	state, err := owner.Inspect(ctx, sub)
	if err != nil || state.NextOffset != d.NextOffset || state.OutstandingRanges != 1 || state.NackCount != 0 {
		t.Fatalf("unauthorized calls changed progress: %v %v", state, err)
	}
}

// Reconnect once before expiry on a fresh client, then let a full window
// expire. The Store ends the stream at the real lease deadline. Receive must
// reconnect without a polling loop, retain the cursor and obtain fresh tokens.
func exerciseLease(t *testing.T, ctx context.Context, s, peer *sdk.Keyspace, sub sdk.Subscription) {
	t.Helper()
	sub.MaxInFlight = 2
	for _, body := range []string{"one", "two"} {
		publishEvent(t, ctx, s, peer, &sdk.Publication{TopicId: sub.TopicID, Key: []byte(sub.Group), Payload: []byte(body)})
	}
	open := func(k *sdk.Keyspace) *sdk.SubscriptionStream {
		t.Helper()
		stream, err := k.Subscribe(ctx, sub, nil, 2, 4096)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = stream.Close() })
		return stream
	}
	first := open(s)
	head := nextEvent(t, first, sub.ClusterIncarnation)
	tail := nextEvent(t, first, sub.ClusterIncarnation)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if head.NextOffset != head.Events[0].Offset || tail.NextOffset != head.NextOffset ||
		tail.Events[0].Offset != head.NextOffset+1 || string(head.Events[0].Publication.Payload) != "one" || string(tail.Events[0].Publication.Payload) != "two" {
		t.Fatalf("unexpected ordered ranges: %v %v", head, tail)
	}
	if next, err := peer.Ack(ctx, sub, tail.AckToken); err != nil || next != head.NextOffset {
		t.Fatalf("completion skipped the gap: %d %v", next, err)
	}
	before, err := s.Inspect(ctx, sub)
	if err != nil || before.OutstandingRanges != 2 || before.CompletedRanges != 1 || before.LeaseUntilMillis <= 0 {
		t.Fatalf("missing retained window: %v %v", before, err)
	}
	resumed := open(peer)
	replay := nextEvent(t, resumed, sub.ClusterIncarnation)
	if !bytes.Equal(replay.AckToken, head.AckToken) || !proto.Equal(replay.Events[0], head.Events[0]) {
		t.Fatal("early reconnect lost the outstanding head")
	}

	// No ACK arrives. A new epoch must repeat both events because neither
	// was part of a contiguous, durably acknowledged prefix.
	a := nextEvent(t, resumed, sub.ClusterIncarnation)
	b := nextEvent(t, resumed, sub.ClusterIncarnation)
	after, err := s.Inspect(ctx, sub)
	if err != nil || after.Epoch <= before.Epoch || after.LeaseUntilMillis <= before.LeaseUntilMillis ||
		after.NextOffset != head.NextOffset || after.OutstandingRanges != 2 || after.CompletedRanges != 0 {
		t.Fatalf("lease did not roll over: before=%v after=%v err=%v", before, after, err)
	}
	if !proto.Equal(a.Events[0], head.Events[0]) || !proto.Equal(b.Events[0], tail.Events[0]) ||
		bytes.Equal(a.AckToken, head.AckToken) || bytes.Equal(b.AckToken, tail.AckToken) {
		t.Fatal("lease expiry changed event identity or retained an expired token")
	}
	if _, err := s.AckCompleted(ctx, sub, [][]byte{a.AckToken, tail.AckToken}); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("mixed stale and current tokens: %v", err)
	}
	state, err := peer.Inspect(ctx, sub)
	if err != nil || state.NextOffset != head.NextOffset || state.CompletedRanges != 0 || state.OutstandingRanges != 2 {
		t.Fatalf("rejected ACK advanced a partial prefix: %v %v", state, err)
	}
	if next, err := s.AckCompleted(ctx, sub, [][]byte{b.AckToken, a.AckToken}); err != nil || next != head.NextOffset+2 {
		t.Fatalf("complete current epoch: %d %v", next, err)
	}
}

// Membership permits subscription, but it never transfers an existing
// principal's lease. An operator assignment must revoke the old authority
// before issuing the same unacknowledged event to the replacement.
func exerciseReassignment(t *testing.T, ctx context.Context, owner, replacement *sdk.Keyspace, admin *sdk.MessagingAdmin, topic *sdk.ClusterTopicPartition, sub sdk.Subscription) {
	t.Helper()
	state, err := admin.Inspect(ctx, topic, sub.Group)
	if err != nil {
		t.Fatal(err)
	}
	state.Policy.Principals = append(state.Policy.Principals, "test-other")
	grant, err := admin.Control(ctx, &sdk.ClusterControlRequest{
		Topic: topic, Group: sub.Group, ExpectedIncarnation: state.Incarnation, ExpectedRevision: state.Revision,
		Action: sdk.ClusterControlAction_CONTROL_ACTION_UPDATE, Policy: state.Policy, Reason: "add standby",
	})
	if err != nil {
		t.Fatal(err)
	}
	sub.Generation = grant.Generation
	publishEvent(t, ctx, owner, owner, &sdk.Publication{TopicId: sub.TopicID, Key: []byte(sub.Group), Payload: []byte("handoff")})
	d := receiveEvent(t, ctx, owner, sub)
	if _, err := replacement.Ack(ctx, sub, d.AckToken); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("another member with the same consumer name could use the token: %v", err)
	}
	assigned, err := admin.Rebalance(ctx, sdk.RebalancePlan{
		Keyspace: topic.Keyspace, TopicID: topic.TopicId, Group: sub.Group, Reason: "handoff",
		ClusterIncarnation: state.Incarnation, Revision: 1, ExpectedRevisions: []uint64{grant.Revision},
		Workers: []sdk.Worker{{Principal: "test-other", Consumer: sub.Consumer}},
	})
	if err != nil || len(assigned) != 1 || assigned[0].Generation <= sub.Generation {
		t.Fatalf("assignment: %v %v", assigned, err)
	}
	if _, err := owner.Ack(ctx, sub, d.AckToken); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("reassigned owner was not fenced: %v", err)
	}
	sub.Generation = assigned[0].Generation
	replayed := receiveEvent(t, ctx, replacement, sub)
	if !proto.Equal(d.Events[0], replayed.Events[0]) || bytes.Equal(d.AckToken, replayed.AckToken) {
		t.Fatal("handoff changed the event or preserved the old token")
	}
	if next, err := replacement.Ack(ctx, sub, replayed.AckToken); err != nil || next != d.NextOffset+1 {
		t.Fatalf("standby ACK: %d %v", next, err)
	}
}

// An unacknowledged event must move to a competing reader well before
// expiry. Run the same sequence on Direct and through two Gateways.
func exerciseAssignmentRelease(t *testing.T, parent context.Context, s, peer, stranger *sdk.Keyspace, sub sdk.Subscription) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 12*time.Second)
	defer cancel()
	open := func(space *sdk.Keyspace, in sdk.Subscription) *sdk.SubscriptionStream {
		t.Helper()
		stream, err := space.Subscribe(ctx, in, nil, 1, 4096)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = stream.Close() })
		return stream
	}
	idle := open(s, sub)
	ready, err := idle.Receive()
	if err != nil || len(ready.Events) != 0 || ready.AssignmentEpoch == 0 {
		t.Fatalf("idle: %v %v", ready, err)
	}
	_ = idle.Close()
	if err := stranger.ReleaseAssignment(ctx, sub, ready.AssignmentEpoch); !errors.Is(err, sdk.ErrPermissionDenied) {
		t.Fatalf("unauthorized release: %v", err)
	}
	if err := peer.ReleaseAssignment(ctx, sub, ready.AssignmentEpoch); err != nil {
		t.Fatal(err)
	}
	sub.ExpectedAssignmentEpoch = &ready.AssignmentEpoch
	delayed := open(s, sub)
	if _, err := delayed.Receive(); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("late opening acquired after release: %v", err)
	}
	state, err := s.Inspect(ctx, sub)
	if err != nil || state.Owner != "" || state.NextOffset != ready.NextOffset || state.Epoch <= ready.AssignmentEpoch {
		t.Fatalf("released idle lease: %v %v", state, err)
	}
	sub.ExpectedAssignmentEpoch = &state.Epoch
	publishEvent(t, ctx, s, peer, &sdk.Publication{TopicId: sub.TopicID, Key: []byte(sub.Group), Payload: []byte("release")})
	d := receiveEvent(t, ctx, s, sub)
	if d.AssignmentEpoch <= state.Epoch {
		t.Fatal("delivery omitted new epoch")
	}
	other := sub
	other.Consumer = "waiting"
	other.ExpectedAssignmentEpoch = nil
	failFast := open(peer, other)
	if _, err := failFast.Receive(); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("default contention: %v", err)
	}
	other.WaitForAssignment = true
	waiting := open(peer, other)
	type response struct {
		d   *sdk.Delivery
		err error
	}
	ch := make(chan response, 1)
	go func() { next, err := waiting.Receive(); ch <- response{next, err} }()
	select {
	case r := <-ch:
		t.Fatalf("early takeover: %v %v", r.d, r.err)
	case <-time.After(150 * time.Millisecond):
	}
	if err := s.ReleaseAssignment(ctx, sub, d.AssignmentEpoch); err != nil {
		t.Fatal(err)
	}
	r := <-ch
	_ = waiting.Close()
	if r.err != nil || r.d.AssignmentEpoch <= d.AssignmentEpoch || r.d.NextOffset != d.NextOffset ||
		len(r.d.Events) != 1 || !proto.Equal(r.d.Events[0], d.Events[0]) || bytes.Equal(r.d.AckToken, d.AckToken) {
		t.Fatalf("handoff: %v %v", r.d, r.err)
	}
	if err := peer.ReleaseAssignment(ctx, sub, d.AssignmentEpoch); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("release retry: %v", err)
	}
	if _, err := s.Ack(ctx, sub, d.AckToken); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("old ACK: %v", err)
	}
	next, err := s.Ack(ctx, other, r.d.AckToken)
	if err != nil || next != d.NextOffset+1 {
		t.Fatalf("ACK: %d %v", next, err)
	}
	if err := peer.ReleaseAssignment(ctx, other, r.d.AssignmentEpoch); err != nil {
		t.Fatal(err)
	}
	state, err = s.Inspect(ctx, sub)
	if err != nil || state.Owner != "" || state.NextOffset != next || state.OutstandingRanges != 0 {
		t.Fatalf("release lost ACK: %v %v", state, err)
	}
}
