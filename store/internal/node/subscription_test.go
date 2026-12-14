package node

import (
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"google.golang.org/protobuf/proto"
)

func TestMessagingStreamWaitOnlyForLeaseOrWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &subscriptionWaiter{wake: make(chan struct{}, 1)}
		start := time.Now()
		lease := start.UnixMilli() + messaging.AssignmentMillis
		for _, outstanding := range []bool{false, true} {
			// An append or ACK can arrive before the previous send returns.
			signal(w.wake)
			if err := w.wait(t.Context(), lease, outstanding); err != nil || !time.Now().Equal(start) {
				t.Fatalf("latched wake delayed by %v: %v", time.Since(start), err)
			}
		}
		if err := w.wait(t.Context(), lease, false); err != nil || time.Now().UnixMilli() != lease-messaging.AssignmentMillis/2 {
			t.Fatalf("unexpected idle renewal after %v: %v", time.Since(start), err)
		}
		if err := w.wait(t.Context(), lease, true); connect.CodeOf(err) != connect.CodeDeadlineExceeded || time.Now().UnixMilli() != lease {
			t.Fatalf("unexpected ACK expiry after %v: %v", time.Since(start), err)
		}
	})
}

func TestMessagingRelayReceiptSurvivesOnlyGroupProgress(t *testing.T) {
	s := &cluster.TopicPartitionState{
		Next: 1, PendingEventId: []byte("id"), PendingDigest: []byte("digest"), PendingKey: []byte("key"),
		History: []*cluster.TopicEvent{{}}, Groups: []*cluster.GroupPosition{{Sent: 1}},
	}
	prior := receiptOf(s)
	fresh := proto.CloneOf(s)
	fresh.Groups[0].Next = 1
	fresh.History = nil
	if !prior.matches(fresh) {
		t.Fatal("an ACK and prefix trim invalidated the unchanged receipt")
	}
	for field, change := range map[string]func(*cluster.TopicPartitionState){
		"tail":   func(v *cluster.TopicPartitionState) { v.Next++ },
		"id":     func(v *cluster.TopicPartitionState) { v.PendingEventId[0]++ },
		"key":    func(v *cluster.TopicPartitionState) { v.PendingKey[0]++ },
		"digest": func(v *cluster.TopicPartitionState) { v.PendingDigest[0]++ },
	} {
		got := proto.CloneOf(fresh)
		change(got)
		if prior.matches(got) {
			t.Fatalf("accepted changed %s after verification", field)
		}
	}
}
