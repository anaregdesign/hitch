package messaging

import (
	"math"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

func TestTransferPrefixSurvivesTrimAndGrowingRetry(t *testing.T) {
	topic := testPolicy(t).Topic("shop", "orders")
	topic.RetainUntilAck = true
	state, err := topic.OpenPartition(topic.Route([]byte("key")), nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	events := []*cluster.TopicEvent{testEvent(1, 32), testEvent(2, 32), testEvent(3, 32)}
	a, b := proto.CloneOf(events[0]), proto.CloneOf(events[1])
	a.AcceptedUnixMillis, b.AcceptedUnixMillis, b.Offset = 1, 1, 1
	topic.RetentionBytes = proto.Size(a) + proto.Size(b)
	check := func(input []*cluster.TopicEvent, retired bool, offset uint64, accepted uint32, want error) {
		t.Helper()
		old := proto.CloneOf(state)
		got, count, err := topic.AppendBatch(state, input, retired)
		if got != offset || count != accepted || err != want {
			t.Fatalf("offset %d count %d error %v, want %d %d %v", got, count, err, offset, accepted, want)
		}
		if (want != nil || got < old.Next) && !proto.Equal(old, state) {
			t.Fatal("retry or failure mutated state")
		}
	}
	check(events[:2], false, 0, 2, nil)
	check(events[2:], false, 0, 0, ErrFenced)
	check(events[2:], true, 0, 0, ErrFull)
	state.History = nil // ACKs reclaimed both events before the retry.
	check(events, false, 0, 2, nil)
	check(events[:1], false, 0, 0, ErrInvalid)
	check([]*cluster.TopicEvent{events[0], events[2]}, false, 0, 0, ErrInvalid)
	check(events[2:], true, 2, 1, nil)
	if len(state.History) != 1 || state.History[0].Offset != 2 || events[2].Offset != 0 || events[2].AcceptedUnixMillis != 0 {
		t.Fatal("append changed a source event or restarted the tail")
	}
	state.History = nil
	state.Next = math.MaxUint64 - 1
	check(events, true, math.MaxUint64-1, 1, nil)
	check(events, false, math.MaxUint64-1, 1, nil)
	check(events[1:], true, 0, 0, ErrFull)
}

func TestTransferAcceptsOnlyFittingPrefix(t *testing.T) {
	topic := testPolicy(t).Topic("shop", "orders")
	topic.RetainUntilAck = true
	state, err := topic.OpenPartition(topic.Route([]byte("key")), nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	events := []*cluster.TopicEvent{testEvent(1, 4), testEvent(2, 4), testEvent(3, 1024)}
	topic.RetentionBytes = 512
	_, count, err := topic.AppendBatch(state, events, true)
	if err != nil || count != 2 || state.Next != 2 || len(state.History) != 2 {
		t.Fatalf("partial transfer %d: %v", count, err)
	}
	invalid := testEvent(4, 4)
	invalid.Publication.Key = []byte("different")
	if _, _, err := topic.AppendBatch(state, []*cluster.TopicEvent{events[2], invalid}, true); err != ErrInvalid {
		t.Fatalf("mixed source keys: %v", err)
	}
}
