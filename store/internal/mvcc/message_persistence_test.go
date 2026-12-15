package mvcc

import (
	"bytes"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"google.golang.org/protobuf/proto"
)

func TestMessageFramesPublishInOrderBeforePersistence(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	messagesForTest(t, m)
	topic := m.policy.Topic("default", "events")
	key := []byte("c")
	part := topic.Route(key)
	anchor := contract.TopicAnchor(part)
	current, err := topic.OpenPartition(part, nil, 1)
	requireNoError(t, err)
	_, _, err = topic.AppendBatch(current, []*cluster.TopicEvent{{
		EventId: messaging.Digest([]byte("first")), TransactionId: messaging.Digest([]byte("tx")),
		Publication: &kv.Publication{TopicId: topic.ID, Key: key}, CommitTs: 1,
	}}, 1, 0)
	requireNoError(t, err)
	build := func(s *cluster.TopicPartitionState, digest []byte, ts uint64) []byte {
		cmd, err := MessageCommand(&cluster.MessageCommand{Target: m.Target(), Keyspace: "default", Key: anchor,
			CommitTs: ts, ExpectedDigest: digest, Operation: &cluster.MessageCommand_Topic{Topic: s}})
		requireNoError(t, err)
		return cmd
	}
	var notices []string
	m.ObserveMessages(func(part *cluster.TopicPartitionState) {
		if part == nil {
			notices = append(notices, "source")
			return
		}
		notices = append(notices, part.Topic.TopicId)
	})
	release, started, _ := suspendStorage(t, m, nil)
	timer := time.AfterFunc(5*time.Second, release)
	defer timer.Stop()
	queue, err := ApplyCommand(singlePut(m, "default", key, []byte("second"), 2), 3)
	requireNoError(t, err)
	out, err := m.ApplyBatch([]BatchEntry{{1, build(current, messaging.Digest(nil), 2)}, {2, queue}})
	requireNoError(t, err)
	for _, result := range out {
		requireNoError(t, CheckOutcome(result))
	}
	<-started
	raw, digest, err := m.MessageSnapshot(t.Context(), m.Target(), "default", anchor, true)
	requireNoError(t, err)
	state, err := topic.OpenPartition(part, raw, 2)
	requireNoError(t, err)
	if len(state.History) != 1 || !proto.Equal(state.History[0], current.History[0]) {
		t.Fatal("lost applied suffix")
	}
	receipt, err := m.MessageReceipt(t.Context(), m.Target(), "default", anchor)
	requireNoError(t, err)
	if receipt.Next != 1 || len(receipt.History) != 0 || len(receipt.Producers) != 1 || !proto.Equal(receipt.Producers[0], current.Producers[0]) {
		t.Fatal("stale or expanded receipt")
	}
	_, err = topic.Subscribe(state, &cluster.SubscribeRequest{Target: m.Target(), Topic: part, Group: "workers", Consumer: "a", MaxEvents: 1, MaxBytes: 512}, "subscriber", 0)
	requireNoError(t, err)
	state.History, state.Producers = nil, nil
	out, err = m.ApplyBatch([]BatchEntry{{3, build(state, digest, 4)}})
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(out[0]))
	if len(notices) != 3 || notices[0] != "events" || notices[1] != "source" || notices[2] != "events" {
		t.Fatalf("wakeups %v", notices)
	}
	pending, _, err := m.MessageSnapshot(t.Context(), m.Target(), "default", anchor, true)
	requireNoError(t, err)
	if !timer.Stop() {
		t.Fatal("proposal or read waited for physical persistence")
	}
	release()
	requireNoError(t, m.FlushApplied(3))
	durable, _, err := m.MessageSnapshot(t.Context(), m.Target(), "default", anchor, true)
	requireNoError(t, err)
	if !bytes.Equal(pending, durable) {
		t.Fatal("materialization changed the visible partition")
	}
}
