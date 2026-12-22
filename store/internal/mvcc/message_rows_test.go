package mvcc

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

// Replaying a partially complete GC command must not reclaim its next page.
// A sweep has to finish even when the shard receives no further writes.
func collectMessages(t *testing.T, m *Machine, floor uint64) int {
	t.Helper()
	raiseHistoryFloor(t, m, floor)
	var before []byte
	var batches int
	for range 64 {
		page, err := m.PlanHistory(t.Context(), before)
		requireNoError(t, err)
		if len(page.Command) > 0 {
			n, err := PrunedHistoryBytes(applyHistoryTest(t, m, page.Command))
			requireNoError(t, err)
			again, err := PrunedHistoryBytes(applyHistoryTest(t, m, page.Command))
			requireNoError(t, err)
			if n == 0 || again != 0 {
				t.Fatalf("non-idempotent reclamation: first=%d repeat=%d", n, again)
			}
			batches++
		}
		before = page.Before
		if before == nil {
			return batches
		}
	}
	t.Fatal("history pass did not finish")
	return 0
}

func messageCut(t *testing.T, m *Machine, ts uint64) *cluster.ExportBackupRangeRequest {
	t.Helper()
	req := &cluster.ExportBackupRangeRequest{Target: m.Target(), BackupId: bytes.Repeat([]byte{1}, 16), BackupTs: ts, PhysicalRange: &cluster.PhysicalKeyRange{}}
	cmd, err := BackupReadFenceCommand(req)
	requireNoError(t, err)
	applyHistoryTest(t, m, cmd)
	return req
}

func TestMessagingGroupRowsAndPinnedBackupAcrossPagedGC(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	policy, err := messaging.Parse(`[{"keyspace":"default","id":"events","partitions":1,"publishers":["gateway-a"],"groups":{"fast":["reader"],"slow":["reader"]},"retention_bytes":1048576,"retain_until_ack":true}]`)
	requireNoError(t, err)
	m.ConfigureMessaging(policy)
	topic := policy.Topic("default", "events")
	key := []byte("order")
	part := topic.Route(key)
	anchor := contract.TopicAnchor(part)
	state, err := topic.OpenPartition(part, nil, 1)
	requireNoError(t, err)
	snapshot := func() (*cluster.TopicPartitionState, []byte) {
		t.Helper()
		raw, rev, err := m.MessageSnapshot(t.Context(), m.Target(), "default", anchor, true)
		requireNoError(t, err)
		s, err := topic.OpenPartition(part, raw, 1)
		requireNoError(t, err)
		return s, rev
	}
	apply := func(ts uint64, added int, group string) {
		t.Helper()
		_, rev := snapshot()
		delta := proto.CloneOf(state)
		delta.History = delta.History[len(delta.History)-added:]
		if added == 0 {
			delta.Lanes = nil
		} else {
			delta.Lanes = delta.Lanes[len(delta.Lanes)-1:]
		}
		delta.Groups = nil
		if group != "" {
			delta.Groups = []*cluster.GroupPosition{messaging.FindGroup(state, group)}
		}
		cmd := &cluster.MessageCommand{Target: m.Target(), Keyspace: "default", Key: anchor, ExpectedDigest: rev,
			CommitTs: ts, Oldest: state.Next - uint64(len(state.History)), Operation: &cluster.MessageCommand_Topic{Topic: delta}}
		applyMessageTest(t, m, cmd)
		got, _ := snapshot()
		if !proto.Equal(state, got) {
			t.Fatalf("delta lost a position or suffix at %d", ts)
		}
	}
	appendEvents := func(n int, ts uint64) {
		events := make([]*cluster.TopicEvent, n)
		for i := range events {
			id := messaging.Digest(binary.BigEndian.AppendUint64(nil, state.Next+uint64(i)))
			events[i] = &cluster.TopicEvent{EventId: id, TransactionId: id, CommitTs: ts - 1,
				Publication: &kv.Publication{TopicId: "events", Key: key, Payload: bytes.Repeat([]byte{42}, 2048)}}
		}
		transferPrefix(t, topic, state, 1, state.Next, events...)
		apply(ts, n, "")
	}
	appendEvents(messaging.MaxTransferEvents, 2)
	acks := make([]*cluster.AckRequest, 2)
	for i, name := range []string{"fast", "slow"} {
		req := &cluster.SubscribeRequest{Target: m.Target(), Topic: part, Group: name, Consumer: name, MaxEvents: 128, MaxBytes: 1 << 20}
		out, err := topic.Subscribe(state, req, "reader", 0)
		requireNoError(t, err)
		acks[i] = &cluster.AckRequest{Target: m.Target(), Topic: part, Group: name, Consumer: name, AckToken: out.AckToken}
		apply(3+uint64(i), 0, name)
	}
	cut := messageCut(t, m, 5)
	want := proto.CloneOf(state)
	appendEvents(1, 6)
	for i, ack := range acks {
		_, err := topic.Ack(state, ack, "reader")
		requireNoError(t, err)
		apply(7+uint64(i), 0, ack.Group)
	}
	if len(state.History) != 1 {
		t.Fatal("protected prefix was not trimmed")
	}
	// Both ACKs may write a compact head and a single new Group row.
	// The other Group keeps its original reference until its own ACK.
	for _, ts := range []uint64{7, 8} {
		before, err := m.db.Get(keyedTimestamp(priorTopicFamily, "default", anchor, ts))
		requireNoError(t, err)
		r, err := parseHistory(before)
		requireNoError(t, err)
		h, err := parseHead(r.head, true)
		requireNoError(t, err)
		if len(before) > 1024 || len(r.slots) != 1 || r.slots[0] != uint32(ts-7) || h.progressRevision != 6 {
			t.Fatalf("ACK at %d copied unrelated state", ts)
		}
	}
	// Open the old cut after all mutations, then collect while it stays pinned.
	pin, err := m.OpenBackupExport(cut)
	requireNoError(t, err)
	defer pin.Close()
	if batches := collectMessages(t, m, 9); batches < 2 {
		t.Fatal("unbounded retirement of 128 events plus Group rows")
	}
	for _, k := range [][]byte{keyedTimestamp(topicEventFamily, "default", anchor, 0), keyedTimestamp(producerFamily, "default", anchor, 2), groupKey("default", anchor, 0, 3),
		groupKey("default", anchor, 1, 4), keyedTimestamp(priorTopicFamily, "default", anchor, 8)} {
		if _, err := m.db.Get(k); !errors.Is(err, tarp.ErrNotFound) {
			t.Fatalf("obsolete row %x: %v", k, err)
		}
	}
	got, _ := snapshot()
	if !proto.Equal(got, state) {
		t.Fatal("GC changed the retained suffix or Group state")
	}
	var image bytes.Buffer
	image.WriteString(BackupShardMagic)
	complete, err := pin.Export(t.Context(), 1024, func(b *cluster.BackupRecordBatch) error {
		return WriteBackupEntry(&image, b.Records[0])
	})
	requireNoError(t, err)
	route := m.Route()
	route.Target.ClusterIncarnation = []byte("restored")
	digest, err := BackupDigest(t.Context(), bytes.NewReader(image.Bytes()), route.Range, cut.BackupTs, nil)
	requireNoError(t, err)
	dest, err := Open(t.TempDir(), route.Target, route.Range, telemetry.TarpDatabase{})
	requireNoError(t, err)
	defer dest.Close()
	dest.ConfigureMessaging(policy)
	staged, err := dest.PrepareBackup(t.Context(), bytes.NewReader(image.Bytes()), route, cut.BackupTs, sha256.Sum256(image.Bytes()), digest)
	requireNoError(t, err)
	defer staged.Close()
	requireNoError(t, staged.Publish())
	raw, _, err := dest.MessageSnapshot(t.Context(), dest.Target(), "default", anchor, true)
	requireNoError(t, err)
	expected, err := deterministic.Marshal(want)
	requireNoError(t, err)
	if complete.RecordCount != 1 || !bytes.Equal(raw, expected) {
		t.Fatal("pinned cut lost prior events, receipt or Group obligations")
	}
	restored, err := topic.OpenPartition(part, raw, 2)
	requireNoError(t, err)
	acks[0].Target = dest.Target()
	if _, err := topic.Ack(restored, acks[0], "reader"); !errors.Is(err, messaging.ErrFenced) {
		t.Fatal("pre-restore ACK advanced the new incarnation")
	}
}

func TestMessagingOutboxGenerationAndVerifiedPrefix(t *testing.T) {
	dir := t.TempDir()
	m := openTestMachine(t, dir)
	policy, err := messaging.Parse(`[{"keyspace":"default","id":"one","partitions":1,"publishers":["gateway-a"],"groups":{"a":["reader"]},"retention_bytes":1048576,"retention_millis":90000},{"keyspace":"default","id":"two","partitions":1,"publishers":["gateway-a"],"groups":{"a":["reader"]},"retention_bytes":1048576,"retention_millis":90000}]`)
	requireNoError(t, err)
	m.ConfigureMessaging(policy)
	key := make([]byte, MaxKeyBytes) // longest escaped key exercises the GC byte limit
	publish := func(ts uint64, topic string, n int) {
		t.Helper()
		req := singlePut(m, "default", key, nil, ts)
		for range n {
			req.Request.Publications = append(req.Request.Publications, &kv.Publication{TopicId: topic, Key: key})
		}
		cmd, err := ApplyCommand(req, ts)
		requireNoError(t, err)
		applyHistoryTest(t, m, cmd)
	}
	publish(2, "one", 12)
	q, head := queued(t, m, key)
	for _, count := range []uint32{0, 1, 7, 13} {
		prefixes, err := m.QueuePrefixes(t.Context(), m.Target(), "default", []*cluster.PrefixRequest{{Key: key, Count: count}})
		requireNoError(t, err)
		want := proto.CloneOf(q)
		want.Events = want.Events[:min(len(want.Events), int(count))]
		if len(prefixes) != 1 || !proto.Equal(prefixes[0], want) {
			t.Fatalf("incorrect prefix for count %d", count)
		}
	}
	cut := messageCut(t, m, 3)
	publish(4, "two", 1)
	receipt := &cluster.PrefixReceipt{Key: key, Digest: head, Generation: q.Generation, First: q.First, Count: uint32(len(q.Events))}
	retire := retireMessage(m, 5, receipt)
	// A proof of the first event cannot authorize the rest of its range.
	rejectMessage(t, m, retire, ErrTxnConflict)
	receipt.Digest, err = messaging.PrefixDigest(q.Events)
	requireNoError(t, err)
	applyMessageTest(t, m, retire)
	remaining, head := queued(t, m, key)
	heads, err := m.PendingHeads(t.Context(), m.Target(), nil)
	requireNoError(t, err)
	if q.Generation != 2 || remaining.Generation != q.Generation || remaining.First != uint64(len(q.Events)) ||
		len(remaining.Events) != 1 || len(heads) != 1 || heads[0].TopicID != "two" ||
		heads[0].SourceUnixMillis != remaining.Events[0].SourceUnixMillis {
		t.Fatal("partial retirement lost the other destination")
	}
	retire.CommitTs, receipt.Count, receipt.Digest = 6, 1, head
	receipt.First = remaining.First
	applyMessageTest(t, m, retire)
	if m.state.outbox.bytes != 0 {
		t.Fatal("fully drained source still consumes admission capacity")
	}
	drained, err := m.QueuePrefixes(t.Context(), m.Target(), "default", []*cluster.PrefixRequest{{Key: key}})
	requireNoError(t, err)
	if len(drained) != 1 || drained[0] == nil || drained[0].Generation != 0 || drained[0].First != 0 {
		t.Fatal("drained queue still reports a live sequence")
	}
	publish(7, "one", 1)
	live, _ := queued(t, m, key)
	if live.Generation != 7 || live.First != 0 {
		t.Fatal("drained queue reused an old sequence")
	}
	charge := m.state.outbox.bytes
	requireNoError(t, m.Close())
	m = openTestMachine(t, dir)
	m.ConfigureMessaging(policy)
	_, err = m.PendingHeads(t.Context(), m.Target(), nil)
	requireNoError(t, err)
	if charge != m.state.outbox.bytes || charge == 0 {
		t.Fatal("reopen miscounted outbox capacity")
	}
	pin, err := m.OpenBackupExport(cut)
	requireNoError(t, err)
	defer pin.Close()
	var old cluster.MessageQueue
	_, err = pin.Export(t.Context(), 1024, func(b *cluster.BackupRecordBatch) error {
		for _, rec := range b.Records {
			if rec.PrivateFamily == uint32(outboxFamily) {
				return proto.Unmarshal(rec.Value, &old)
			}
		}
		return nil
	})
	requireNoError(t, err)
	if !proto.Equal(&old, q) {
		t.Fatal("reopening the same source address overwrote the prior generation")
	}
	if collectMessages(t, m, 8) < 2 {
		t.Fatal("GC exceeded the key budget")
	}
	after, _ := queued(t, m, key)
	if !proto.Equal(after, live) || m.state.outbox.bytes != charge {
		t.Fatal("old queue GC removed current work")
	}
	if _, err := m.db.Get(binary.BigEndian.AppendUint64(keyedTimestamp(outboxEventFamily, "default", key, 2), 0)); !errors.Is(err, tarp.ErrNotFound) {
		t.Fatalf("old generation not reclaimed: %v", err)
	}
}

func TestMessagingReclaimAndAppendShareRevision(t *testing.T) {
	dir := t.TempDir()
	m := openTestMachine(t, dir)
	messagesForTest(t, m)
	topic := m.policy.Topic("default", "events")
	part := topic.Route([]byte("producer"))
	anchor := contract.TopicAnchor(part)
	// Two maximal keys fit in the table. The third requires a verified
	// eviction even though its key count is far below the slot limit.
	for i := range 3 {
		raw, rev, err := m.MessageSnapshot(t.Context(), m.Target(), "default", anchor, true)
		requireNoError(t, err)
		s, err := topic.OpenPartition(part, raw, 1)
		requireNoError(t, err)
		key := bytes.Repeat([]byte{byte(i)}, MaxKeyBytes)
		var forget []*cluster.LaneRef
		if i == 2 {
			forget = []*cluster.LaneRef{{Slot: s.Lanes[0].Slot, Sequence: s.Lanes[0].Sequence}}
		}
		event := &cluster.TopicEvent{
			EventId: messaging.Digest(key), TransactionId: messaging.Digest(key), CommitTs: 1,
			Publication: &kv.Publication{TopicId: topic.ID, Key: key},
		}
		_, err = topic.Transfer(s, []*cluster.SourcePrefix{{Key: key, Events: []*cluster.TopicEvent{event}, Generation: 1}}, forget)
		requireNoError(t, err)
		s.History = s.History[len(s.History)-1:]
		s.Lanes = s.Lanes[len(s.Lanes)-1:]
		c := &cluster.MessageCommand{Target: m.Target(), Keyspace: "default", Key: anchor, CommitTs: uint64(2 + i),
			ExpectedDigest: rev, ForgetLanes: forget, Operation: &cluster.MessageCommand_Topic{Topic: s}}
		if i == 2 {
			if s.ReclaimedAt != 1 {
				t.Fatal("collection did not fence the exact removed interval")
			}
			// Neither a stale watermark nor advancing to the new tail is valid.
			s.ReclaimedAt = 0
			rejectMessage(t, m, c, ErrInvalid)
			s.ReclaimedAt = s.Next
			rejectMessage(t, m, c, ErrInvalid)
			s.ReclaimedAt = 1
		}
		// The same revision must remain usable after a rejected proposal.
		applyMessageTest(t, m, c)
	}
	collectMessages(t, m, 5)
	requireNoError(t, m.Close())
	m = openTestMachine(t, dir)
	messagesForTest(t, m)
	s, err := m.MessageReceipt(t.Context(), m.Target(), "default", anchor)
	requireNoError(t, err)
	if s.Next != 3 || s.ReclaimedAt != 1 || len(s.Lanes) != 2 ||
		s.Lanes[0].Sequence != 1 || s.Lanes[1].Sequence != 2 || len(s.History) != 0 {
		t.Fatal("producer table and reclamation fence diverged across GC or restart")
	}
}

func TestMessagingQueuePrefixesBudgetAndProofErrors(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	messagesForTest(t, m)
	publish := func(key string, count, size int) *cluster.PrefixRequest {
		t.Helper()
		ts := m.Applied() + 1
		req := singlePut(m, "default", []byte(key), nil, ts)
		for range count {
			req.Request.Publications = append(req.Request.Publications, &kv.Publication{TopicId: "events", Key: []byte(key), Payload: make([]byte, size)})
		}
		cmd, err := ApplyCommand(req, ts+1)
		requireNoError(t, err)
		applyHistoryTest(t, m, cmd)
		return &cluster.PrefixRequest{Key: []byte(key), Count: messaging.MaxTransferEvents}
	}
	read := func(requests ...*cluster.PrefixRequest) []*cluster.MessageQueue {
		t.Helper()
		queues, err := m.QueuePrefixes(t.Context(), m.Target(), "default", requests)
		requireNoError(t, err)
		return queues
	}
	a, b := publish("a", 127, 0), publish("b", 2, 0)
	if queues := read(a, b); len(queues) != 1 || len(queues[0].Events) != 127 {
		t.Fatal("event budget split the second queue")
	}
	a.Count = 126
	if queues := read(a, b); len(queues) != 2 || len(queues[1].Events) != 2 {
		t.Fatal("exact event limit refused")
	}
	x, y, z := publish("x", 1, messaging.MaxPayload), publish("y", 1, messaging.MaxPayload), publish("z", 1, messaging.MaxPayload)
	if queues := read(x, y, z); len(queues) != 2 {
		t.Fatal("byte budget failed to include event framing")
	}
	// Even a metadata read that follows an absent key must fail closed.
	requireNoError(t, m.db.Put(addressKey(outboxFamily, "default", b.Key), []byte("corrupt")))
	queries := []*cluster.PrefixRequest{{Key: []byte("unknown")}, {Key: b.Key}}
	if queues, err := m.QueuePrefixes(t.Context(), m.Target(), "default", queries); queues != nil || !errors.Is(err, errCorrupt) {
		t.Fatalf("partial proof on metadata error: %v, %v", queues, err)
	}
}
