package mvcc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

func messagesForTest(t *testing.T, m *Machine) {
	t.Helper()
	p, err := messaging.Parse(`[{"keyspace":"default","id":"events","partitions":1,"publishers":["gateway-a"],"groups":{"workers":["subscriber"]},"retention_bytes":1048576,"retention_millis":60000,"cdc":{"start":"Yw==","end":"ZA=="}}]`)
	requireNoError(t, err)
	m.ConfigureMessaging(p)
}

func TestMessagingWakeSeesAppliedOutboxBeforePersistence(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	messagesForTest(t, m)
	var wakes int
	m.ObserveMessages(func(topic *cluster.TopicPartitionState) {
		if topic != nil {
			t.Fatal("source signaled a partition change")
		}
		wakes++
	})
	release, started, _ := suspendStorage(t, m, nil)
	key := []byte("c") // Registered CDC range.
	cmd, err := ApplyCommand(singlePut(m, "default", key, []byte("body"), 1), 2)
	requireNoError(t, err)
	results, err := m.ApplyBatch([]BatchEntry{{Index: 1, Data: cmd}})
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(results[0]))
	<-started
	timer := time.AfterFunc(5*time.Second, release)
	defer timer.Stop()
	if wakes != 1 {
		t.Fatalf("source wakeups %d", wakes)
	}
	keys, err := m.PendingHeads(t.Context(), m.Target(), nil)
	requireNoError(t, err)
	if len(keys) != 1 || !bytes.Equal(keys[0].Address, PhysicalPosition("default", key)) {
		t.Fatalf("applied source missing before persistence: %x", keys)
	}
	more, err := m.PendingHeads(t.Context(), m.Target(), keys[0].Address)
	requireNoError(t, err)
	if len(more) > 0 {
		t.Fatal("Outbox cursor repeated a key")
	}
	if !timer.Stop() {
		t.Fatal("scan waited for storage")
	}
	release()
	requireNoError(t, m.FlushApplied(1))
	keys, err = m.PendingHeads(t.Context(), m.Target(), nil)
	requireNoError(t, err)
	if len(keys) != 1 || wakes != 1 {
		t.Fatalf("duplicate or skipped source after drain: %x, %d wakes", keys, wakes)
	}
}

func TestMessagingNoticeOnlyForPublishedPartition(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	messagesForTest(t, m)
	topic := m.policy.Topic("default", "events")
	key := []byte("c")
	state, err := topic.OpenPartition(topic.Route(key), nil, 1)
	requireNoError(t, err)
	transferPrefix(t, topic, state, 1, 0, &cluster.TopicEvent{
		EventId: bytes.Repeat([]byte{1}, 32), TransactionId: bytes.Repeat([]byte{2}, 32), CommitTs: 1,
		Publication: &kv.Publication{TopicId: "events", Key: key},
	})
	var calls int
	m.ObserveMessages(func(got *cluster.TopicPartitionState) {
		calls++
		if len(got.History) != 1 || got.History[0] != nil || got.Next != state.Next || !proto.Equal(got.Topic, state.Topic) {
			t.Fatal("wakeup did not describe the published partition")
		}
	})
	cmd := &cluster.MessageCommand{Target: m.Target(), Keyspace: "default", Key: contract.TopicAnchor(state.Topic),
		ExpectedDigest: messaging.Digest(nil), CommitTs: 2, Operation: &cluster.MessageCommand_Topic{Topic: state}}
	applyMessageTest(t, m, cmd)
	if calls != 1 || m.state.messages.partition != nil {
		t.Fatal("missing publication or retained history")
	}
	// The same preimage is now stale. A rejected CAS must not wake anyone.
	cmd.CommitTs++
	raw, err := MessageCommand(cmd)
	requireNoError(t, err)
	out, err := m.Apply(m.Applied()+1, raw)
	requireNoError(t, err)
	if !errors.Is(CheckOutcome(out), ErrTxnConflict) || calls != 1 {
		t.Fatalf("stale proposal: outcome %v, notices %d", CheckOutcome(out), calls)
	}
}

func queued(t *testing.T, m *Machine, key []byte) (*cluster.MessageQueue, []byte) {
	t.Helper()
	q, d, err := m.QueueSnapshot(t.Context(), m.Target(), "default", key)
	requireNoError(t, err)
	return q, d
}

func transferPrefix(t *testing.T, topic *messaging.Topic, s *cluster.TopicPartitionState, generation, first uint64, events ...*cluster.TopicEvent) *cluster.PrefixReceipt {
	t.Helper()
	b := &cluster.SourcePrefix{Key: events[0].Publication.Key, Generation: generation, First: first, Events: events}
	receipts, err := topic.Transfer(s, []*cluster.SourcePrefix{b}, nil)
	requireNoError(t, err)
	if len(receipts) != 1 || int(receipts[0].Count) != len(events) {
		t.Fatalf("partial transfer of %d events: %v", len(events), receipts)
	}
	return receipts[0]
}

func retireMessage(m *Machine, ts uint64, receipts ...*cluster.PrefixReceipt) *cluster.MessageCommand {
	return &cluster.MessageCommand{Target: m.Target(), Keyspace: "default", CommitTs: ts,
		Operation: &cluster.MessageCommand_Retire{Retire: &cluster.RetireBatch{Prefixes: receipts}}}
}

func applyMessageTest(t *testing.T, m *Machine, c *cluster.MessageCommand) {
	t.Helper()
	raw, err := MessageCommand(c)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(applyHistoryTest(t, m, raw)))
}

func rejectMessage(t *testing.T, m *Machine, c *cluster.MessageCommand, want error) {
	t.Helper()
	cmd, err := MessageCommand(c)
	requireNoError(t, err)
	out, err := m.Apply(m.Applied()+1, cmd)
	requireNoError(t, err)
	if !errors.Is(CheckOutcome(out), want) {
		t.Fatalf("message rejection = %v, want %v", CheckOutcome(out), want)
	}
}

func TestMessagingAtomicDecisionAndRestoreDuringHandoff(t *testing.T) {
	dir := t.TempDir()
	m := openTestMachine(t, dir)
	messagesForTest(t, m)
	m.EnablePersistence()
	key := []byte{'c', 0, 255}
	req := singlePut(m, "default", key, []byte("order"), 1)
	req.Request.Publications = []*kv.Publication{{TopicId: "events", Key: key, Payload: []byte("event")}}
	failed := proto.CloneOf(req)
	failed.Transaction.AttemptId = testAttemptID(2)
	failed.Request.Checks = []*kv.Check{{Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_PRESENT}}}
	fail, err := ApplyCommand(failed, 1)
	requireNoError(t, err)
	ok, err := ApplyCommand(req, 2)
	requireNoError(t, err)
	batch, err := m.ApplyBatch([]BatchEntry{{1, fail}, {2, ok}, {3, ok}})
	requireNoError(t, err)
	resp, err := DecodeApply(batch[0])
	requireNoError(t, err)
	if resp.GetResponse().GetConditionFailed() == nil {
		t.Fatal("guard accepted")
	}
	q, _ := queued(t, m, key)
	if len(q.Events) != 2 || q.Events[0].Change != nil || q.Events[1].Change == nil {
		t.Fatalf("duplicate or missing obligations: %v", q)
	}
	topic := m.policy.Topic("default", "events")
	anchor := contract.TopicAnchor(topic.Route(key))
	partition, err := topic.OpenPartition(topic.Route(key), nil, 1)
	requireNoError(t, err)
	accepted := transferPrefix(t, topic, partition, q.Generation, q.First, q.Events[0])
	applyMessageTest(t, m, &cluster.MessageCommand{Target: m.Target(), Keyspace: "default", Key: anchor, ExpectedDigest: messaging.Digest(nil), CommitTs: 3, Operation: &cluster.MessageCommand_Topic{Topic: partition}})
	applyMessageTest(t, m, retireMessage(m, 5, accepted))
	q, _ = queued(t, m, key)
	if q.Generation != 2 || q.First != 1 || len(q.Events) != 1 {
		t.Fatal("partial retirement changed the source generation or lost the next ordinal")
	}
	other := []byte("c2")
	applyTestPut(t, m, m.Applied()+1, "default", other, []byte("second source"), 5)
	second, _ := queued(t, m, other)
	_, topicDigest, err := m.MessageSnapshot(t.Context(), m.Target(), "default", anchor, true)
	requireNoError(t, err)
	receipts, err := topic.Transfer(partition, []*cluster.SourcePrefix{
		{Key: key, Generation: q.Generation, First: q.First, Events: q.Events},
		{Key: other, Generation: second.Generation, First: second.First, Events: second.Events},
	}, nil)
	requireNoError(t, err)
	partition.History = partition.History[1:] // Append delta contains only the new suffix.
	partition.Lanes = partition.Lanes[1:]
	applyMessageTest(t, m, &cluster.MessageCommand{Target: m.Target(), Keyspace: "default", Key: anchor, ExpectedDigest: topicDigest, CommitTs: 7, Operation: &cluster.MessageCommand_Topic{Topic: partition}})
	// The cut sees the second append, but not its source retirement.
	reqCut := messageCut(t, m, 7)
	applyMessageTest(t, m, retireMessage(m, 8, receipts...))
	requireNoError(t, m.Close())
	m = openTestMachine(t, dir)
	messagesForTest(t, m)
	if q, _ := queued(t, m, key); len(q.Events) != 0 {
		t.Fatal("retired source reappeared")
	}
	pin, err := m.OpenBackupExport(reqCut)
	requireNoError(t, err)
	var data bytes.Buffer
	data.WriteString(BackupShardMagic)
	complete, err := pin.Export(t.Context(), 1024, func(b *cluster.BackupRecordBatch) error {
		for _, r := range b.Records {
			if err := WriteBackupEntry(&data, r); err != nil {
				return err
			}
		}
		return nil
	})
	requireNoError(t, err)
	requireNoError(t, pin.Close())
	if complete.RecordCount != 5 {
		t.Fatalf("cut should include two documents, Topic and both pending sources: %v", complete)
	}
	route := proto.CloneOf(m.Route())
	route.Target.ClusterIncarnation = []byte("next")
	image, err := BackupDigest(t.Context(), bytes.NewReader(data.Bytes()), route.Range, reqCut.BackupTs, nil)
	requireNoError(t, err)
	if !bytes.Equal(complete.RangeSha256, image.LogicalHash[:]) {
		t.Fatal("cut digest")
	}
	dest, err := Open(t.TempDir(), route.Target, route.Range, telemetry.TarpDatabase{})
	requireNoError(t, err)
	defer dest.Close()
	if bad, e := dest.PrepareBackup(t.Context(), bytes.NewReader(data.Bytes()), route, reqCut.BackupTs, sha256.Sum256(data.Bytes()), image); e == nil {
		bad.Close()
		t.Fatal("restore accepted a missing policy")
	}
	messagesForTest(t, dest)
	restore, err := dest.PrepareBackup(t.Context(), bytes.NewReader(data.Bytes()), route, reqCut.BackupTs, sha256.Sum256(data.Bytes()), image)
	requireNoError(t, err)
	defer restore.Close()
	requireNoError(t, restore.Publish())
	restored, _ := queued(t, dest, key)
	if !proto.Equal(restored, q) {
		t.Fatal("Event IDs or payload changed on restore")
	}
	raw, _, err := dest.MessageSnapshot(t.Context(), dest.Target(), "default", anchor, true)
	requireNoError(t, err)
	reopened, err := topic.OpenPartition(topic.Route(key), raw, 2)
	requireNoError(t, err)
	replay := transferPrefix(t, topic, reopened, restored.Generation, restored.First, restored.Events[0])
	otherRestored, _ := queued(t, dest, other)
	replayOther := transferPrefix(t, topic, reopened, otherRestored.Generation, otherRestored.First, otherRestored.Events...)
	if replay.Offset != 1 || replayOther.Offset != 2 || len(reopened.History) != 3 || len(reopened.Lanes) != 2 {
		t.Fatal("handoff replay appended again")
	}
	applyMessageTest(t, dest, retireMessage(dest, 8, replayOther, replay))
	if dest.state.outbox.bytes != 0 {
		t.Fatal("restored multi-key receipt did not retire both prefixes")
	}
	floor, err := ReadFloorCommand(m.Target(), 9)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(applyHistoryTest(t, m, floor)))
	var cursor []byte
	for range 8 {
		p, err := m.PlanHistory(t.Context(), cursor)
		requireNoError(t, err)
		if p.Command != nil {
			requireNoError(t, CheckOutcome(applyHistoryTest(t, m, p.Command)))
		}
		cursor = p.Before
		if cursor == nil {
			break
		}
	}
	if _, err := m.db.Get(keyedTimestamp(priorOutboxFamily, "default", key, 5)); !errors.Is(err, tarp.ErrNotFound) {
		t.Fatalf("retired source before-image retained: %v", err)
	}
}

func TestMessagingTwoPhaseResolutionAndBackup(t *testing.T) {
	dir := t.TempDir()
	m := openTestMachine(t, dir)
	messagesForTest(t, m)
	key := []byte("c")
	txn := transaction(m, "default", []byte("a"), 2)
	change := put(key, []byte("order"))
	change.Publications = []*kv.Publication{{TopicId: "events", Key: key, Payload: []byte("event"), Ordinal: 1}}
	pre, err := PrewriteCommand(&cluster.PrewriteRequest{Target: m.Target(), Transaction: txn, WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{change}}})
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(applyHistoryTest(t, m, pre)))
	if q, _ := queued(t, m, key); len(q.Events) != 0 || m.state.outbox.bytes == 0 {
		t.Fatal("private intent must reserve capacity without delivery")
	}
	requireNoError(t, m.Close())
	m = openTestMachine(t, dir)
	messagesForTest(t, m)
	cut := &cluster.ExportBackupRangeRequest{Target: m.Target(), BackupId: bytes.Repeat([]byte{2}, 16), BackupTs: 5, PhysicalRange: &cluster.PhysicalKeyRange{}}
	fence, err := BackupReadFenceCommand(cut)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(applyHistoryTest(t, m, fence)))
	pin, err := m.OpenBackupExport(cut)
	requireNoError(t, err)
	status := committedStatus(4)
	ctx := WithPrimaryResolver(t.Context(), func(context.Context, *cluster.TxnRef) (*cluster.PrimaryStatus, error) { return status, nil })
	projected := new(cluster.MessageQueue)
	_, err = pin.Export(ctx, 1024, func(b *cluster.BackupRecordBatch) error {
		for _, rec := range b.Records {
			if rec.PrivateFamily == uint32(outboxFamily) {
				return proto.Unmarshal(rec.Value, projected)
			}
		}
		return nil
	})
	requireNoError(t, err)
	requireNoError(t, pin.Close())
	if len(projected.Events) != 2 || projected.Generation != 4 || projected.First != 0 {
		t.Fatal("late secondary missing from cut")
	}
	resolve, err := ResolveCommand(SingleResolveRequest(m.Target(), txn, [][]byte{key}), status)
	requireNoError(t, err)
	for range 2 {
		requireNoError(t, CheckOutcome(applyHistoryTest(t, m, resolve)))
	}
	q, _ := queued(t, m, key)
	if !proto.Equal(q, projected) {
		t.Fatal("resolved source differs from cut")
	}
	if _, err := m.db.Get(addressKey(reservedFamily, "default", key)); !errors.Is(err, tarp.ErrNotFound) {
		t.Fatal("reservation not released")
	}
}

// A parent retains its frozen split seed outside its owned range. A later
// absorb must replace that image, including records the child has retired.
func TestMessagingSplitMergeKeepsOnlyCurrentHeads(t *testing.T) {
	t.Run("fresh merge", func(t *testing.T) { exerciseSplitMergeMessaging(t, false) })
	t.Run("paged replacement", func(t *testing.T) { exerciseSplitMergeMessaging(t, true) })
}

func exerciseSplitMergeMessaging(t *testing.T, paged bool) {
	left := openTestMachine(t, t.TempDir())
	messagesForTest(t, left)
	done, pending, other := []byte("r1"), []byte("p"), []byte("r2")
	for i, key := range [][]byte{done, pending, other} {
		req := singlePut(left, "default", key, []byte("value"), uint64(i+1))
		req.Request.Publications = []*kv.Publication{{TopicId: "events", Key: key, Payload: key}}
		cmd, err := ApplyCommand(req, uint64(i+2))
		requireNoError(t, err)
		applyHistoryTest(t, left, cmd)
	}
	want, _ := queued(t, left, pending)
	topic := left.policy.Topic("default", "events")
	part := topic.Route(pending)
	anchor := contract.TopicAnchor(part)
	snapshot := func(m *Machine) (*cluster.TopicPartitionState, []byte) {
		t.Helper()
		raw, digest, err := m.MessageSnapshot(t.Context(), m.Target(), "default", anchor, true)
		requireNoError(t, err)
		s, err := topic.OpenPartition(part, raw, 1)
		requireNoError(t, err)
		return s, digest
	}
	// Lose the first multi-key reply. Split its sources between owners,
	// or move both sources and the Topic (split exactly at its anchor).
	partition, rev := snapshot(left)
	second, _ := queued(t, left, other)
	receipts, err := topic.Transfer(partition, []*cluster.SourcePrefix{
		{Key: pending, Generation: want.Generation, Events: want.Events},
		{Key: other, Generation: second.Generation, Events: second.Events},
	}, nil)
	requireNoError(t, err)
	applyMessageTest(t, left, &cluster.MessageCommand{Target: left.Target(), Keyspace: "default", Key: anchor,
		ExpectedDigest: rev, CommitTs: 5, Operation: &cluster.MessageCommand_Topic{Topic: partition}})
	old := left.Target()
	boundary := done
	if paged {
		boundary = anchor
	}
	split := testSplitStep(left, boundary)
	proof, err := left.ProveSplit(t.Context(), split)
	requireNoError(t, err)
	applyHistoryTest(t, left, proof.Command)
	child := split.GetChild()
	right, err := Open(t.TempDir(), child.Target, child.Range, telemetry.TarpDatabase{})
	requireNoError(t, err)
	defer right.Close()
	messagesForTest(t, right)
	_, _, err = left.SeedSplitChild(t.Context(), child, right, nil)
	requireNoError(t, err)
	q, _ := queued(t, right, done)
	if len(q.Events) != 1 {
		t.Fatal("split lost source")
	}
	dest := left
	if paged {
		dest = right
	} else {
		requests := []*cluster.PrefixRequest{{Key: pending, Count: 1}, {Key: other}}
		if _, err := left.QueuePrefixes(t.Context(), old, "default", requests); !errors.Is(err, ErrStaleTarget) {
			t.Fatalf("pre-split owner: %v", err)
		}
		queues, err := left.QueuePrefixes(t.Context(), left.Target(), "default", requests)
		requireNoError(t, err)
		if len(queues) != 2 || !proto.Equal(queues[0], want) || queues[1] != nil {
			t.Fatal("split sibling was treated as owned")
		}
		requests[1].Count = 1
		if _, err := left.QueuePrefixes(t.Context(), left.Target(), "default", requests); !errors.Is(err, ErrWrongShard) {
			t.Fatalf("split owner served sibling payload: %v", err)
		}
		rejectMessage(t, left, retireMessage(left, 6, receipts...), ErrWrongShard)
	}
	partition, rev = snapshot(dest)
	if partition.Next != 2 || len(partition.Lanes) != 1 || len(partition.Lanes[0].Prefixes) != 2 {
		t.Fatal("split lost the multi-key lane")
	}
	retry := transferPrefix(t, topic, partition, second.Generation, second.First, second.Events...)
	if !proto.Equal(retry, receipts[1]) {
		t.Fatal("regrouped retry after split lost its original receipt")
	}
	applyMessageTest(t, right, retireMessage(right, 6, retry))
	accepted := transferPrefix(t, topic, partition, q.Generation, q.First, q.Events[0])
	partition.History, partition.Lanes = partition.History[2:], partition.Lanes[1:]
	applyMessageTest(t, dest, &cluster.MessageCommand{Target: dest.Target(), Keyspace: "default", Key: anchor,
		ExpectedDigest: rev, CommitTs: 7, Operation: &cluster.MessageCommand_Topic{Topic: partition}})
	applyMessageTest(t, right, retireMessage(right, 8, accepted))
	merge := &cluster.MergeAssignment{LeftTarget: left.Route(), RightSource: right.Route(), MergedRoute: left.Route()}
	merge.RightSource.Target.RangeEpoch++
	merge.MergedRoute.Target.RangeEpoch = max(merge.RightSource.Target.RangeEpoch, merge.LeftTarget.Target.RangeEpoch) + 1
	merge.MergedRoute.Range.End = nil
	fence := &cluster.TopologyStep{Id: topologyID(right, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_MERGE_SOURCE), Source: right.Route(), Assignment: &cluster.TopologyStep_Merge{Merge: merge}}
	cmd, err := right.ProveMergeFence(t.Context(), fence)
	requireNoError(t, err)
	applyHistoryTest(t, right, cmd)
	if _, err := right.QueuePrefixes(t.Context(), right.Target(), "default", []*cluster.PrefixRequest{{Key: done}}); !errors.Is(err, ErrStaleTarget) {
		t.Fatalf("fenced metadata proof: %v", err)
	}
	if _, _, err := right.MessageSnapshot(t.Context(), right.Target(), "default", pending, false); !errors.Is(err, ErrStaleTarget) {
		t.Fatalf("fenced source read: %v", err)
	}
	absorb := &cluster.TopologyStep{Id: topologyID(left, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ABSORB_MERGE_SOURCE), Source: left.Route(), Assignment: &cluster.TopologyStep_Merge{Merge: merge}}
	if paged {
		// A frozen seed can still contain reservations the child resolved.
		var stale tarp.WriteBatch
		for i := range mergeClearRows + 1 {
			key := binary.BigEndian.AppendUint32([]byte{'z'}, uint32(i))
			stale.Put(addressKey(reservedFamily, "default", key), make([]byte, 16))
		}
		requireNoError(t, left.db.Apply(&stale))
	}
	var header *cluster.MergeSourceHeader
	var offset uint64
	err = right.ExportMergeSource(t.Context(), &cluster.ExportMergeSourceRequest{SourceTarget: merge.RightSource.Target, LeftTarget: merge.LeftTarget.Target, MaxChunkBytes: 1}, func(frame *cluster.ExportMergeSourceResponse) error {
		switch {
		case frame.GetHeader() != nil:
			header = frame.GetHeader()
		case frame.GetBatch() != nil:
			entries := frame.GetBatch().Entries
			stage, err := StageMergeChunkCommand(absorb, header, offset, entries)
			requireNoError(t, err)
			if paged && offset == 0 {
				out, err := left.Apply(left.Applied()+1, stage)
				requireNoError(t, err)
				if !errors.Is(CheckOutcome(out), ErrMergeClearing) || !proto.Equal(left.Route(), merge.LeftTarget) {
					t.Fatal("incomplete clear published the range or ignored the row limit")
				}
				resume, err := StageMergeChunkCommand(absorb, header, 0, nil)
				requireNoError(t, err)
				applyHistoryTest(t, left, resume)
			}
			applyHistoryTest(t, left, stage)
			offset += uint64(len(entries))
			header = nil
		case frame.GetComplete() != nil:
			commit, err := CommitMergeAbsorbCommand(absorb, frame.GetComplete())
			requireNoError(t, err)
			applyHistoryTest(t, left, commit)
		}
		return nil
	})
	requireNoError(t, err)
	if paged {
		if _, err := left.db.Get(addressKey(reservedFamily, "default", binary.BigEndian.AppendUint32([]byte{'z'}, mergeClearRows))); !errors.Is(err, tarp.ErrNotFound) {
			t.Fatalf("reservation resurrected after merge: %v", err)
		}
	}
	if after, _ := queued(t, left, done); len(after.Events) != 0 {
		t.Fatal("merge resurrected the retired source from the frozen parent")
	}
	if after, _ := queued(t, left, other); len(after.Events) != 0 {
		t.Fatal("merge resurrected the second receipt")
	}
	if after, _ := queued(t, left, pending); !proto.Equal(after, want) {
		t.Fatal("merge changed pending source identity")
	}
	partition, _ = snapshot(left)
	replayed := transferPrefix(t, topic, partition, want.Generation, want.First, want.Events...)
	if !proto.Equal(replayed, receipts[0]) || partition.Next != 3 || len(partition.Lanes) != 2 ||
		len(partition.History) != 3 || !bytes.Equal(partition.History[2].EventId, q.Events[0].EventId) {
		t.Fatal("merge lost the second append or duplicated the first after a lost reply")
	}
}

func TestMessagingPublishAdmissionAndRollback(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	messagesForTest(t, m)
	key := []byte("r")
	publish := func(id uint64) (*cluster.ApplyResponse, error) {
		req := singlePut(m, "default", key, nil, id)
		req.Request.Mutations[0].Operation = &kv.Mutation_PublishOnly{PublishOnly: &kv.PublishOnly{}}
		req.Request.Publications = []*kv.Publication{{TopicId: "events", Key: key, Payload: make([]byte, messaging.MaxPayload)}}
		cmd, err := ApplyCommand(req, id+1)
		requireNoError(t, err)
		out, err := m.Apply(m.Applied()+1, cmd)
		requireNoError(t, err)
		return DecodeApply(out)
	}
	first, err := publish(1)
	requireNoError(t, err)
	if first.GetResponse().GetApplied() == nil || len(first.GetResponse().GetApplied().GetRevision()) != 0 {
		t.Fatal("standalone Publish changed user revision")
	}
	if _, err := m.db.Get(addressKey(indexFamily, "default", key)); !errors.Is(err, tarp.ErrNotFound) {
		t.Fatal("standalone Publish inserted a public key")
	}
	if _, err := publish(2); err != nil {
		t.Fatalf("charged backlog against enqueue work: %v", err)
	}
	if _, err := publish(3); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("queue budget: %v", err)
	}
	if q, _ := queued(t, m, key); len(q.Events) != 2 {
		t.Fatal("admission dropped or partially accepted work")
	}
	applyTestPut(t, m, m.Applied()+1, "default", []byte("other"), []byte("unrelated"), 4)
	base := m.state.outbox.bytes
	txn := transaction(m, "default", []byte("a"), 6)
	key = []byte("c")
	pre, err := PrewriteCommand(&cluster.PrewriteRequest{Target: m.Target(), Transaction: txn, WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(key, []byte("value"))}}})
	requireNoError(t, err)
	applyHistoryTest(t, m, pre)
	if m.state.outbox.bytes <= base {
		t.Fatal("CDC reservation missing")
	}
	abort, err := ResolveCommand(SingleResolveRequest(m.Target(), txn, [][]byte{key}), abortedStatus())
	requireNoError(t, err)
	applyHistoryTest(t, m, abort)
	if q, _ := queued(t, m, key); len(q.Events) != 0 || m.state.outbox.bytes != base {
		t.Fatal("rollback leaked a reservation or published CDC")
	}
}

func TestMessagingHandoffSurvivesAppendBehindHead(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	messagesForTest(t, m)
	key := []byte("c")
	applyTestPut(t, m, 1, "default", key, []byte("first"), 1)
	q, digest := queued(t, m, key)
	topic := m.policy.Topic("default", "events")
	partition, err := topic.OpenPartition(topic.Route(key), nil, 1)
	requireNoError(t, err)
	accepted := transferPrefix(t, topic, partition, q.Generation, q.First, q.Events[0])
	applyMessageTest(t, m, &cluster.MessageCommand{Target: m.Target(), Keyspace: "default", Key: contract.TopicAnchor(partition.Topic), ExpectedDigest: messaging.Digest(nil), CommitTs: 3, Operation: &cluster.MessageCommand_Topic{Topic: partition}})
	// The destination reply was in flight when the next CDC mutation arrived.
	applyTestPut(t, m, 3, "default", key, []byte("second"), 4)
	retire := retireMessage(m, 6, accepted)
	accepted.Digest = messaging.Digest(nil)
	reject := func(want error) { t.Helper(); rejectMessage(t, m, retire, want) }
	reject(ErrTxnConflict)
	accepted.Digest = digest
	retire.CommitTs = m.FenceFloor()
	accepted.First++
	reject(ErrTxnConflict)
	accepted.First--
	accepted.Generation++
	reject(ErrTxnConflict)
	accepted.Generation--
	reject(ErrStaleMessageTimestamp)
	// A read fence can also overtake a correctly verified prefix.
	messageCut(t, m, 7)
	retire.CommitTs = 7
	reject(ErrStaleMessageTimestamp)
	txn := transaction(m, "default", []byte("a"), 8)
	pre, err := PrewriteCommand(&cluster.PrewriteRequest{Target: m.Target(), Transaction: txn,
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(key, []byte("locked"))}}})
	requireNoError(t, err)
	applyHistoryTest(t, m, pre)
	reject(ErrTxnConflict)
	abort, err := ResolveCommand(SingleResolveRequest(m.Target(), txn, [][]byte{key}), abortedStatus())
	requireNoError(t, err)
	applyHistoryTest(t, m, abort)
	retire.CommitTs = m.FenceFloor() + 1
	applyMessageTest(t, m, retire)
	retire.CommitTs++
	reject(ErrTxnConflict)
	after, _ := queued(t, m, key)
	if len(after.Events) != 1 || string(after.Events[0].Change.GetPutValue()) != "second" {
		t.Fatal("tail was lost or first event remained")
	}
}

func TestMessagingAtomicRetirementAndIntent(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	messagesForTest(t, m)
	first, last := []byte("c1"), []byte("c2")
	applyTestPut(t, m, 1, "default", first, []byte("first"), 1)
	applyTestPut(t, m, 2, "default", last, []byte("last"), 2)
	request := []*cluster.PrefixRequest{{Key: first, Count: 1}, {Key: last, Count: 1}}
	queues, err := m.QueuePrefixes(t.Context(), m.Target(), "default", request)
	requireNoError(t, err)
	topic := m.policy.Topic("default", "events")
	s, err := topic.OpenPartition(topic.Route(first), nil, 1)
	requireNoError(t, err)
	receipts, err := topic.Transfer(s, []*cluster.SourcePrefix{
		{Key: first, Generation: queues[0].Generation, Events: queues[0].Events},
		{Key: last, Generation: queues[1].Generation, Events: queues[1].Events},
	}, nil)
	requireNoError(t, err)
	appendCmd := &cluster.MessageCommand{Target: m.Target(), Keyspace: "default", Key: contract.TopicAnchor(s.Topic),
		ExpectedDigest: messaging.Digest(nil), CommitTs: 4, Operation: &cluster.MessageCommand_Topic{Topic: s}}
	malformed := proto.CloneOf(appendCmd)
	malformed.GetTopic().History[1].Publication.Key = first
	rejectMessage(t, m, malformed, ErrInvalid)
	applyMessageTest(t, m, appendCmd)
	before := m.state.outbox.bytes
	retire := retireMessage(m, 5, receipts...)
	rejectMessage(t, m, retireMessage(m, 5, receipts[0], receipts[0]), ErrInvalid)
	malformed = proto.CloneOf(retire)
	malformed.GetRetire().Prefixes[1].Digest[0] ^= 1
	rejectMessage(t, m, malformed, ErrTxnConflict)
	// An intent acquired after append blocks the entire retirement.
	txn := transaction(m, "default", []byte("a"), 6)
	pre, err := PrewriteCommand(&cluster.PrewriteRequest{Target: m.Target(), Transaction: txn,
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(last, []byte("locked"))}}})
	requireNoError(t, err)
	applyHistoryTest(t, m, pre)
	heads, err := m.PendingHeads(t.Context(), m.Target(), nil)
	requireNoError(t, err)
	if len(heads) != 1 || !bytes.Equal(heads[0].Address, PhysicalPosition("default", first)) {
		t.Fatal("locked queue blocked an independent ready head")
	}
	rejectMessage(t, m, retire, ErrTxnConflict)
	abort, err := ResolveCommand(SingleResolveRequest(m.Target(), txn, [][]byte{last}), abortedStatus())
	requireNoError(t, err)
	applyHistoryTest(t, m, abort)
	messageCut(t, m, 8)
	rejectMessage(t, m, retire, ErrStaleMessageTimestamp)
	live, err := m.QueuePrefixes(t.Context(), m.Target(), "default", request)
	requireNoError(t, err)
	if m.state.outbox.bytes != before || !proto.Equal(live[0], queues[0]) || !proto.Equal(live[1], queues[1]) {
		t.Fatal("failed retirement advanced a prefix or changed admission")
	}
	applyTestPut(t, m, m.Applied()+1, "default", last, []byte("tail"), 9)
	retire.CommitTs = 11
	applyMessageTest(t, m, retire)
	retire.CommitTs++
	rejectMessage(t, m, retire, ErrTxnConflict)
	live, err = m.QueuePrefixes(t.Context(), m.Target(), "default", request)
	requireNoError(t, err)
	if live[0] == nil || live[0].Generation != 0 || live[1].First != 1 || live[1].Generation != queues[1].Generation ||
		len(live[1].Events) != 1 || string(live[1].Events[0].Change.GetPutValue()) != "tail" {
		t.Fatal("retirement lost the concurrent tail or repeated a prefix")
	}
}
