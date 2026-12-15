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
	_, err = topic.Append(state, &cluster.TopicEvent{
		EventId: bytes.Repeat([]byte{1}, 32), TransactionId: bytes.Repeat([]byte{2}, 32), CommitTs: 1,
		Publication: &kv.Publication{TopicId: "events", Key: key},
	}, 1, 0)
	requireNoError(t, err)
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

func applyMessageTest(t *testing.T, m *Machine, c *cluster.MessageCommand) {
	t.Helper()
	raw, err := MessageCommand(c)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(applyHistoryTest(t, m, raw)))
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
	q, digest := queued(t, m, key)
	if len(q.Events) != 2 || q.Events[0].Change != nil || q.Events[1].Change == nil {
		t.Fatalf("duplicate or missing obligations: %v", q)
	}
	topic := m.policy.Topic("default", "events")
	anchor := contract.TopicAnchor(topic.Route(key))
	partition, err := topic.OpenPartition(topic.Route(key), nil, 1)
	requireNoError(t, err)
	_, err = topic.Append(partition, q.Events[0], q.Generation, q.First)
	requireNoError(t, err)
	applyMessageTest(t, m, &cluster.MessageCommand{Target: m.Target(), Keyspace: "default", Key: anchor, ExpectedDigest: messaging.Digest(nil), CommitTs: 3, Operation: &cluster.MessageCommand_Topic{Topic: partition}})
	applyMessageTest(t, m, &cluster.MessageCommand{Target: m.Target(), Keyspace: "default", Key: key, ExpectedDigest: digest, CommitTs: 5,
		Generation: q.Generation, First: q.First, RetireCount: 1, Operation: &cluster.MessageCommand_RetireEventId{RetireEventId: q.Events[0].EventId}})
	q, digest = queued(t, m, key)
	if q.Generation != 2 || q.First != 1 || len(q.Events) != 1 {
		t.Fatal("partial retirement changed the source generation or lost the next ordinal")
	}
	_, topicDigest, err := m.MessageSnapshot(t.Context(), m.Target(), "default", anchor, true)
	requireNoError(t, err)
	_, err = topic.Append(partition, q.Events[0], q.Generation, q.First)
	requireNoError(t, err)
	partition.History = partition.History[1:] // Append delta contains only the new suffix.
	applyMessageTest(t, m, &cluster.MessageCommand{Target: m.Target(), Keyspace: "default", Key: anchor, ExpectedDigest: topicDigest, CommitTs: 6, Operation: &cluster.MessageCommand_Topic{Topic: partition}})
	// The cut sees the second append, but not its source retirement.
	reqCut := messageCut(t, m, 6)
	applyMessageTest(t, m, &cluster.MessageCommand{Target: m.Target(), Keyspace: "default", Key: key, ExpectedDigest: digest, CommitTs: 7,
		Generation: q.Generation, First: q.First, RetireCount: 1, Operation: &cluster.MessageCommand_RetireEventId{RetireEventId: q.Events[0].EventId}})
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
	if complete.RecordCount != 3 {
		t.Fatalf("cut should include document, Topic and pending source: %v", complete)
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
	off, err := topic.Append(reopened, restored.Events[0], restored.Generation, restored.First)
	requireNoError(t, err)
	if off != 1 || len(reopened.History) != 2 {
		t.Fatal("handoff replay appended again")
	}
	floor, err := ReadFloorCommand(m.Target(), 8)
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
	done, pending := []byte("r1"), []byte("r2")
	for i, key := range [][]byte{done, pending} {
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
	// Lose the first append reply. Move either just its source, or
	// both the source and the Topic (split exactly at its anchor).
	partition, rev := snapshot(left)
	_, err := topic.Append(partition, want.Events[0], want.Generation, want.First)
	requireNoError(t, err)
	applyMessageTest(t, left, &cluster.MessageCommand{Target: left.Target(), Keyspace: "default", Key: anchor,
		ExpectedDigest: rev, CommitTs: 4, Operation: &cluster.MessageCommand_Topic{Topic: partition}})
	boundary := []byte("m")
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
	q, digest := queued(t, right, done)
	if len(q.Events) != 1 {
		t.Fatal("split lost source")
	}
	dest := left
	if paged {
		dest = right
	}
	partition, rev = snapshot(dest)
	if partition.Next != 1 || len(partition.Producers) != 1 || !bytes.Equal(partition.Producers[0].Key, pending) {
		t.Fatal("split lost the producer table")
	}
	_, err = topic.Append(partition, q.Events[0], q.Generation, q.First)
	requireNoError(t, err)
	partition.History, partition.Producers = partition.History[1:], partition.Producers[1:]
	applyMessageTest(t, dest, &cluster.MessageCommand{Target: dest.Target(), Keyspace: "default", Key: anchor,
		ExpectedDigest: rev, CommitTs: 5, Operation: &cluster.MessageCommand_Topic{Topic: partition}})
	applyMessageTest(t, right, &cluster.MessageCommand{Target: right.Target(), Keyspace: "default", Key: done, ExpectedDigest: digest, CommitTs: 6,
		Generation: q.Generation, First: q.First, RetireCount: 1, Operation: &cluster.MessageCommand_RetireEventId{RetireEventId: q.Events[0].EventId}})
	merge := &cluster.MergeAssignment{LeftTarget: left.Route(), RightSource: right.Route(), MergedRoute: left.Route()}
	merge.RightSource.Target.RangeEpoch++
	merge.MergedRoute.Target.RangeEpoch = max(merge.RightSource.Target.RangeEpoch, merge.LeftTarget.Target.RangeEpoch) + 1
	merge.MergedRoute.Range.End = nil
	fence := &cluster.TopologyStep{Id: topologyID(right, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_MERGE_SOURCE), Source: right.Route(), Assignment: &cluster.TopologyStep_Merge{Merge: merge}}
	cmd, err := right.ProveMergeFence(t.Context(), fence)
	requireNoError(t, err)
	applyHistoryTest(t, right, cmd)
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
	if after, _ := queued(t, left, pending); !proto.Equal(after, want) {
		t.Fatal("merge changed pending source identity")
	}
	partition, _ = snapshot(left)
	replayed, err := topic.Append(partition, want.Events[0], want.Generation, want.First)
	requireNoError(t, err)
	if replayed != 0 || partition.Next != 2 || len(partition.Producers) != 2 ||
		len(partition.History) != 2 || !bytes.Equal(partition.History[1].EventId, q.Events[0].EventId) {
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
	_, err = topic.Append(partition, q.Events[0], q.Generation, q.First)
	requireNoError(t, err)
	applyMessageTest(t, m, &cluster.MessageCommand{Target: m.Target(), Keyspace: "default", Key: contract.TopicAnchor(partition.Topic), ExpectedDigest: messaging.Digest(nil), CommitTs: 3, Operation: &cluster.MessageCommand_Topic{Topic: partition}})
	// The destination reply was in flight when the next CDC mutation arrived.
	applyTestPut(t, m, 3, "default", key, []byte("second"), 4)
	retire := &cluster.MessageCommand{Target: m.Target(), Keyspace: "default", Key: key, ExpectedDigest: messaging.Digest(nil), CommitTs: 6,
		Generation: q.Generation, First: q.First, RetireCount: 1, Operation: &cluster.MessageCommand_RetireEventId{RetireEventId: q.Events[0].EventId}}
	reject := func(want error) {
		t.Helper()
		cmd, err := MessageCommand(retire)
		requireNoError(t, err)
		out, err := m.Apply(m.Applied()+1, cmd)
		requireNoError(t, err)
		if !errors.Is(CheckOutcome(out), want) {
			t.Fatalf("retirement rejection = %v, want %v", CheckOutcome(out), want)
		}
	}
	reject(ErrTxnConflict)
	retire.ExpectedDigest = digest
	retire.CommitTs = m.FenceFloor()
	retire.First++
	reject(ErrTxnConflict)
	retire.First--
	retire.Generation++
	reject(ErrTxnConflict)
	retire.Generation--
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
