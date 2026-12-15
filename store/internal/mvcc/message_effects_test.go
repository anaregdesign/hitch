package mvcc

import (
	"bytes"
	"errors"
	"testing"

	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"google.golang.org/protobuf/proto"
)

// Issue a real range and propose one projection against its exact preimage.
func effectCommand(t *testing.T, m *Machine) *cluster.MessageCommand {
	t.Helper()
	messagesForTest(t, m)
	topic := m.policy.Topic("default", "events")
	key := []byte("c")
	s, err := topic.OpenPartition(topic.Route(key), nil, 1)
	requireNoError(t, err)
	_, err = topic.Append(s, &cluster.TopicEvent{
		EventId: bytes.Repeat([]byte{1}, 32), TransactionId: bytes.Repeat([]byte{2}, 32), CommitTs: 1,
		Publication: &kv.Publication{TopicId: "events", Key: key},
	}, 1, 0)
	requireNoError(t, err)
	sub := &cluster.SubscribeRequest{Target: m.Target(), Topic: s.Topic, Group: "workers", Consumer: "worker", MaxEvents: 1, MaxBytes: 1024}
	d, err := topic.Subscribe(s, sub, "subscriber", 0)
	requireNoError(t, err)
	c := &cluster.MessageCommand{Target: m.Target(), Keyspace: "default", Key: contract.TopicAnchor(s.Topic),
		ExpectedDigest: messaging.Digest(nil), CommitTs: 2, Operation: &cluster.MessageCommand_Topic{Topic: s}}
	applyMessageTest(t, m, c)
	_, c.ExpectedDigest, err = m.MessageSnapshot(t.Context(), m.Target(), c.Keyspace, c.Key, true)
	requireNoError(t, err)
	c.EffectPrincipal = "subscriber"
	c.EffectAck = &cluster.AckRequest{Target: m.Target(), Topic: s.Topic, Group: sub.Group, Consumer: sub.Consumer, AckToken: d.AckToken,
		Effects: &kv.ApplyRequest{Keyspace: c.Keyspace,
			Checks:    []*kv.Check{{Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}}},
			Mutations: []*kv.Mutation{put(c.Key, []byte("local")), put(key, []byte("change"))}}}
	c.CommitTs, s.NowMillis = 10, 9
	_, err = topic.Ack(s, c.EffectAck, c.EffectPrincipal)
	requireNoError(t, err)
	s.History, s.Producers = nil, nil
	return c
}

func effectRecord(t *testing.T, m *Machine, key []byte) *kv.Record {
	t.Helper()
	req := getRequest(m, "default", key)
	pin, err := m.PinCurrentRead(t.Context(), req)
	requireNoError(t, err)
	resp, err := pin.Get(t.Context(), req)
	requireNoError(t, err)
	requireNoError(t, pin.Close())
	return resp.GetResponse().GetRecord()
}

func TestAckEffectsPublishAndReopen(t *testing.T) {
	dir := t.TempDir()
	m := openTestMachine(t, dir)
	c := effectCommand(t, m)
	var partition, outbox int
	m.ObserveMessages(func(s *cluster.TopicPartitionState) {
		if s == nil {
			outbox++
		} else {
			partition++
		}
	})
	m.EnablePersistence()
	raw, err := MessageCommand(c)
	requireNoError(t, err)
	results, err := m.ApplyBatch([]BatchEntry{{2, raw}, {3, raw}})
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(results[0]))
	if !errors.Is(CheckOutcome(results[1]), ErrTxnConflict) || partition != 1 || outbox != 1 {
		t.Fatalf("duplicate proposal %v, partition wakes %d, CDC wakes %d", CheckOutcome(results[1]), partition, outbox)
	}
	verify := func(m *Machine) {
		t.Helper()
		state, digest, err := m.MessageSnapshot(t.Context(), m.Target(), c.Keyspace, c.Key, true)
		requireNoError(t, err)
		topic := m.policy.Topic(c.Keyspace, "events")
		s, err := topic.OpenPartition(c.EffectAck.Topic, state, 11)
		requireNoError(t, err)
		if g := messaging.FindGroup(s, "workers"); g.GetNext() != 1 || len(g.Ranges) != 0 {
			t.Fatal("cursor did not commit with effects")
		}
		reply, err := topic.Ack(s, c.EffectAck, c.EffectPrincipal)
		requireNoError(t, err)
		if reply.GetNextOffset() != 1 {
			t.Fatal("lost ACK result")
		}
		// Even a fresh CAS cannot authorize replaying an applied effect.
		retry := proto.CloneOf(c)
		retry.ExpectedDigest, retry.CommitTs = digest, 12
		rejectAckEffects(t, m, retry, ErrInvalid)
		for _, op := range c.EffectAck.Effects.Mutations {
			got := effectRecord(t, m, op.Key)
			if !bytes.Equal(got.GetValue(), op.GetPutValue()) || !bytes.Equal(got.GetRevision(), Revision(m.target.ClusterIncarnation, c.CommitTs)) {
				t.Fatalf("ordinary MVCC result %v for %x", got, op.Key)
			}
		}
		q, _ := queued(t, m, []byte("c"))
		if len(q.Events) != 1 || !proto.Equal(q.Events[0].Change, c.EffectAck.Effects.Mutations[1]) ||
			q.Events[0].CommitTs != c.CommitTs || q.Events[0].SourceUnixMillis != 9 {
			t.Fatalf("CDC %v", q.Events)
		}
	}
	verify(m)
	requireNoError(t, m.Close())
	m = openTestMachine(t, dir)
	messagesForTest(t, m)
	verify(m)
}

func rejectAckEffects(t *testing.T, m *Machine, c *cluster.MessageCommand, want error) {
	t.Helper()
	cmd, err := MessageCommand(c)
	requireNoError(t, err)
	out, err := m.Apply(m.Applied()+1, cmd)
	requireNoError(t, err)
	if got := CheckOutcome(out); !errors.Is(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	_, d, err := m.MessageSnapshot(t.Context(), m.Target(), c.Keyspace, c.Key, true)
	requireNoError(t, err)
	if !bytes.Equal(d, c.ExpectedDigest) {
		t.Fatal("failed projection advanced the Group")
	}
}

func TestAckEffectsRejectAtomically(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	base := effectCommand(t, m)
	var wakes int
	m.ObserveMessages(func(*cluster.TopicPartitionState) { wakes++ })
	for _, test := range []struct {
		name string
		edit func(*kv.ApplyRequest)
		want error
	}{
		{"wrong Keyspace", func(e *kv.ApplyRequest) { e.Keyspace = "other" }, ErrInvalid},
		{"missing writes", func(e *kv.ApplyRequest) { e.Mutations = nil }, ErrInvalid},
		{"public receipt", func(e *kv.ApplyRequest) { e.OperationId = []byte("op") }, ErrInvalid},
		{"publication", func(e *kv.ApplyRequest) { e.Publications = []*kv.Publication{{}} }, ErrInvalid},
		{"duplicate key", func(e *kv.ApplyRequest) { e.Mutations = append(e.Mutations, e.Mutations[0]) }, ErrInvalid},
		{"guard", func(e *kv.ApplyRequest) {
			e.Checks[0].Condition = &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_PRESENT}
		}, ErrAckCondition},
		{"read view", func(e *kv.ApplyRequest) { e.Checks[0].ReadView = make([]byte, 32) }, ErrAckCondition},
		{"CDC budget after staging", func(e *kv.ApplyRequest) {
			for _, key := range []string{"ca", "cb", "cc"} {
				e.Mutations = append(e.Mutations, put([]byte(key), make([]byte, MaxValueBytes)))
			}
		}, ErrTooLarge},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := proto.CloneOf(base)
			test.edit(c.EffectAck.Effects)
			d, err := messaging.AckDigest(c.EffectAck)
			requireNoError(t, err)
			c.GetTopic().Groups[0].LastAck = d
			rejectAckEffects(t, m, c, test.want)
		})
	}
	c := proto.CloneOf(base)
	c.EffectAck.Effects.Mutations[0] = put(c.Key, []byte("forged"))
	rejectAckEffects(t, m, c, ErrInvalid)
	c = proto.CloneOf(base)
	c.EffectPrincipal = "other"
	rejectAckEffects(t, m, c, ErrInvalid)
	c = proto.CloneOf(base)
	c.GetTopic().NowMillis = c.GetTopic().Groups[0].LeaseUntilMillis
	rejectAckEffects(t, m, c, ErrInvalid)
	m.bounds.End = PhysicalPosition("default", []byte("c"))
	rejectAckEffects(t, m, base, ErrAckPlacement)
	m.bounds.End = nil
	q, _ := queued(t, m, []byte("c"))
	if effectRecord(t, m, base.Key) != nil || effectRecord(t, m, []byte("c")) != nil ||
		len(q.Events) != 0 || m.state.outbox.bytes != 0 {
		t.Fatal("rejection leaked a staged write")
	}
	intent, err := PrewriteCommand(&cluster.PrewriteRequest{Target: m.Target(), Transaction: transaction(m, "default", []byte("a"), 4),
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put([]byte("c"), []byte("other"))}}})
	requireNoError(t, err)
	applyHistoryTest(t, m, intent)
	rejectAckEffects(t, m, base, ErrTxnConflict)
	if wakes != 0 {
		t.Fatal("failed ACK woke a reader")
	}
}

func TestAckEffectsRespectReadFenceAndLatePrewrite(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	c := effectCommand(t, m)
	key := []byte("c")
	applyTestPut(t, m, m.Applied()+1, "default", key, []byte("before"), 3)
	req := getRequest(m, "default", key)
	before := pinTestRead(t, m, m.Applied()+1, c.CommitTs, req)
	resp, err := before.Get(t.Context(), req)
	requireNoError(t, err)
	observed := resp.GetResponse()
	if len(observed.GetReadView()) == 0 {
		t.Fatal("read failed to issue a view")
	}
	c.EffectAck.Effects.Checks[0] = &kv.Check{Key: key, ReadView: observed.ReadView,
		Condition: &kv.Check_Revision{Revision: observed.Record.Revision}}
	c.EffectAck.Effects.Mutations[1] = &kv.Mutation{Key: key, Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}}}
	c.GetTopic().Groups[0].LastAck, err = messaging.AckDigest(c.EffectAck)
	requireNoError(t, err)
	rejectAckEffects(t, m, c, ErrTxnConflict)
	c.CommitTs++
	applyMessageTest(t, m, c)
	if effectRecord(t, m, key) != nil {
		t.Fatal("guarded delete left a visible version")
	}
	q, _ := queued(t, m, key)
	if len(q.Events) != 2 || q.Events[1].Change.GetDelete() == nil || q.Events[1].CommitTs != c.CommitTs {
		t.Fatalf("missing delete CDC event %v", q.Events)
	}
	cmd, err := PrewriteCommand(&cluster.PrewriteRequest{Target: m.Target(), Transaction: transaction(m, "default", []byte("a"), 5),
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(key, []byte("stale"))}}})
	requireNoError(t, err)
	out, err := m.Apply(m.Applied()+1, cmd)
	requireNoError(t, err)
	if !errors.Is(CheckOutcome(out), ErrTxnConflict) {
		t.Fatalf("late prewrite passed an ACK effect: %v", CheckOutcome(out))
	}
}
