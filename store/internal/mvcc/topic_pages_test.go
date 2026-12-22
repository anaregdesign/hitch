package mvcc

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"google.golang.org/protobuf/proto"
)

// H-RET-01, H-RET-03. A single hot partition, one idle protected Group.
func TestRetentionPages(t *testing.T) {
	dir := t.TempDir()
	m := openTestMachine(t, dir)
	policy, err := messaging.Parse(`[{"keyspace":"default","id":"events","partitions":1,"publishers":["gateway-a"],"groups":{"slow":["reader"]},"retention_bytes":4194304,"retain_until_ack":true}]`)
	requireNoError(t, err)
	m.ConfigureMessaging(policy)
	topic := policy.Topic("default", "events")
	key := []byte("order")
	part := topic.Route(key)
	anchor := contract.TopicAnchor(part)
	state, err := topic.OpenPartition(part, nil, 1)
	requireNoError(t, err)
	var used uint32
	verify := func(m *Machine) {
		t.Helper()
		raw, _, err := m.MessageSnapshot(t.Context(), m.Target(), "default", anchor, true)
		requireNoError(t, err)
		s, err := topic.OpenPartition(part, raw, 1)
		requireNoError(t, err)
		head, err := m.db.Get(addressKey(topicFamily, "default", anchor))
		requireNoError(t, err)
		h, err := parseHead(head, true)
		requireNoError(t, err)
		if !proto.Equal(state, s) || h.eventBytes != used || h.first != 0 || h.next != state.Next {
			t.Fatalf("retention mismatch, got %d bytes, offsets [%d,%d)", h.eventBytes, h.first, h.next)
		}
	}
	start := time.Now()
	for i := range 10 {
		ts := uint64(i + 2)
		_, rev, err := m.MessageSnapshot(t.Context(), m.Target(), "default", anchor, true)
		requireNoError(t, err)
		id := messaging.Digest(binary.BigEndian.AppendUint64(nil, ts))
		event := &cluster.TopicEvent{EventId: id, TransactionId: id, CommitTs: ts - 1, Publication: &kv.Publication{TopicId: "events", Key: key, Payload: bytes.Repeat([]byte{byte(i)}, 400<<10)}}
		transferPrefix(t, topic, state, 1, state.Next, event)
		delta := proto.CloneOf(state)
		delta.History = delta.History[len(delta.History)-1:]
		delta.Lanes = delta.Lanes[len(delta.Lanes)-1:]
		used += uint32(proto.Size(delta.History[0]))
		cmd := &cluster.MessageCommand{Target: m.Target(), Keyspace: "default", Key: anchor, ExpectedDigest: rev, CommitTs: ts, Oldest: 0, Operation: &cluster.MessageCommand_Topic{Topic: delta}}
		if proto.Size(cmd) > messaging.MaxQueueBytes {
			t.Fatal("proposal copied history")
		}
		applyMessageTest(t, m, cmd)
	}
	t.Logf("10 x 400 KiB, %d retained in %s", used, time.Since(start))
	verify(m)
	start = time.Now()
	for i := range 32 {
		id := messaging.Digest(binary.BigEndian.AppendUint64(nil, 100+uint64(i)))
		e := &cluster.TopicEvent{EventId: id, TransactionId: id, CommitTs: 12, Publication: &kv.Publication{TopicId: "events", Key: key, Payload: make([]byte, 400<<10)}}
		b := &cluster.SourcePrefix{Key: key, Generation: 1, First: state.Next, Events: []*cluster.TopicEvent{e}}
		if _, err := topic.Transfer(state, []*cluster.SourcePrefix{b}, nil); err != messaging.ErrFull {
			t.Fatalf("missing pressure at %d: %v", i, err)
		}
	}
	t.Logf("32 rejected hot offers in %s", time.Since(start))
	verify(m)
	requireNoError(t, m.Close())
	m = openTestMachine(t, dir)
	m.ConfigureMessaging(policy)
	verify(m)
	cut := messageCut(t, m, 12)
	pin, err := m.OpenBackupExport(cut)
	requireNoError(t, err)
	defer pin.Close()
	var records []*cluster.BackupRecord
	_, err = pin.Export(t.Context(), 1024, func(b *cluster.BackupRecordBatch) error {
		for _, rec := range b.Records {
			if len(rec.Value) > messaging.MaxStateBytes {
				t.Fatal("oversize record")
			}
			records = append(records, proto.CloneOf(rec))
		}
		return nil
	})
	requireNoError(t, err)
	if len(records) < 4 {
		t.Fatal("history not paged")
	}
	route := m.Route()
	route.Target.ClusterIncarnation = []byte("restored")
	serialize := func(rs []*cluster.BackupRecord) []byte {
		var image bytes.Buffer
		image.WriteString(BackupShardMagic)
		for _, rec := range rs {
			requireNoError(t, WriteBackupEntry(&image, rec))
		}
		return image.Bytes()
	}
	corrupt := proto.CloneOf(records[0])
	binary.BigEndian.PutUint32(corrupt.Value[10:], used-1)
	for _, bad := range [][]*cluster.BackupRecord{records[:len(records)-1], {records[0], records[2], records[1]}, append([]*cluster.BackupRecord{corrupt}, records[1:]...), append([]*cluster.BackupRecord{records[0], records[1]}, records[1:]...)} {
		if _, err := BackupDigest(t.Context(), bytes.NewReader(serialize(bad)), route.Range, cut.BackupTs, nil); err == nil {
			t.Fatal("accepted malformed series")
		}
	}
	image := serialize(records)
	digest, err := BackupDigest(t.Context(), bytes.NewReader(image), route.Range, cut.BackupTs, nil)
	requireNoError(t, err)
	dest, err := Open(t.TempDir(), route.Target, route.Range, telemetry.TarpDatabase{})
	requireNoError(t, err)
	defer dest.Close()
	dest.ConfigureMessaging(policy)
	staged, err := dest.PrepareBackup(t.Context(), bytes.NewReader(image), route, cut.BackupTs, sha256.Sum256(image), digest)
	requireNoError(t, err)
	defer staged.Close()
	requireNoError(t, staged.Publish())
	verify(dest)
	raw, _, err := dest.MessageSnapshot(t.Context(), dest.Target(), "default", anchor, true)
	requireNoError(t, err)
	restored, err := topic.OpenPartition(part, raw, 2)
	requireNoError(t, err)
	start = time.Now()
	for i := range 10 {
		req := &cluster.SubscribeRequest{Target: dest.Target(), Topic: part, Group: "slow", Consumer: "worker", MaxBytes: 512 << 10, MaxEvents: 1}
		d, err := topic.Subscribe(restored, req, "reader", 0)
		requireNoError(t, err)
		if len(d.Events) != 1 || !proto.Equal(d.Events[0], state.History[i]) {
			t.Fatalf("replay divergence at offset %d", i)
		}
		_, err = topic.Ack(restored, &cluster.AckRequest{Target: req.Target, Topic: part, Group: req.Group, Consumer: req.Consumer, AckToken: d.AckToken}, "reader")
		requireNoError(t, err)
	}
	if len(restored.History) != 0 {
		t.Fatal("reclaim stalled")
	}
	t.Logf("replayed 10 offsets in %s", time.Since(start))
}
