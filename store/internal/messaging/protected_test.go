package messaging

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func TestProtectedPolicy(t *testing.T) {
	const raw = `[{"keyspace":"shop","id":"orders","partitions":1,"publishers":["merchant"],"groups":{"billing":["bank"]},%s}]`
	for _, fields := range []string{
		`"retain_until_ack":true`,
		`"retain_until_ack":true,"retention_bytes":0`,
		`"retain_until_ack":true,"retention_bytes":67108865`,
		`"retain_until_ack":true,"retention_bytes":512,"retention_millis":1`,
		`"retain_until_ack":true,"retention_bytes":512,"retention_millis":-1`,
		`"retention_bytes":512`,
		`"retain_until_ack":false,"retention_bytes":512,"retention_millis":0`,
	} {
		if _, err := Parse(fmt.Sprintf(raw, fields)); err == nil {
			t.Fatalf("accepted %s", fields)
		}
	}
	parse := func(fields string) *Policy {
		t.Helper()
		p, err := Parse(fmt.Sprintf(raw, fields))
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	parse(`"retain_until_ack":true,"retention_bytes":67108864`)
	protected := parse(`"retain_until_ack":true,"retention_bytes":1572864`)
	zero := parse(`"retain_until_ack":true,"retention_bytes":1572864,"retention_millis":0`)
	replay := parse(`"retention_bytes":1572864,"retention_millis":1000`)
	if !bytes.Equal(protected.Fingerprint(), zero.Fingerprint()) || bytes.Equal(protected.Fingerprint(), replay.Fingerprint()) {
		t.Fatal("policy fingerprint missed the retention mode")
	}
	if !bytes.Equal(replay.Fingerprint(), Digest([]byte(fmt.Sprintf(raw, `"retention_bytes":1572864,"retention_millis":1000`)))) {
		t.Fatal("replay policy fingerprint changed")
	}
}

func testEvent(id uint64, payload int) *cluster.TopicEvent {
	return &cluster.TopicEvent{
		EventId: Digest(binary.BigEndian.AppendUint64(nil, id)), TransactionId: Digest([]byte("tx")),
		Publication: &kv.Publication{TopicId: "orders", Key: []byte("key"), Payload: make([]byte, payload)},
		CommitTs:    42,
	}
}

func TestReplayByteLimitStillExpiresUnreadHistory(t *testing.T) {
	topic := testPolicy(t).Topic("shop", "orders")
	topic.RetentionBytes = 256
	part := topic.Route([]byte("key"))
	s, err := topic.OpenPartition(part, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if _, err := topic.Append(s, testEvent(uint64(i), 96), 1, s.Next); err != nil {
			t.Fatal(err)
		}
	}
	sub := &cluster.SubscribeRequest{Topic: part, Group: "billing", Consumer: "reader", StartOffset: proto.Uint64(0), MaxBytes: 256, MaxEvents: 1}
	d, err := topic.Subscribe(s, sub, "bank", 0)
	if err != nil || !d.OffsetExpired || d.OldestOffset != 1 || d.EndOffset != 2 {
		t.Fatalf("replay byte expiry changed: %v %v", d, err)
	}
}

func TestProtectedSaturationAndReceiptReplay(t *testing.T) {
	p, err := Parse(`[{"keyspace":"shop","id":"orders","partitions":1,"publishers":["merchant"],"groups":{"billing":["bank"],"audit":["auditor"]},"retention_bytes":256,"retain_until_ack":true}]`)
	if err != nil {
		t.Fatal(err)
	}
	topic := p.Topic("shop", "orders")
	first, second := testEvent(1, 96), testEvent(2, 96)
	partition := topic.Route(first.Publication.Key)
	s, err := topic.OpenPartition(partition, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := topic.Append(s, first, 1, 0); err != nil || n != 0 {
		t.Fatalf("first append: %d, %v", n, err)
	}
	unchanged := proto.CloneOf(s)
	if _, err := topic.Append(s, second, 1, s.Next); err != ErrFull || !proto.Equal(s, unchanged) {
		t.Fatalf("full append changed state: %v", err)
	}
	sub := &cluster.SubscribeRequest{Target: &cluster.ShardTarget{ClusterIncarnation: []byte("live")}, Topic: partition,
		Group: "billing", Consumer: "replica", StartOffset: proto.Uint64(1), MaxEvents: 1, MaxBytes: 256}
	if _, err := topic.Subscribe(s, sub, "bank", 0); err != ErrInvalid || !proto.Equal(s, unchanged) {
		t.Fatalf("initial seek allowed: %v", err)
	}
	sub.StartOffset = proto.Uint64(0)
	pull := func(principal string) *cluster.AckRequest {
		t.Helper()
		d, err := topic.Subscribe(s, sub, principal, 0)
		if err != nil || d.OffsetExpired || len(d.Events) != 1 || !bytes.Equal(d.Events[0].EventId, first.EventId) {
			t.Fatalf("unread delivery lost: %v, %v", d, err)
		}
		return &cluster.AckRequest{Target: sub.Target, Topic: partition, Group: sub.Group, Consumer: sub.Consumer, AckToken: d.AckToken}
	}
	reopen := func(now int64) {
		t.Helper()
		b, err := Encode(s)
		if err != nil {
			t.Fatal(err)
		}
		var expired bool
		s, expired, err = topic.OpenForUpdate(partition, b, now)
		if err != nil || expired {
			t.Fatalf("protected expiry: %t %v", expired, err)
		}
	}
	old := pull("bank")
	reopen(1 << 40)
	sub.Consumer, sub.StartOffset = "replacement", nil
	fresh := pull("bank")
	if _, err := topic.Ack(s, old, "bank"); err != ErrFenced {
		t.Fatalf("stale owner advanced: %v", err)
	}
	if _, err := topic.Ack(s, fresh, "bank"); err != nil || len(s.History) != 1 {
		t.Fatalf("never-polled Group lost its prefix: %v", err)
	}
	sub.Group = "audit"
	audit := pull("auditor")
	for range 2 {
		if _, err := topic.Ack(s, audit, "auditor"); err != nil || len(s.History) != 0 || s.Next != 1 {
			t.Fatalf("failed to reclaim common ACK: %v", err)
		}
	}
	reopen(1 << 41)
	if n, err := topic.Append(s, first, 1, 0); err != nil || n != 0 || len(s.History) != 0 {
		t.Fatalf("reclaimed receipt replay: %d, %v", n, err)
	}
	if n, err := topic.Append(s, second, 1, s.Next); err != nil || n != 1 || len(s.History) != 1 {
		t.Fatalf("no progress after reclaim: %d, %v", n, err)
	}
}

func TestProtectedPartitionImageLimit(t *testing.T) {
	// Exercise the largest policy with a nearly full partition and every
	// assignment active. Include per-event framing and pending receipt bytes.
	groups := make(map[string][]string)
	principal := strings.Repeat("a", 128)
	for i := range 128 {
		groups[fmt.Sprintf("g%063d", i)] = []string{principal}
	}
	topic := Topic{ID: "orders", Keyspace: "shop", Groups: groups, Partitions: 1, RetentionBytes: MaxQueueBytes, RetainUntilAck: true}
	part := topic.Route([]byte("key"))
	s, err := topic.OpenPartition(part, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	for i := range maxDeliveryRanges {
		count, payload := 1, 32
		if i == maxDeliveryRanges-1 {
			count, payload = 3, MaxPayload-1024
		}
		start := s.Next
		for range count {
			if _, err := topic.Append(s, testEvent(s.Next, payload), 1, s.Next); err != nil {
				t.Fatalf("append %d: %v", i, err)
			}
		}
		for group := range groups {
			sub := &cluster.SubscribeRequest{Topic: part, Group: group, Consumer: strings.Repeat("b", 64),
				Target: &cluster.ShardTarget{ClusterIncarnation: make([]byte, 16)}, MaxEvents: 128, MaxBytes: 4 << 20, MaxInFlight: maxDeliveryRanges}
			d, err := topic.Subscribe(s, sub, principal, start)
			if err != nil || len(d.Events) != count || d.OutstandingBytes > MaxQueueBytes || len(FindGroup(s, group).Ranges) != i+1 {
				t.Fatalf("delivery to %s: %v", group, err)
			}
		}
	}
	if _, err := topic.Append(s, testEvent(s.Next, 8192), 1, s.Next); err != ErrFull {
		t.Fatalf("expected saturated partition: %v", err)
	}
	if size := proto.Size(s); size > MaxStateBytes || size < MaxQueueBytes {
		t.Fatalf("partition image size %d", size)
	}
}

// Measure the partition transitions and their encoded image sizes with
// one caught-up Group. This excludes quorum reads, Raft and persistence.
func BenchmarkMessagingRetention(b *testing.B) {
	for _, mode := range []string{"replay", "protected"} {
		b.Run(mode, func(b *testing.B) {
			topic := Topic{ID: "orders", Keyspace: "shop", Groups: map[string][]string{"workers": {"reader"}},
				Partitions: 1, RetentionBytes: 64 << 10, RetentionMillis: 60000}
			if mode == "protected" {
				topic.RetainUntilAck, topic.RetentionMillis = true, 0
			}
			event := testEvent(0, 128)
			part := topic.Route(event.Publication.Key)
			sub := &cluster.SubscribeRequest{Target: &cluster.ShardTarget{ClusterIncarnation: make([]byte, 16)},
				Topic: part, Group: "workers", Consumer: "replica", MaxBytes: 4096, MaxEvents: 1}
			ack := &cluster.AckRequest{Target: sub.Target, Topic: part, Group: sub.Group, Consumer: sub.Consumer}
			var imageBytes uint64
			s, err := topic.OpenPartition(part, nil, 1)
			if err != nil {
				b.Fatal(err)
			}
			save := func() {
				raw, err := Encode(s)
				if err != nil {
					b.Fatal(err)
				}
				imageBytes += uint64(len(raw))
				s, err = topic.OpenPartition(part, raw, 1)
				if err != nil {
					b.Fatal(err)
				}
			}
			cycle := func() {
				binary.BigEndian.PutUint64(event.EventId, s.Next)
				if _, err := topic.Append(s, event, 1, s.Next); err != nil {
					b.Fatal(err)
				}
				save()
				d, err := topic.Subscribe(s, sub, "reader", 0)
				if err != nil || len(d.Events) != 1 || d.Events[0].Offset != s.Next-1 {
					b.Fatalf("delivery: %v", err)
				}
				ack.AckToken = d.AckToken
				save()
				if _, err := topic.Ack(s, ack, "reader"); err != nil {
					b.Fatal(err)
				}
				save()
			}
			for range 320 {
				cycle()
			}
			imageBytes = 0
			b.ReportAllocs()
			for b.Loop() {
				cycle()
			}
			b.ReportMetric(float64(imageBytes)/float64(b.N), "image-B/op")
		})
	}
}

func TestRetentionTransferLimits(t *testing.T) {
	topic := testPolicy(t).Topic("shop", "orders")
	topic.RetentionBytes = 4 << 20
	key := []byte("key")
	for _, events := range [][]*cluster.TopicEvent{{testEvent(1, MaxPayload+1)}, {testEvent(1, MaxPayload), testEvent(2, MaxPayload), testEvent(3, MaxPayload)}} {
		if err := topic.ValidateOffer(topic.Route(key), []*cluster.SourcePrefix{{Key: key, Generation: 1, Events: events}}); err != ErrInvalid {
			t.Fatalf("invalid transfer accepted: %v", err)
		}
	}
}
