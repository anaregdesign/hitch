package messaging

import (
	"bytes"
	"fmt"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func TestProtectedGroupsSet(t *testing.T) {
	const raw = `[{"keyspace":"shop","id":"orders","partitions":1,"publishers":["merchant"],"groups":{"billing":["bank"],"audit":["auditor"]},"retention_bytes":512,"protected_groups":%s,%s}]`
	const ttl = `"retention_millis":50`
	for _, names := range []string{`["unknown"]`, `["billing","billing"]`} {
		if _, err := Parse(fmt.Sprintf(raw, names, ttl)); err == nil {
			t.Errorf("accepted invalid protected Groups %s", names)
		}
	}
	if _, err := Parse(fmt.Sprintf(raw, `["billing"]`, `"retain_until_ack":true`)); err == nil {
		t.Fatal("accepted conflicting retention policies")
	}
	parse := func(names string) []byte {
		t.Helper()
		p, err := Parse(fmt.Sprintf(raw, names, ttl))
		if err != nil {
			t.Fatal(err)
		}
		return p.Fingerprint()
	}
	want := parse(`["billing","audit"]`)
	if !bytes.Equal(want, parse(`["audit","billing"]`)) || bytes.Equal(want, parse(`["billing"]`)) {
		t.Fatal("policy identity does not bind the canonical protected set")
	}
}

func TestMixedRetentionAndReplayVisibility(t *testing.T) {
	p, err := Parse(`[{"keyspace":"shop","id":"orders","partitions":1,"publishers":["merchant"],"groups":{"billing":["bank"],"audit":["auditor"]},"protected_groups":["billing"],"retention_bytes":480,"retention_millis":50}]`)
	if err != nil {
		t.Fatal(err)
	}
	topic := p.Topic("shop", "orders")
	part := topic.Route([]byte("key"))
	s, err := topic.OpenPartition(part, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	events := []*cluster.TopicEvent{testEvent(0, 96), testEvent(1, 96), testEvent(2, 96)}
	if _, n, err := topic.AppendBatch(s, events, 1, 0); err != nil || n != 2 {
		t.Fatalf("initial prefix %d: %v", n, err)
	}
	target := &cluster.ShardTarget{ClusterIncarnation: []byte("live")}
	sub := &cluster.SubscribeRequest{Target: target, Topic: part, Group: "audit", Consumer: "viewer", MaxBytes: 512, MaxEvents: 1}
	first, err := topic.Subscribe(s, sub, "auditor", 0)
	if err != nil || len(first.Events) != 1 || first.Events[0].Offset != 0 {
		t.Fatalf("replay open: %v %v", first, err)
	}
	// Expiry must stop at the missing protected Group, even when other
	// online Groups have made the slot count match the bootstrap count.
	s.Groups = append(s.Groups, &cluster.GroupPosition{Group: "extra", Next: 2,
		Control: &cluster.GroupControl{Policy: &cluster.SubscriptionPolicy{Principals: []string{"other"}}}})
	raw, err := Encode(s)
	if err != nil {
		t.Fatal(err)
	}
	s, expired, err := topic.OpenForUpdate(part, raw, 51)
	if err != nil || expired || len(s.History) != 2 || topic.ProtectedFloor(s) != 0 {
		t.Fatalf("unopened protected Group lost data: %v %v", expired, err)
	}
	before := proto.CloneOf(s)
	if _, err := topic.Append(s, events[2], 1, s.Next); err != ErrFull || !proto.Equal(s, before) {
		t.Fatalf("append crossed a protected pin: %v", err)
	}
	replay, err := topic.Subscribe(s, sub, "auditor", 0)
	if err != nil || !replay.OffsetExpired || replay.OldestOffset != 2 || replay.NextOffset != 0 {
		t.Fatalf("pinned records became visible to expired replay: %v %v", replay, err)
	}
	ack := &cluster.AckRequest{Target: target, Topic: part, Group: "audit", Consumer: sub.Consumer, AckToken: first.AckToken}
	if _, err := topic.Ack(s, ack, "auditor"); err != ErrExpired || !proto.Equal(s, before) {
		t.Fatalf("expired ACK changed progress: %v", err)
	}
	sub.Group = "billing"
	sub.StartOffset = proto.Uint64(1)
	if _, err := topic.Subscribe(s, sub, "bank", 0); err != ErrInvalid {
		t.Fatalf("skipped a protected bootstrap prefix: %v", err)
	}
	sub.StartOffset = nil
	delivery, err := topic.Subscribe(s, sub, "bank", 0)
	if err != nil || len(delivery.Events) != 1 || delivery.Events[0].Offset != 0 {
		t.Fatalf("protected delivery: %v %v", delivery, err)
	}
	ack.Group, ack.AckToken = "billing", delivery.AckToken
	if _, err := topic.Ack(s, ack, "bank"); err != nil || len(s.History) != 1 || s.History[0].Offset != 1 {
		t.Fatalf("reclaim on protected ACK: %v", err)
	}
	if _, err := topic.Append(s, events[2], 1, s.Next); err != nil {
		t.Fatal(err)
	}
	sub.Group = "extra"
	for range 2 {
		d, err := topic.Subscribe(s, sub, "other", 0)
		if err != nil || d.OldestOffset != 2 || len(d.Events) != 1 || d.Events[0].Offset != 2 {
			t.Fatalf("logical and physical starts confused: %v %v", d, err)
		}
	}
	limit := &cluster.SubscriptionPolicy{ReplayBytes: uint32(proto.Size(s.History[1]))}
	if topic.ReplayFloor(s, limit) != 2 {
		t.Fatal("replay byte equality should fit the newest event")
	}
	limit.ReplayBytes--
	if topic.ReplayFloor(s, limit) != 3 {
		t.Fatal("undersized replay budget exposed the newest event")
	}
	s.NowMillis++
	if topic.ReplayFloor(s, &cluster.SubscriptionPolicy{ReplayMillis: 1}) != 3 || topic.ReplayFloor(s, nil) != 2 {
		t.Fatal("per-Group replay duration affected the Topic limit")
	}
}

func TestReplayWatchNarrowLimits(t *testing.T) {
	topic := testPolicy(t).Topic("shop", "orders")
	s := &cluster.TopicPartitionState{NowMillis: 100, Next: 9, History: []*cluster.TopicEvent{
		{Offset: 7, AcceptedUnixMillis: 50}, {Offset: 8, AcceptedUnixMillis: 90},
	}}
	policy := &cluster.SubscriptionPolicy{ReplayMillis: 25}
	g := &cluster.GroupPosition{Group: "billing", Next: 8, Control: &cluster.GroupControl{Policy: policy}}
	check := func(now int64, tail uint64, want bool) {
		t.Helper()
		if got := topic.WatchReplay(s, g).NeedsCheck(now, tail); got != want {
			t.Fatalf("cursor %d policy %v now %d tail %d rechecked=%t", g.Next, policy, now, tail, got)
		}
	}
	check(114, 10, false)
	check(115, 9, true)
	policy.ReplayBytes = uint32(topic.RetentionBytes)
	check(100, 10, false)
	policy.ReplayBytes--
	check(100, 9, false)
	check(100, 10, true)
	g.Next = 9
	check(115, 10, false) // idle stream already watches appends
	g.Next = 8
	g.Control.Policy = &cluster.SubscriptionPolicy{Protected: true}
	check(100000, 10, false)
}

func TestQuarantinePinAndFinalGroupRetirement(t *testing.T) {
	topic := testPolicy(t).Topic("shop", "orders")
	topic.RetainUntilAck, topic.RetentionMillis = true, 0
	state, err := topic.OpenPartition(topic.Route([]byte("key")), nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := topic.AppendBatch(state, []*cluster.TopicEvent{testEvent(0, 32), testEvent(1, 32)}, 1, 0); err != nil {
		t.Fatal(err)
	}
	deleted := &cluster.GroupPosition{Group: "billing", Control: &cluster.GroupControl{Deleted: true}}
	active := &cluster.GroupPosition{Group: "audit", Next: 2, DeadLetter: &cluster.DeadLetter{Offset: 1}}
	state.Groups = []*cluster.GroupPosition{deleted, active}
	topic.Trim(state)
	if len(state.History) != 1 || state.History[0].Offset != 1 || topic.PolicyFor(deleted, "billing") != nil {
		t.Fatal("trim overrode a tombstone or dead letter")
	}
	active.DeadLetter = nil
	active.Control = &cluster.GroupControl{Deleted: true}
	topic.Trim(state)
	if len(state.History) != 0 {
		t.Fatal("no reader should still pin the queue")
	}
	for range 2 {
		if off, err := topic.Append(state, testEvent(2, 32), 1, 2); err != nil || off != 2 || state.Next != 3 || len(state.History) != 0 {
			t.Fatalf("receipt-only transfer: %d %v", off, err)
		}
	}
}

func TestFilteredSubscriptionContiguousRanges(t *testing.T) {
	topic := testPolicy(t).Topic("shop", "orders")
	topic.RetainUntilAck, topic.RetentionMillis = true, 0
	delete(topic.Groups, "audit")
	part := topic.Route([]byte("key"))
	s, err := topic.OpenPartition(part, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	selection := &cluster.SubscriptionPolicy{Principals: []string{"bank"}, Protected: true,
		KeyPrefix: []byte("ke"), Kind: cluster.EventKind_EVENT_KIND_PUT}
	g := &cluster.GroupPosition{Group: "billing", Control: &cluster.GroupControl{Generation: 2, Policy: selection}}
	s.Groups = append(s.Groups, g)
	// Prefix miss, two matching CDC puts, CDC delete, matching put,
	// explicit publication. The default wire value for an empty put must
	// still be distinguished from a delete and an explicit publication.
	for i := range 6 {
		e := testEvent(uint64(i), 1)
		if i == 0 {
			e.Publication.Key = []byte("other")
		}
		if i < 5 {
			e.Change = &kv.Mutation{Key: e.Publication.Key, Operation: &kv.Mutation_PutValue{}}
		}
		if i == 3 {
			e.Change.Operation = &kv.Mutation_Delete{Delete: &kv.Delete{}}
		}
		if _, err := topic.Append(s, e, 1, s.Next); err != nil {
			t.Fatal(err)
		}
	}
	for kind, index := range map[cluster.EventKind]int{
		cluster.EventKind_EVENT_KIND_PUBLICATION: 5,
		cluster.EventKind_EVENT_KIND_DELETE:      3,
	} {
		for i, e := range s.History {
			if topic.Matches(&cluster.SubscriptionPolicy{Kind: kind}, e) != (i == index) {
				t.Fatalf("incorrect %v classification for row %d", kind, i)
			}
		}
	}
	sub := &cluster.SubscribeRequest{Target: &cluster.ShardTarget{ClusterIncarnation: []byte("live")}, Topic: part,
		Group: "billing", Consumer: "worker", MaxEvents: 8, MaxBytes: 4096, MaxInFlight: 4}
	if _, err := topic.Subscribe(s, sub, "bank", 0); err != ErrFenced || g.Next != 0 {
		t.Fatalf("generation mismatch advanced the cursor: %v", err)
	}
	sub.Generation = 2
	pull := func(sent, next uint64, count int) *cluster.SubscribeResponse {
		t.Helper()
		d, err := topic.Subscribe(s, sub, "bank", sent)
		if err != nil || d.NextOffset != next || d.OldestOffset != next || len(d.Events) != count {
			t.Fatalf("pull after %d, want next %d and %d events: %v %v", sent, next, count, d, err)
		}
		return d
	}
	ack := func(d *cluster.SubscribeResponse, end uint64) {
		t.Helper()
		r, err := topic.Ack(s, &cluster.AckRequest{Target: sub.Target, Topic: part, Group: sub.Group,
			Consumer: sub.Consumer, AckToken: d.AckToken}, "bank")
		if err != nil || r.NextOffset != end {
			t.Fatalf("ACK past the end of a matching range: %v %v", r, err)
		}
	}
	single := proto.CloneOf(s)
	single.Groups[0].Control.Policy.MaxNacks = 3
	if d, err := topic.Subscribe(single, sub, "bank", 0); err != nil || len(d.Events) != 1 || d.Events[0].Offset != 1 {
		t.Fatalf("Nack-enabled range was not one matching record: %v %v", d, err)
	}
	first := pull(0, 1, 2)
	if first.Events[0].Offset != 1 || first.Events[1].Offset != 2 || !proto.Equal(first, pull(0, 1, 2)) {
		t.Fatal("reconnect changed filtered delivery")
	}
	pull(3, 1, 0) // No credit shortage. The excluded delete still blocks.
	ack(first, 3)
	last := pull(3, 4, 1)
	if last.Events[0].Offset != 4 {
		t.Fatal("wrong offset after contiguous skip")
	}
	ack(last, 5)
	pull(5, 6, 0)
	if len(s.History) != 0 {
		t.Fatal("excluded tail remained pinned")
	}
}
