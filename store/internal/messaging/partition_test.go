package messaging

import (
	"bytes"
	"errors"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func testPolicy(t *testing.T) *Policy {
	t.Helper()
	p, err := Parse(`[{"keyspace":"shop","id":"orders","partitions":1,"publishers":["merchant"],"groups":{"billing":["bank","backup"],"audit":["audit"]},"retention_bytes":16384,"retention_millis":60000,"cdc":{"start":"YQ==","end":"Yw=="}}]`)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestStaggeredAckDeadlines(t *testing.T) {
	topic, s := progressPartition(t)
	sub := &cluster.SubscribeRequest{Target: &cluster.ShardTarget{ClusterIncarnation: []byte("inc")}, Topic: s.Topic,
		Group: "billing", Consumer: "one", MaxEvents: 2, MaxBytes: 4096, MaxInFlight: 2}
	deliver := func(k byte, now int64, sent uint64) []byte {
		t.Helper()
		s.NowMillis = now
		transferPrefixes(t, topic, s, nil, laneBatch(k, 1))
		out, err := topic.Subscribe(s, sub, "bank", sent)
		if err != nil || len(out.Events) != 1 {
			t.Fatalf("deliver %d: %v %v", k, out, err)
		}
		return out.AckToken
	}
	first := deliver('a', 1, 0)
	second := deliver('b', 10001, 1)
	g := FindGroup(s, sub.Group)
	if g.LeaseUntilMillis != 30001 {
		t.Fatal("a later range extended the oldest deadline")
	}
	s.NowMillis = 20001
	req := &cluster.AckRequest{Target: sub.Target, Topic: s.Topic, Group: sub.Group, Consumer: sub.Consumer, AckToken: first}
	partial := proto.CloneOf(s)
	if out, err := topic.Ack(partial, req, "bank"); err != nil || out.NextOffset != 1 || FindGroup(partial, sub.Group).LeaseUntilMillis != 40001 {
		t.Fatalf("partial ACK failed to adopt the next deadline: %v %v", out, err)
	}
	req.AdditionalTokens = [][]byte{second}
	if out, err := topic.Ack(s, req, "bank"); err != nil || out.NextOffset != 2 || len(g.Ranges) != 0 || g.LeaseUntilMillis != 30001 {
		t.Fatalf("draining the window changed the lease: %v %v", out, err)
	}
	renewed := proto.CloneOf(s)
	for _, now := range []int64{30000, 30001, 30002} {
		s.NowMillis = now
		out, err := topic.Ack(s, req, "bank")
		if now < 30001 {
			if err != nil || out.NextOffset != 2 {
				t.Fatalf("retry before expiry: %v %v", out, err)
			}
		} else if err != ErrFenced {
			t.Fatalf("retry at %d escaped expiry: %v %v", now, out, err)
		}
	}
	// Only an intervening idle renewal can keep this assignment live.
	if _, err := topic.Subscribe(renewed, sub, "bank", 2); err != nil {
		t.Fatal(err)
	}
	renewed.NowMillis = 30001
	if out, err := topic.Ack(renewed, req, "bank"); err != nil || out.NextOffset != 2 {
		t.Fatalf("retry after idle renewal: %v %v", out, err)
	}
}

func TestStreamIdleRenewalAndFixedOutstandingDeadline(t *testing.T) {
	topic := testPolicy(t).Topic("shop", "orders")
	e := testEvent(1, 16)
	part := topic.Route(e.Publication.Key)
	s, err := topic.OpenPartition(part, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	sub := &cluster.SubscribeRequest{Topic: part, Target: &cluster.ShardTarget{ClusterIncarnation: []byte("current")},
		Group: "billing", Consumer: "first", MaxEvents: 1, MaxBytes: 256}
	poll := func() *cluster.SubscribeResponse {
		t.Helper()
		d, err := topic.Subscribe(s, sub, "bank", 0)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	if d := poll(); len(d.AckToken) > 0 || len(d.Events) > 0 {
		t.Fatal("empty readiness consumed a delivery")
	}
	g := FindGroup(s, sub.Group)
	s.NowMillis += AssignmentMillis / 2
	if d := poll(); g.LeaseUntilMillis != s.NowMillis+AssignmentMillis || len(d.Events) > 0 {
		t.Fatal("idle assignment did not renew")
	}
	s.NowMillis += 123
	if _, err := topic.Append(s, e, 1, s.Next); err != nil {
		t.Fatal(err)
	}
	first := poll()
	deadline := s.NowMillis + AssignmentMillis
	s.NowMillis = deadline - 1
	if again := poll(); !proto.Equal(first, again) || g.LeaseUntilMillis != deadline {
		t.Fatal("reconnect altered range or extended an outstanding deadline")
	}
	s.NowMillis = deadline
	sub.Consumer = "next"
	next := poll()
	if len(next.Events) != 1 || next.NextOffset != 0 || bytes.Equal(next.AckToken, first.AckToken) {
		t.Fatal("expired assignment was not replaced from the durable ACK")
	}
}

func TestAdmissionAndCDCProjection(t *testing.T) {
	p := testPolicy(t)
	tx := &cluster.TxnRef{Keyspace: "shop", CoordinatorId: "merchant", PrimaryKey: []byte("a"), StartTs: 1, ClusterIncarnation: []byte("A")}
	mu := &kv.Mutation{Key: []byte("b"), Operation: &kv.Mutation_PutValue{PutValue: []byte("private")}}
	pub := &kv.Publication{TopicId: "orders", Key: mu.Key, Payload: []byte("event")}
	mutations, pubs := []*kv.Mutation{mu}, []*kv.Publication{pub}
	if err := p.Validate(tx, mutations, pubs, false); err != nil {
		t.Fatal(err)
	}
	tx.CoordinatorId = "stranger"
	if err := p.Validate(tx, mutations, pubs, false); !errors.Is(err, ErrDenied) {
		t.Fatalf("authorization: %v", err)
	}
	tx.CoordinatorId = "merchant"
	es, err := p.Project(tx, mu, pubs, false, 3, 100)
	if err != nil || len(es) != 2 || es[1].Change == nil || es[0].Change != nil || bytes.Equal(es[0].EventId, es[1].EventId) {
		t.Fatalf("projection %v: %v", es, err)
	}
	mu.Key = []byte("c")
	if err := p.Validate(tx, mutations, pubs, false); err != ErrInvalid {
		t.Fatalf("unbound publication: %v", err)
	}
	if got, err := p.Project(tx, mu, nil, false, 4, 100); err != nil || len(got) != 0 {
		t.Fatalf("upper bound: %v %v", got, err)
	}
	mu.Operation = &kv.Mutation_Delete{Delete: &kv.Delete{}}
	mu.Key = []byte("a")
	if got, err := p.Project(tx, mu, nil, false, 4, 100); err != nil || len(got) != 0 {
		t.Fatalf("missing delete: %v %v", got, err)
	}
	pub.Payload = make([]byte, MaxPayload+1)
	if err := p.Validate(tx, mutations, pubs, false); err != ErrFull {
		t.Fatalf("oversize payload: %v", err)
	}
}

func TestRelayCrashRedeliveryAndExpiry(t *testing.T) {
	p := testPolicy(t)
	topic := p.Topic("shop", "orders")
	key := []byte("b")
	partition := topic.Route(key)
	state, err := topic.OpenPartition(partition, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, e := topic.Access(state, "audit", "bank", "reader"); !errors.Is(e, ErrDenied) {
		t.Fatal("cross-Group access")
	}
	e := &cluster.TopicEvent{EventId: Digest([]byte("1")), TransactionId: Digest([]byte("id")), Publication: &kv.Publication{Key: key, TopicId: "orders", Payload: []byte("body")}, CommitTs: 2}
	if offset, err := topic.Append(state, e, 1, 0); err != nil || offset != 0 {
		t.Fatalf("append: %d %v", offset, err)
	}
	reopen := func(ms int64) {
		raw, err := Encode(state)
		if err != nil {
			t.Fatal(err)
		}
		state, err = topic.OpenPartition(partition, raw, ms)
		if err != nil {
			t.Fatal(err)
		}
	}
	reopen(2)
	if offset, err := topic.Append(state, e, 1, 0); err != nil || offset != 0 || len(state.History) != 1 {
		t.Fatal("lost receipt after crash")
	}
	altered := proto.CloneOf(e)
	altered.Publication.Payload = []byte("conflict")
	if _, err := topic.Append(state, altered, 1, 0); err != ErrInvalid {
		t.Fatal("ID reuse")
	}
	altered.EventId = Digest([]byte("2"))
	if _, err := topic.Append(state, altered, 1, 0); err != ErrInvalid {
		t.Fatal("receipt released without source progress")
	}
	if offset, err := topic.Append(state, altered, 1, state.Next); err != nil || offset != 1 {
		t.Fatal("successor")
	}
	in := &cluster.SubscribeRequest{Target: &cluster.ShardTarget{ClusterIncarnation: []byte("live")}, Topic: partition, Group: "billing", Consumer: "bank-1", MaxEvents: 1, MaxBytes: 1}
	if _, err := topic.Subscribe(proto.CloneOf(state), in, "bank", 0); err != ErrFull {
		t.Fatal("byte credit exceeded")
	}
	in.MaxBytes = 1024
	first, err := topic.Subscribe(state, in, "bank", 0)
	if err != nil || len(first.Events) != 1 || first.EndOffset != 2 || first.OutstandingBytes != uint32(proto.Size(first.Events[0])) {
		t.Fatal(err)
	}
	token := first.AckToken
	reopen(3)
	duplicate, err := topic.Subscribe(state, in, "bank", 0)
	if err != nil || !proto.Equal(duplicate, first) {
		t.Fatal("redelivery changed")
	}
	ack := &cluster.AckRequest{Target: proto.CloneOf(in.Target), Topic: partition, Group: "billing", Consumer: "bank-1", AckToken: token}
	in.Consumer = "bank-2"
	if _, err := topic.Subscribe(state, in, "backup", 0); err != ErrFenced {
		t.Fatal("unexpired owner replaced")
	}
	reopen(30003)
	again, err := topic.Subscribe(state, in, "backup", 0)
	if err != nil || again.Events[0].Offset != 0 || bytes.Equal(again.AckToken, token) {
		t.Fatal("assignment did not rotate")
	}
	if _, err := topic.Ack(state, ack, "bank"); err != ErrFenced {
		t.Fatal("old owner ACK")
	}
	ack.Consumer, ack.AckToken = "bank-2", again.AckToken
	for range 2 {
		r, err := topic.Ack(state, ack, "backup")
		if err != nil || r.NextOffset != 1 {
			t.Fatal("non-idempotent ACK")
		}
	}
	ack.Target.ClusterIncarnation = []byte("restore")
	if _, err := topic.Ack(state, ack, "backup"); err != ErrFenced {
		t.Fatal("pre-restore ACK")
	}
	reopen(60003)
	expired, err := topic.Subscribe(state, in, "backup", 0)
	if err != nil || !expired.OffsetExpired || expired.OldestOffset != 2 || expired.NextOffset != 1 {
		t.Fatalf("cursor skipped: %v %v", expired, err)
	}
	if offset, err := topic.Append(state, altered, 1, 1); err != nil || offset != 1 || len(state.History) != 0 {
		t.Fatal("receipt expired with consumer history")
	}
}

func TestDeliveryWindowCompletionGapsAndRecovery(t *testing.T) {
	topic := testPolicy(t).Topic("shop", "orders")
	topic.RetainUntilAck = true
	delete(topic.Groups, "audit")
	part := topic.Route([]byte("key"))
	state, err := topic.OpenPartition(part, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	sub := &cluster.SubscribeRequest{
		Target: &cluster.ShardTarget{ClusterIncarnation: []byte("live")}, Topic: part,
		Group: "billing", Consumer: "worker", MaxEvents: 8, MaxBytes: 4096, MaxInFlight: 3,
	}
	deliver := func(sent uint64) *cluster.SubscribeResponse {
		t.Helper()
		d, err := topic.Subscribe(state, sub, "bank", sent)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	reopen := func() {
		t.Helper()
		raw, err := Encode(state)
		if err != nil {
			t.Fatal(err)
		}
		state, err = topic.OpenPartition(part, raw, state.NowMillis+1)
		if err != nil {
			t.Fatal(err)
		}
	}
	ack := func(next uint64, tokens ...[]byte) {
		t.Helper()
		before := proto.CloneOf(state)
		r, err := topic.Ack(state, &cluster.AckRequest{Target: sub.Target, Topic: part, Group: sub.Group,
			Consumer: sub.Consumer, AckToken: tokens[0], AdditionalTokens: tokens[1:]}, "bank")
		if err != nil || r.NextOffset != next || state.Next-uint64(len(state.History)) != next {
			t.Fatalf("expected cursor and protected floor %d: %v %v", next, r, err)
		}
		if before.Next != state.Next || !proto.Equal(before.Lanes[0], state.Lanes[0]) {
			t.Fatal("ACK changed durable handoff")
		}
	}
	reject := func(want error, tokens ...[]byte) {
		t.Helper()
		before := proto.CloneOf(state)
		_, err := topic.Ack(state, &cluster.AckRequest{Target: sub.Target, Topic: part, Group: sub.Group,
			Consumer: sub.Consumer, AckToken: tokens[0], AdditionalTokens: tokens[1:]}, "bank")
		if err != want || !proto.Equal(before, state) {
			t.Fatalf("invalid ACK changed state or returned %v, want %v", err, want)
		}
	}
	var tokens [][]byte
	var total uint32
	for i := range 3 {
		state.NowMillis += 100
		if _, err := topic.Append(state, testEvent(uint64(i), 12), 1, state.Next); err != nil {
			t.Fatal(err)
		}
		d := deliver(uint64(i))
		if len(d.Events) != 1 || d.Events[0].Offset != uint64(i) || d.NextOffset != 0 || len(d.AckToken) != 32 {
			t.Fatalf("delivery %d: %v", i, d)
		}
		tokens = append(tokens, d.AckToken)
		total += d.OutstandingBytes
	}
	if _, err := topic.Append(state, testEvent(3, 12), 1, state.Next); err != nil {
		t.Fatal(err)
	}
	g := FindGroup(state, sub.Group)
	if g.LeaseUntilMillis != 101+AssignmentMillis || g.Ranges[2].DeadlineMillis != 301+AssignmentMillis {
		t.Fatal("a later range changed the first deadline")
	}
	reject(ErrFenced, tokens[0], Digest([]byte("unknown")))
	reject(ErrInvalid, tokens[0], tokens[0])
	reject(ErrInvalid, tokens[0], nil)
	ack(0, tokens[2])
	if d := deliver(3); len(d.Events) != 0 || len(d.AckToken) != 0 {
		t.Fatal("completion behind a gap released a range credit")
	}
	reopen()
	for _, field := range []string{"ranges", "events", "bytes"} {
		narrow := proto.CloneOf(sub)
		switch field {
		case "ranges":
			narrow.MaxInFlight = 2
		case "events":
			narrow.MaxEvents = 2
		case "bytes":
			narrow.MaxBytes = total - 1
		}
		before := proto.CloneOf(state)
		if _, err := topic.Subscribe(state, narrow, "bank", 0); err != ErrFull || !proto.Equal(state, before) {
			t.Fatalf("replayed only part of a window over %s limit: %v", field, err)
		}
	}
	for i := range 2 {
		if d := deliver(uint64(i)); len(d.Events) != 1 || d.Events[0].Offset != uint64(i) || !bytes.Equal(d.AckToken, tokens[i]) {
			t.Fatalf("replay %d: %v", i, d)
		}
	}
	if d := deliver(2); len(d.Events) != 0 {
		t.Fatal("completed suffix replayed")
	}
	ack(1, tokens[2], tokens[0])
	reopen()
	ack(1, tokens[2], tokens[0])
	reject(ErrFenced, tokens[0], tokens[2])
	if FindGroup(state, sub.Group).LeaseUntilMillis != 201+AssignmentMillis {
		t.Fatal("the next unresolved deadline did not take over")
	}
	d := deliver(3)
	if len(d.Events) != 1 || d.Events[0].Offset != 3 || d.NextOffset != 1 {
		t.Fatalf("next range at a gap: %v", d)
	}
	reopen()
	if got := deliver(0); !bytes.Equal(got.AckToken, tokens[1]) {
		t.Fatal("missing uncompleted range 1")
	}
	if got := deliver(2); !bytes.Equal(got.AckToken, d.AckToken) {
		t.Fatal("did not skip completed range 2")
	}
	ack(1, d.AckToken)
	ack(4, tokens[1])
	reopen()
	ack(4, tokens[1])
	if len(state.History) != 0 || len(FindGroup(state, sub.Group).Ranges) != 0 {
		t.Fatal("contiguous completion did not drain window")
	}
}

func TestDeliveryWindowCreditsAndFencing(t *testing.T) {
	topic := testPolicy(t).Topic("shop", "orders")
	part := topic.Route([]byte("key"))
	sub := &cluster.SubscribeRequest{Target: &cluster.ShardTarget{ClusterIncarnation: []byte("live")}, Topic: part,
		Group: "billing", Consumer: "worker", MaxEvents: 128, MaxBytes: 4 << 20, MaxInFlight: 16}
	state, err := topic.OpenPartition(part, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	bad := proto.CloneOf(sub)
	bad.MaxInFlight++
	if _, err := topic.Subscribe(state, bad, "bank", 0); err != ErrInvalid || len(state.Groups) != 0 {
		t.Fatal("accepted oversized window")
	}
	var all [][]byte
	for i := range 17 {
		if _, err := topic.Append(state, testEvent(uint64(i), 48), 1, state.Next); err != nil {
			t.Fatal(err)
		}
		d, err := topic.Subscribe(state, sub, "bank", uint64(i))
		if err != nil {
			t.Fatal(err)
		}
		if i < 16 {
			if len(d.Events) != 1 {
				t.Fatalf("missing range %d", i)
			}
			all = append(all, d.AckToken)
		} else if len(d.Events) > 0 {
			t.Fatal("issued a seventeenth descriptor")
		}
	}
	g := FindGroup(state, sub.Group)
	ack := &cluster.AckRequest{Target: sub.Target, Topic: part, Group: sub.Group, Consumer: sub.Consumer, AckToken: all[1], AdditionalTokens: all[2:]}
	if r, err := topic.Ack(state, ack, "bank"); err != nil || r.NextOffset != 0 {
		t.Fatalf("gapped prefix: %v %v", r, err)
	}
	state.NowMillis = g.LeaseUntilMillis
	if _, err := topic.Ack(state, ack, "bank"); err != ErrFenced {
		t.Fatal("duplicate ACK succeeded after deadline")
	}
	sub.MaxEvents = 2
	d, err := topic.Subscribe(state, sub, "bank", 0)
	if err != nil || len(d.Events) != 2 || d.Events[0].Offset != 0 || bytes.Equal(d.AckToken, all[0]) {
		t.Fatalf("expiry skipped completed gaps: %v %v", d, err)
	}
	if _, err := topic.Ack(state, ack, "bank"); err != ErrFenced {
		t.Fatal("old ACK vector survived reassignment")
	}
	if d, err := topic.Subscribe(state, sub, "bank", 2); err != nil || len(d.Events) != 0 {
		t.Fatal("event credits are not shared")
	}
	sub.MaxEvents = 128
	sub.MaxBytes = d.OutstandingBytes + 1
	if d, err := topic.Subscribe(state, sub, "bank", 2); err != nil || len(d.Events) != 0 {
		t.Fatal("byte credit did not block the next event")
	}
	old := d.AckToken
	sub.Target.ClusterIncarnation = []byte("restore")
	d, err = topic.Subscribe(state, sub, "bank", 0)
	if err != nil || d.NextOffset != 0 || len(d.Events) != 2 || bytes.Equal(d.AckToken, old) {
		t.Fatalf("restore replay: %v %v", d, err)
	}
	ack.AckToken, ack.AdditionalTokens = old, nil
	if _, err := topic.Ack(state, ack, "bank"); err != ErrFenced {
		t.Fatal("pre-restore ACK accepted")
	}
}
