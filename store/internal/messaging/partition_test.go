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
		d, err := topic.Subscribe(s, sub, "bank")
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
	if _, err := topic.Append(s, e, true); err != nil {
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
	if _, e := p.Authorize(partition, "audit", "bank"); !errors.Is(e, ErrDenied) {
		t.Fatal("cross-Group access")
	}
	state, err := topic.OpenPartition(partition, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	e := &cluster.TopicEvent{EventId: Digest([]byte("1")), TransactionId: Digest([]byte("id")), Publication: &kv.Publication{Key: key, TopicId: "orders", Payload: []byte("body")}, CommitTs: 2}
	if offset, err := topic.Append(state, e, false); err != nil || offset != 0 {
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
	if offset, err := topic.Append(state, e, false); err != nil || offset != 0 || len(state.History) != 1 {
		t.Fatal("lost receipt after crash")
	}
	altered := proto.CloneOf(e)
	altered.Publication.Payload = []byte("conflict")
	if _, err := topic.Append(state, altered, false); err != ErrInvalid {
		t.Fatal("ID reuse")
	}
	altered.EventId = Digest([]byte("2"))
	if _, err := topic.Append(state, altered, false); err != ErrFenced {
		t.Fatal("receipt released without source progress")
	}
	if offset, err := topic.Append(state, altered, true); err != nil || offset != 1 {
		t.Fatal("successor")
	}
	in := &cluster.SubscribeRequest{Target: &cluster.ShardTarget{ClusterIncarnation: []byte("live")}, Topic: partition, Group: "billing", Consumer: "bank-1", MaxEvents: 1, MaxBytes: 1}
	if _, err := topic.Subscribe(proto.CloneOf(state), in, "bank"); err != ErrFull {
		t.Fatal("byte credit exceeded")
	}
	in.MaxBytes = 1024
	first, err := topic.Subscribe(state, in, "bank")
	if err != nil || len(first.Events) != 1 || first.EndOffset != 2 || first.OutstandingBytes != uint32(proto.Size(first.Events[0])) {
		t.Fatal(err)
	}
	token := first.AckToken
	reopen(3)
	duplicate, err := topic.Subscribe(state, in, "bank")
	if err != nil || !proto.Equal(duplicate, first) {
		t.Fatal("redelivery changed")
	}
	ack := &cluster.AckRequest{Target: proto.CloneOf(in.Target), Topic: partition, Group: "billing", Consumer: "bank-1", AckToken: token}
	in.Consumer = "bank-2"
	if _, err := topic.Subscribe(state, in, "backup"); err != ErrFenced {
		t.Fatal("unexpired owner replaced")
	}
	reopen(30003)
	again, err := topic.Subscribe(state, in, "backup")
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
	expired, err := topic.Subscribe(state, in, "backup")
	if err != nil || !expired.OffsetExpired || expired.OldestOffset != 2 || expired.NextOffset != 1 {
		t.Fatalf("cursor skipped: %v %v", expired, err)
	}
	if offset, err := topic.Append(state, altered, false); err != nil || offset != 1 || len(state.History) != 0 {
		t.Fatal("receipt expired with consumer history")
	}
}
