package messaging

import (
	"bytes"
	"math"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

func TestProducerCapacityAndExactVictims(t *testing.T) {
	topic := testPolicy(t).Topic("shop", "orders")
	s, err := topic.OpenPartition(topic.Route([]byte("a")), nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	event := func(k byte) *cluster.TopicEvent {
		e := testEvent(uint64(k), 12)
		e.Publication.Key = []byte{k}
		return e
	}
	for i := range MaxProducers {
		if off, err := topic.Append(s, event(byte(i)), 1, 0); err != nil || off != uint64(i) {
			t.Fatalf("producer %d: %v", i, err)
		}
	}
	if err := ValidateProgress(s); err != nil {
		t.Fatal(err)
	}
	next := event(MaxProducers)
	before := proto.CloneOf(s)
	if _, err := topic.Append(s, next, 1, 0); err != ErrFull || !proto.Equal(before, s) {
		t.Fatalf("capacity failure: %v", err)
	}
	if _, err := PlanReclaim(s, next.Publication.Key, func(*cluster.ProducerProgress) bool { return false }); err != ErrFull {
		t.Fatal("reclaimed without proof")
	}
	if off, err := topic.Append(s, event(0), 1, 0); err != nil || off != 0 || !proto.Equal(before, s) {
		t.Fatalf("replay needs capacity: %v", err)
	}
	if _, err := PlanReclaim(s, []byte{0}, func(*cluster.ProducerProgress) bool { t.Fatal("looked up unrelated owner"); return false }); err != nil {
		t.Fatal(err)
	}
	victims, err := PlanReclaim(s, next.Publication.Key, func(p *cluster.ProducerProgress) bool { return p.Key[0] != 0 })
	if err != nil || len(victims) != 1 || victims[0].Offset != 1 {
		t.Fatalf("victims %v: %v", victims, err)
	}
	raced := proto.CloneOf(s)
	if _, err := topic.Append(raced, event(1), 2, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := Reclaim(raced, next.Publication.Key, victims); err != ErrFenced {
		t.Fatalf("accepted stale victim: %v", err)
	}
	forget, err := Reclaim(s, next.Publication.Key, victims)
	if err != nil || len(forget) != 1 {
		t.Fatal(err)
	}
	if _, err := topic.Append(s, next, 1, 0); err != nil {
		t.Fatal(err)
	}
	s.ReclaimedAt = s.Next
	delta := &cluster.TopicPartitionState{Next: s.Next, ReclaimedAt: s.Next, Producers: s.Producers[len(s.Producers)-1:]}
	for _, bad := range [][][]byte{nil, {{1}, {1}}, {{255}}, {{MaxProducers}}} {
		if ApplyProgress(before, proto.CloneOf(delta), bad) == nil {
			t.Fatalf("accepted bad removal %x", bad)
		}
	}
	noFence := proto.CloneOf(delta)
	noFence.ReclaimedAt = 0
	if ApplyProgress(before, noFence, forget) == nil {
		t.Fatal("ABA fence omitted")
	}
	if err := ApplyProgress(before, delta, forget); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(delta, &cluster.TopicPartitionState{Next: s.Next, ReclaimedAt: s.Next, Producers: s.Producers}) {
		t.Fatal("replica reconstructed different table")
	}
	if _, err := topic.Append(s, event(0), 1, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := topic.Append(s, event(0), 2, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := topic.Append(s, event(0), 1, 0); err != ErrFenced {
		t.Fatalf("prior generation: %v", err)
	}
}

func TestProgressBytesAndSequenceBounds(t *testing.T) {
	s := &cluster.TopicPartitionState{}
	for i := range 6 {
		s.Producers = append(s.Producers, &cluster.ProducerProgress{Key: bytes.Repeat([]byte{byte(i)}, 8000), Generation: math.MaxUint64, First: math.MaxUint64 - 1, Count: 1, Digest: make([]byte, 32), Offset: uint64(i)})
		s.Next++
	}
	if err := ValidateProgress(s); err != nil {
		t.Fatal(err)
	}
	key := make([]byte, 16384)
	victims, err := PlanReclaim(s, key, func(*cluster.ProducerProgress) bool { return true })
	if err != nil || len(victims) != 2 {
		t.Fatalf("got %d victims: %v", len(victims), err)
	}
	if !Past(s.Producers[0], math.MaxUint64, math.MaxUint64) || Past(s.Producers[0], math.MaxUint64, math.MaxUint64-1) {
		t.Fatal("sequence boundary")
	}
	for name, damage := range map[string]func(*cluster.TopicPartitionState){
		"wrap":        func(x *cluster.TopicPartitionState) { x.Producers[0].First++ },
		"offset":      func(x *cluster.TopicPartitionState) { x.Producers[0].Offset++ },
		"duplicate":   func(x *cluster.TopicPartitionState) { x.Producers[1].Key = x.Producers[0].Key },
		"gap at tail": func(x *cluster.TopicPartitionState) { x.Next++ },
		"fence":       func(x *cluster.TopicPartitionState) { x.ReclaimedAt = x.Next + 1 },
		"size":        func(x *cluster.TopicPartitionState) { x.Producers[0].Key = key },
		"generation":  func(x *cluster.TopicPartitionState) { x.Producers[0].Generation = 0 },
		"digest":      func(x *cluster.TopicPartitionState) { x.Producers[0].Digest = nil },
	} {
		x := proto.CloneOf(s)
		damage(x)
		if ValidateProgress(x) == nil {
			t.Fatalf("accepted bad progress: %s", name)
		}
	}
}
