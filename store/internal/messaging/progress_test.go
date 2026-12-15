package messaging

import (
	"bytes"
	"math"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

func progressPartition(t *testing.T) (*Topic, *cluster.TopicPartitionState) {
	t.Helper()
	topic := testPolicy(t).Topic("shop", "orders")
	topic.RetentionBytes = MaxQueueBytes
	s, err := topic.OpenPartition(topic.Route([]byte("a")), nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	return topic, s
}

func laneBatch(key byte, count int) *cluster.SourcePrefix {
	b := &cluster.SourcePrefix{Key: []byte{key}, Generation: 42}
	for i := range count {
		e := testEvent(uint64(key)<<32|uint64(i), 12)
		e.Publication.Key = b.Key
		b.Events = append(b.Events, e)
	}
	return b
}

func transferPrefixes(t *testing.T, topic *Topic, s *cluster.TopicPartitionState, forget []*cluster.LaneRef, batches ...*cluster.SourcePrefix) []*cluster.PrefixReceipt {
	t.Helper()
	receipts, err := topic.Transfer(s, batches, forget)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateProgress(s); err != nil {
		t.Fatalf("invalid progress at %d: %v", s.Next, err)
	}
	if _, err := CheckReceipts(batches, receipts); err != nil {
		t.Fatalf("unusable receipts: %v", err)
	}
	return receipts
}

// Saturate each independent budget exactly. Full progress must not block
// replays, even for a mixed offer whose first key needs fresh capacity.
func TestProducerCapacityAndExactVictims(t *testing.T) {
	for _, tc := range []struct {
		name         string
		lanes, width int
	}{
		{"slots", 16, 1}, {"receipts", 4, 32}, {"bytes", 1, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topic, s := progressPartition(t)
			var first *cluster.SourcePrefix
			for i := range tc.lanes {
				var batches []*cluster.SourcePrefix
				for j := range tc.width {
					k := byte(i*tc.width + j)
					b := laneBatch(k, 1)
					if tc.name == "bytes" {
						// Three 16 KiB keys minus one lane and three receipt headers.
						size := 16384
						if j == 2 {
							size -= 32 + 3*96
						}
						b.Key = bytes.Repeat([]byte{k}, size)
						b.Events[0].Publication.Key = b.Key
					}
					batches = append(batches, b)
				}
				if i == 0 {
					first = batches[0]
				}
				if n := len(transferPrefixes(t, topic, s, nil, batches...)); n != tc.width {
					t.Fatalf("lane %d admitted %d of %d", i, n, tc.width)
				}
			}
			if s.Next != uint64(tc.lanes*tc.width) || len(s.Lanes) != tc.lanes {
				t.Fatal("premature saturation")
			}
			if tc.name == "bytes" {
				over := proto.CloneOf(s)
				p := over.Lanes[0].Prefixes[2]
				p.Key = append(p.Key, 0)
				if ValidateProgress(over) == nil {
					t.Fatal("accepted one extra byte")
				}
			}
			if tc.name == "receipts" {
				over := proto.CloneOf(s)
				p := proto.CloneOf(s.Lanes[0].Prefixes[0])
				p.Key, p.Offset = []byte{255}, s.Next
				over.Lanes = append(over.Lanes, &cluster.ProducerLane{Slot: 4, Sequence: s.Next, Prefixes: []*cluster.PrefixReceipt{p}})
				over.Next++
				if ValidateProgress(over) == nil {
					t.Fatal("accepted a 129th receipt")
				}
			}
			s.NowMillis += topic.RetentionMillis
			topic.Trim(s)
			if len(s.History) != 0 {
				t.Fatal("expected all payloads to expire")
			}
			prior := proto.CloneOf(s)
			fresh := laneBatch(255, 1)
			only := []*cluster.SourcePrefix{fresh}
			if !NeedsSpace(s, only, nil) || NeedsSpace(s, []*cluster.SourcePrefix{fresh, first}, nil) {
				t.Fatal("wrong collection pressure for fresh or mixed offer")
			}
			if _, err := topic.Transfer(s, only, nil); err != ErrFull || !proto.Equal(s, prior) {
				t.Fatalf("fresh append at capacity: %v", err)
			}
			out := transferPrefixes(t, topic, s, nil, fresh, first)
			if len(out) != 1 || !proto.Equal(out[0], prior.Lanes[0].Prefixes[0]) || !proto.Equal(prior, s) {
				t.Fatal("mixed retry at capacity lost its original receipt or spent a sequence")
			}
			proofs := make(map[string]*cluster.SourceProof)
			for _, p := range prior.Lanes[0].Prefixes {
				proofs[string(p.Key)] = &cluster.SourceProof{Owned: true}
			}
			refs := Collectible(s, proofs)
			if len(refs) != 1 || NeedsSpace(s, only, refs) {
				t.Fatalf("did not free first lane: %v", refs)
			}
			if _, err := topic.Transfer(s, []*cluster.SourcePrefix{first}, refs); err != ErrFenced || !proto.Equal(s, prior) {
				t.Fatalf("collected a replay: %v", err)
			}
			transferPrefixes(t, topic, s, refs, fresh)
			last := s.Lanes[len(s.Lanes)-1]
			if last.Slot != prior.Lanes[0].Slot || last.Sequence != prior.Next || s.Next != prior.Next+1 || s.ReclaimedAt != uint64(tc.width) {
				t.Fatalf("slot reuse: slot=%d seq=%d next=%d watermark=%d", last.Slot, last.Sequence, s.Next, s.ReclaimedAt)
			}
			before := proto.CloneOf(s)
			if _, err := topic.Transfer(s, []*cluster.SourcePrefix{laneBatch(254, 1)}, refs); err != ErrFenced || !proto.Equal(before, s) {
				t.Fatalf("stale slot reference changed the replacement: %v", err)
			}
		})
	}
}

func TestMixedReplayAfterTrimAndPartialAdmission(t *testing.T) {
	topic, s := progressPartition(t)
	a, b := laneBatch('a', 2), laneBatch('b', 1)
	first := transferPrefixes(t, topic, s, nil, a, b)
	if len(first) != 2 || first[0].Offset != 0 || first[0].Count != 2 || first[1].Offset != 2 {
		t.Fatal("bad initial offsets")
	}
	s.NowMillis += topic.RetentionMillis
	topic.Trim(s)
	if len(s.History) != 0 {
		t.Fatal("retained original payloads")
	}
	// Allow C and only two rows of D. Replays in between spend no bytes.
	c, d := laneBatch('c', 1), laneBatch('d', 3)
	topic.RetentionBytes = 0
	for i, e := range []*cluster.TopicEvent{c.Events[0], d.Events[0], d.Events[1]} {
		row := proto.CloneOf(e)
		row.Offset, row.AcceptedUnixMillis = 3+uint64(i), s.NowMillis
		topic.RetentionBytes += proto.Size(row)
	}
	longer := laneBatch('a', 3)
	offer := []*cluster.SourcePrefix{c, b, d, longer}
	out := transferPrefixes(t, topic, s, nil, offer...)
	count, err := CheckReceipts(offer, out)
	if err != nil || count != 6 || len(out) != 4 || s.Next != 6 || len(s.Lanes) != 2 || len(s.History) != 3 {
		t.Fatalf("mixed transfer: %v, %v", out, err)
	}
	lane := s.Lanes[1]
	if lane.Sequence != 3 || len(lane.Prefixes) != 2 || lane.Prefixes[0].Offset != 3 || lane.Prefixes[1].Offset != 4 ||
		lane.Prefixes[1].Count != 2 || !bytes.Equal(s.History[2].EventId, d.Events[1].EventId) {
		t.Fatalf("fresh interval includes replays or an unconfirmed suffix: %v", lane)
	}
	prior := proto.CloneOf(s)
	replay := transferPrefixes(t, topic, s, nil, longer, d, b)
	if len(replay) != 3 || !proto.Equal(replay[0], first[0]) || !proto.Equal(replay[1], lane.Prefixes[1]) ||
		!proto.Equal(replay[2], first[1]) || !proto.Equal(s, prior) {
		t.Fatal("regrouping changed accepted prefixes")
	}
	for _, tc := range []struct {
		name  string
		alter func(*cluster.SourcePrefix)
		want  error
	}{
		{"shorter", func(x *cluster.SourcePrefix) { x.Events = x.Events[:1] }, ErrInvalid},
		{"changed suffix", func(x *cluster.SourcePrefix) { x.Events[1].Publication.Payload[0]++ }, ErrInvalid},
		{"overlap", func(x *cluster.SourcePrefix) { x.First++ }, ErrFenced},
		{"old generation", func(x *cluster.SourcePrefix) { x.Generation-- }, ErrFenced},
	} {
		bad := proto.CloneOf(longer)
		tc.alter(bad)
		if _, err := topic.Transfer(s, []*cluster.SourcePrefix{laneBatch('e', 1), bad}, nil); err != tc.want || !proto.Equal(s, prior) {
			t.Fatalf("%s: %v", tc.name, err)
		}
	}
}

// An older group containing A can remain pinned by B even after A moves
// on. Removing a newer A interval must still invalidate any proof for it.
func TestCollectionGapsAndDelayedProofs(t *testing.T) {
	topic, s := progressPartition(t)
	a, b := laneBatch('a', 2), laneBatch('b', 1)
	transferPrefixes(t, topic, s, nil, a, b)
	sampled := proto.CloneOf(s)
	nextA := laneBatch('a', 3)
	nextA.First, nextA.Events = 2, nextA.Events[2:]
	transferPrefixes(t, topic, s, nil, nextA)
	if !Recheck(sampled, s, []*cluster.SourcePrefix{nextA}) {
		t.Fatal("concurrent append should be replayable")
	}
	accepted := proto.CloneOf(s)
	replayed := transferPrefixes(t, topic, s, nil, nextA)
	if len(replayed) != 1 || replayed[0].Offset != 3 || !proto.Equal(accepted, s) {
		t.Fatal("concurrent retry appended twice")
	}
	transferPrefixes(t, topic, s, nil, laneBatch('c', 1))
	d := laneBatch('d', 2)
	transferPrefixes(t, topic, s, nil, d)
	// Missing, foreign, malformed-empty, and still-live positions must
	// never be interpreted as evidence that B retired.
	proofs := map[string]*cluster.SourceProof{"a": {Owned: true, Generation: a.Generation, First: 3}, "d": {Owned: true, Generation: d.Generation + 1}}
	for _, bad := range []*cluster.SourceProof{nil, {}, {Generation: b.Generation + 1}, {Owned: true, First: 1}, {Owned: true, Generation: b.Generation}} {
		proofs["b"] = bad
		refs := Collectible(s, proofs)
		if len(refs) != 2 || refs[0].Sequence != 3 || refs[1].Sequence != 5 {
			t.Fatalf("bad proof %v authorized collection: %v", bad, refs)
		}
	}
	refs := Collectible(s, proofs)
	prior := proto.CloneOf(s)
	transferPrefixes(t, topic, s, refs, laneBatch('e', 1))
	if s.Next != 8 || s.ReclaimedAt != 7 || len(s.Lanes) != 3 || s.Lanes[0].Sequence != 0 || s.Lanes[1].Sequence != 4 || s.Lanes[2].Sequence != 7 {
		t.Fatalf("wrong interior gaps: %v", s.Lanes)
	}
	if Recheck(sampled, s, []*cluster.SourcePrefix{nextA}) || Recheck(prior, s, []*cluster.SourcePrefix{nextA}) ||
		Recheck(s, prior, []*cluster.SourcePrefix{a}) || !Recheck(prior, s, []*cluster.SourcePrefix{a, b}) {
		t.Fatal("lost a delayed proof fence or blocked an unrelated proof")
	}
	altered := proto.CloneOf(s)
	altered.Lanes[0].Prefixes[0].Digest[0]++
	if Recheck(prior, altered, []*cluster.SourcePrefix{a}) {
		t.Fatal("sampled evidence changed in place")
	}

	delta := &cluster.TopicPartitionState{Next: s.Next, ReclaimedAt: s.ReclaimedAt, Lanes: s.Lanes[2:]}
	for _, bad := range [][]*cluster.LaneRef{nil, {nil}, {refs[0]}, {refs[1], refs[0]}, {refs[0], refs[0]}, {{Slot: refs[0].Slot, Sequence: 7}, refs[1]}} {
		if ApplyProgress(prior, proto.CloneOf(delta), bad) == nil {
			t.Fatalf("accepted invalid removals %v", bad)
		}
	}
	for name, damage := range map[string]func(*cluster.TopicPartitionState){
		"tail regressed": func(x *cluster.TopicPartitionState) { x.Next = 1 },
		"missing fence":  func(x *cluster.TopicPartitionState) { x.ReclaimedAt = 0 },
		"sequence":       func(x *cluster.TopicPartitionState) { x.Lanes[0].Sequence-- },
		"overwrite":      func(x *cluster.TopicPartitionState) { x.Lanes[0].Slot = 0 },
		"missing lane":   func(x *cluster.TopicPartitionState) { x.Lanes[0] = nil },
		"missing prefix": func(x *cluster.TopicPartitionState) { x.Lanes[0].Prefixes[0] = nil },
		"duplicate append of removed A": func(x *cluster.TopicPartitionState) {
			p := x.Lanes[0].Prefixes[0]
			p.Key, p.First = nextA.Key, nextA.First
		},
	} {
		damaged := proto.CloneOf(delta)
		damage(damaged)
		if ApplyProgress(prior, damaged, refs) == nil {
			t.Fatalf("accepted invalid delta: %s", name)
		}
	}
	if err := ApplyProgress(prior, delta, refs); err != nil || !proto.Equal(delta, &cluster.TopicPartitionState{Next: s.Next, ReclaimedAt: 7, Lanes: s.Lanes}) {
		t.Fatalf("different replica progress: %v", err)
	}
	ack := &cluster.TopicPartitionState{Next: s.Next, ReclaimedAt: s.ReclaimedAt}
	if ApplyProgress(s, proto.CloneOf(ack), refs) == nil || ApplyProgress(s, proto.CloneOf(delta), nil) == nil {
		t.Fatal("ACK rewrote progress")
	}
	if err := ApplyProgress(s, ack, nil); err != nil || !proto.Equal(ack, delta) {
		t.Fatalf("ACK lost lane table: %v", err)
	}
	proofs["b"] = &cluster.SourceProof{Owned: true}
	older := Collectible(s, proofs)
	if len(older) != 1 || older[0].Sequence != 0 {
		t.Fatal("retirement did not release the older batch")
	}
	transferPrefixes(t, topic, s, older, laneBatch('f', 1))
	if s.ReclaimedAt != 7 {
		t.Fatalf("collecting an older lane moved the watermark to %d", s.ReclaimedAt)
	}
}

func TestProgressBytesAndSequenceBounds(t *testing.T) {
	topic, s := progressPartition(t)
	a, b := laneBatch('a', 1), laneBatch('b', 1)
	a.Generation, a.First = math.MaxUint64, math.MaxUint64-1
	transferPrefixes(t, topic, s, nil, a, b)
	p := s.Lanes[0].Prefixes[0]
	if !Past(p, math.MaxUint64, math.MaxUint64) || Past(p, math.MaxUint64, math.MaxUint64-1) || Past(p, 0, math.MaxUint64) {
		t.Fatal("sequence comparison wrapped")
	}
	for name, damage := range map[string]func(*cluster.TopicPartitionState){
		"wrap":   func(x *cluster.TopicPartitionState) { x.Lanes[0].Prefixes[0].First++ },
		"offset": func(x *cluster.TopicPartitionState) { x.Lanes[0].Prefixes[1].Offset++ },
		"duplicate even with newer generation": func(x *cluster.TopicPartitionState) {
			first := x.Lanes[0].Prefixes[0]
			first.Key, first.Generation, first.First = b.Key, b.Generation-1, 0
		},
		"gap at tail":         func(x *cluster.TopicPartitionState) { x.Next++ },
		"fence without a gap": func(x *cluster.TopicPartitionState) { x.ReclaimedAt = 1 },
		"generation":          func(x *cluster.TopicPartitionState) { x.Lanes[0].Prefixes[0].Generation = 0 },
		"digest":              func(x *cluster.TopicPartitionState) { x.Lanes[0].Prefixes[0].Digest = nil },
		"slot":                func(x *cluster.TopicPartitionState) { x.Lanes[0].Slot = MaxLanes },
		"empty lane":          func(x *cluster.TopicPartitionState) { x.Lanes[0].Prefixes = nil },
		"empty prefix":        func(x *cluster.TopicPartitionState) { x.Lanes[0].Prefixes[0].Count = 0 },
		"too many events": func(x *cluster.TopicPartitionState) {
			x.Lanes[0].Prefixes[1].Count = MaxTransferEvents
			x.Next = MaxTransferEvents + 1
		},
	} {
		x := proto.CloneOf(s)
		damage(x)
		if ValidateProgress(x) == nil {
			t.Fatalf("accepted corrupt progress: %s", name)
		}
	}
	// Model a trimmed partition just below exhaustion. One row fits,
	// then all future fresh appends fail without wrapping the tail.
	s.Next, s.ReclaimedAt, s.History = math.MaxUint64-1, math.MaxUint64-3, nil
	s.Lanes[0].Sequence = s.ReclaimedAt
	p.Offset, s.Lanes[0].Prefixes[1].Offset = s.ReclaimedAt, s.ReclaimedAt+1
	if err := ValidateProgress(s); err != nil {
		t.Fatal(err)
	}
	c := laneBatch('c', 2)
	out := transferPrefixes(t, topic, s, nil, c)
	if len(out) != 1 || out[0].Count != 1 || out[0].Offset != math.MaxUint64-1 || s.Next != math.MaxUint64 {
		t.Fatal("tail overflow")
	}
	prior := proto.CloneOf(s)
	if _, err := topic.Transfer(s, []*cluster.SourcePrefix{laneBatch('d', 1)}, nil); err != ErrFull || !proto.Equal(prior, s) {
		t.Fatalf("append at exhausted tail: %v", err)
	}
	if replay := transferPrefixes(t, topic, s, nil, c); len(replay) != 1 || !proto.Equal(out[0], replay[0]) || !proto.Equal(prior, s) {
		t.Fatal("replay at exhausted tail failed")
	}
}

func TestRelayOfferAndReceiptIntegrity(t *testing.T) {
	topic, s := progressPartition(t)
	a, b := laneBatch('a', 1), laneBatch('b', 2)
	offer := []*cluster.SourcePrefix{a, b}
	unchanged := proto.CloneOf(s)
	for name, damage := range map[string]func(*cluster.SourcePrefix){
		"zero generation": func(x *cluster.SourcePrefix) { x.Generation = 0 },
		"first overflow":  func(x *cluster.SourcePrefix) { x.First = math.MaxUint64 - 1 },
		"empty":           func(x *cluster.SourcePrefix) { x.Events = nil },
		"nil event":       func(x *cluster.SourcePrefix) { x.Events[1] = nil },
		"mixed keys":      func(x *cluster.SourcePrefix) { x.Events[1].Publication.Key = a.Key },
		"topic":           func(x *cluster.SourcePrefix) { x.Events[1].Publication.TopicId = "unrelated" },
		"assigned offset": func(x *cluster.SourcePrefix) { x.Events[0].Offset = 1 },
		"size":            func(x *cluster.SourcePrefix) { x.Events[0].Publication.Payload = make([]byte, MaxQueueBytes) },
	} {
		x := proto.CloneOf(b)
		damage(x)
		if _, err := topic.Transfer(s, []*cluster.SourcePrefix{a, x}, nil); err != ErrInvalid || !proto.Equal(s, unchanged) {
			t.Fatalf("invalid offer %s: %v", name, err)
		}
	}
	var many []*cluster.SourcePrefix
	for i := range MaxTransferKeys + 1 {
		many = append(many, laneBatch(byte(i), 1))
	}
	for _, bad := range [][]*cluster.SourcePrefix{nil, {nil}, {a, a}, many, {a, laneBatch('b', MaxTransferEvents)}} {
		if err := topic.ValidateOffer(s.Topic, bad); err != ErrInvalid {
			t.Fatalf("accepted malformed batch of %d keys", len(bad))
		}
	}
	out := transferPrefixes(t, topic, s, nil, offer...)
	if len(out) != 2 {
		t.Fatal("incomplete valid transfer")
	}
	if n, err := CheckReceipts(offer, out[1:]); err != nil || n != 2 {
		t.Fatalf("subset: %d %v", n, err)
	}
	for _, bad := range [][]*cluster.PrefixReceipt{nil, {nil}, {out[0], out[0]}, {out[0], out[1], out[1]}} {
		if n, err := CheckReceipts(offer, bad); err != ErrInvalid || n != 0 {
			t.Fatalf("retired %d events from malformed reply: %v", n, err)
		}
	}
	for name, damage := range map[string]func(*cluster.PrefixReceipt){
		"key":                             func(p *cluster.PrefixReceipt) { p.Key = []byte("other") },
		"generation":                      func(p *cluster.PrefixReceipt) { p.Generation++ },
		"first":                           func(p *cluster.PrefixReceipt) { p.First++ },
		"empty":                           func(p *cluster.PrefixReceipt) { p.Count = 0 },
		"too long":                        func(p *cluster.PrefixReceipt) { p.Count++ },
		"wrong digest for shorter prefix": func(p *cluster.PrefixReceipt) { p.Count-- },
		"digest":                          func(p *cluster.PrefixReceipt) { p.Digest[0]++ },
		"offset wrap":                     func(p *cluster.PrefixReceipt) { p.Offset = math.MaxUint64 - 1 },
	} {
		p := proto.CloneOf(out[1])
		damage(p)
		if n, err := CheckReceipts(offer, []*cluster.PrefixReceipt{out[0], p}); err != ErrInvalid || n != 0 {
			t.Fatalf("%s allowed partial retirement of %d events: %v", name, n, err)
		}
	}
}
