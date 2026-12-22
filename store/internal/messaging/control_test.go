package messaging

import (
	"bytes"
	"math"
	"strconv"
	"strings"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

const (
	createGroup = cluster.ControlAction_CONTROL_ACTION_CREATE
	updateGroup = cluster.ControlAction_CONTROL_ACTION_UPDATE
	seekGroup   = cluster.ControlAction_CONTROL_ACTION_SEEK
	deleteGroup = cluster.ControlAction_CONTROL_ACTION_DELETE
	assignGroup = cluster.ControlAction_CONTROL_ACTION_ASSIGN
	releaseHeld = cluster.ControlAction_CONTROL_ACTION_RELEASE_DEAD_LETTER
)

type controlFixture struct {
	t     *testing.T
	topic *Topic
	s     *cluster.TopicPartitionState
	sub   *cluster.SubscribeRequest
}

func newControlFixture(t *testing.T) *controlFixture {
	t.Helper()
	p, err := Parse(`[{"keyspace":"shop","id":"orders","partitions":1,"publishers":["merchant"],"groups":{"billing":["bank","backup"],"audit":["auditor"]},"protected_groups":["billing"],"retention_bytes":2048,"retention_millis":50}]`)
	if err != nil {
		t.Fatal(err)
	}
	topic := p.Topic("shop", "orders")
	part := topic.Route([]byte("key"))
	s, err := topic.OpenPartition(part, nil, 10)
	if err != nil {
		t.Fatal(err)
	}
	for i, now := range []int64{10, 20, 20, 30} {
		s.NowMillis = now
		if _, err := topic.Append(s, testEvent(uint64(i), 16), 1, s.Next); err != nil {
			t.Fatal(err)
		}
	}
	return &controlFixture{t, topic, s, &cluster.SubscribeRequest{
		Target: &cluster.ShardTarget{ClusterIncarnation: []byte("live")}, Topic: part,
		Group: "billing", Consumer: "reader", MaxInFlight: 4, MaxEvents: 4, MaxBytes: 2048,
	}}
}

func (f *controlFixture) reopen(now int64) {
	f.t.Helper()
	raw, err := Encode(f.s)
	if err != nil {
		f.t.Fatal(err)
	}
	f.s, err = f.topic.OpenPartition(f.sub.Topic, raw, now)
	if err != nil {
		f.t.Fatal(err)
	}
}

func (f *controlFixture) group() *cluster.GroupPosition {
	return FindGroup(f.s, f.sub.Group)
}

func (f *controlFixture) request(action cluster.ControlAction) *cluster.ControlRequest {
	return &cluster.ControlRequest{
		Target: f.sub.Target, Topic: f.sub.Topic, Group: f.sub.Group,
		ExpectedIncarnation: f.sub.Target.ClusterIncarnation,
		ExpectedRevision:    f.group().GetControl().GetAudit().GetRevision(),
		Action:              action, Reason: "operator decision",
	}
}

func (f *controlFixture) control(q *cluster.ControlRequest, want error) *cluster.ControlResponse {
	f.t.Helper()
	before := proto.CloneOf(f.s)
	out, err := f.topic.Control(f.s, q, "admin")
	if err != want || err != nil && !proto.Equal(f.s, before) {
		f.t.Fatalf("%s returned %v, want %v with no state change on failure", q.Action, err, want)
	}
	if err == nil {
		if out.Revision != q.ExpectedRevision+1 || out.Generation != f.group().Control.Generation {
			f.t.Fatalf("wrong control receipt: %v", out)
		}
		if err := f.topic.CheckPositions(f.s, f.s.Next-uint64(len(f.s.History))); err != nil {
			f.t.Fatalf("%s produced an invalid durable state: %v", q.Action, err)
		}
		f.sub.Generation = out.Generation
	}
	return out
}

func (f *controlFixture) pull(sent uint64) *cluster.SubscribeResponse {
	f.t.Helper()
	d, err := f.topic.Subscribe(f.s, f.sub, "bank", sent)
	if err != nil || len(d.Events) == 0 {
		f.t.Fatalf("delivery after offset %d: %v %v", sent, d, err)
	}
	return d
}

func (f *controlFixture) ackRequest(token []byte) *cluster.AckRequest {
	return &cluster.AckRequest{Target: f.sub.Target, Topic: f.sub.Topic, Group: f.sub.Group,
		Consumer: f.sub.Consumer, AckToken: token}
}

func (f *controlFixture) ack(q *cluster.AckRequest, want error) *cluster.AckResponse {
	f.t.Helper()
	before := proto.CloneOf(f.s)
	out, err := f.topic.Ack(f.s, q, "bank")
	if err != want || err != nil && !proto.Equal(f.s, before) {
		f.t.Fatalf("ACK returned %v, want %v with no state change on failure", err, want)
	}
	return out
}

func TestControlAssignmentAndNameReuse(t *testing.T) {
	f := newControlFixture(t)
	assign := func(rev uint64, principal, consumer string) *cluster.ControlRequest {
		q := f.request(assignGroup)
		q.Assignment = &cluster.Assignment{Revision: rev, Principal: principal, Consumer: consumer}
		return q
	}
	f.control(assign(1, "stranger", "reader"), ErrInvalid)
	f.control(assign(1, "bank", ""), ErrInvalid)
	first := assign(50, "bank", "reader")
	f.control(first, nil)
	old := proto.CloneOf(f.sub)
	d := f.pull(0)
	f.control(assign(50, "bank", "reader"), ErrFenced)
	g := proto.CloneOf(f.group())
	f.control(assign(51, "bank", "reader"), nil)
	if f.group().Epoch != g.Epoch || f.sub.Generation != old.Generation || !proto.Equal(f.pull(0), d) {
		t.Fatal("stable winner lost the active range")
	}
	delayed := assign(99, "backup", "reader")
	f.control(assign(52, "backup", "reader"), nil)
	if _, err := f.topic.Access(f.s, "billing", "bank", "reader"); err != ErrFenced {
		t.Fatalf("stale principal still owns the same consumer name: %v", err)
	}
	f.control(assign(53, "", ""), nil)
	if _, err := f.topic.Access(f.s, "billing", "backup", "reader"); err != ErrFenced || f.topic.ProtectedFloor(f.s) != 0 {
		t.Fatal("parking must revoke ownership while preserving the pin")
	}
	f.control(assign(54, "bank", "reader"), nil)
	if _, err := f.topic.Subscribe(f.s, old, "bank", 0); err != ErrFenced {
		t.Fatalf("old generation reconnected after A to B to A: %v", err)
	}
	fresh := f.pull(0)
	f.ack(f.ackRequest(d.AckToken), ErrFenced)
	f.ack(f.ackRequest(fresh.AckToken), nil)
	drop := f.request(deleteGroup)
	f.control(drop, ErrFenced)
	drop.ReleaseProtection = true
	f.control(drop, ErrInvalid)
	drop.ExpectedNext = proto.Uint64(0)
	f.control(drop, ErrFenced)
	drop.ExpectedNext = proto.Uint64(4)
	tombstone := f.control(drop, nil)
	f.reopen(40)
	if _, err := f.topic.Access(f.s, "billing", "bank", "reader"); err != ErrDenied {
		t.Fatal("restart exposed the bootstrap grant through a tombstone")
	}
	reuse := f.request(createGroup)
	reuse.Policy = &cluster.SubscriptionPolicy{Principals: []string{"bank"}}
	reuse.Start = &cluster.ControlRequest_Earliest{Earliest: true}
	created := f.control(reuse, nil)
	if created.Revision != tombstone.Revision+1 || created.Generation != tombstone.Generation+1 ||
		f.group().Control.Assignment != nil || f.group().Next != 0 || len(f.s.Groups) != 1 {
		t.Fatal("recreation reset the fence, inherited ownership or leaked a Group slot")
	}
	f.control(delayed, ErrFenced)
	f.control(drop, ErrFenced)
	f.control(assign(1, "bank", "reader"), nil)
}

func TestControlAuditCASAndRetry(t *testing.T) {
	f := newControlFixture(t)
	seek := f.request(seekGroup)
	seek.Start = &cluster.ControlRequest_Offset{Offset: 2}
	f.control(seek, ErrInvalid)
	seek.ExpectedNext = proto.Uint64(0)
	f.control(seek, ErrFenced)
	seek.ReleaseProtection = true
	first := f.control(seek, nil)
	a := f.group().Control.Audit
	if a.Actor != "admin" || a.Action != seekGroup || a.Reason != seek.Reason || a.PreviousOffset != 0 ||
		a.NextOffset != 2 || a.UnixMillis != f.s.NowMillis || !bytes.Equal(a.Incarnation, seek.ExpectedIncarnation) {
		t.Fatalf("incomplete audit record: %v", a)
	}
	f.ack(f.ackRequest(f.pull(0).AckToken), nil)
	f.reopen(35)
	before := proto.CloneOf(f.s)
	retry := proto.CloneOf(seek)
	retry.Target.ShardId++
	if !proto.Equal(first, f.control(retry, nil)) || !proto.Equal(f.s, before) {
		t.Fatal("latest retry after routing change rewound the ACK cursor")
	}
	if _, err := f.topic.Control(f.s, seek, "other"); err != ErrFenced || !proto.Equal(f.s, before) {
		t.Fatalf("another operator reused the control receipt: %v", err)
	}
	retry.Reason = "different"
	f.control(retry, ErrFenced)
	retry = proto.CloneOf(seek)
	retry.Target.ClusterIncarnation = []byte("restored")
	f.control(retry, ErrFenced)
	edit := f.request(updateGroup)
	edit.Policy = &cluster.SubscriptionPolicy{Principals: []string{"bank"}, KeyPrefix: []byte("new")}
	f.control(edit, ErrInvalid)
	edit.Policy.KeyPrefix = nil
	f.control(edit, ErrFenced)
	edit.ReleaseProtection, edit.ExpectedNext = true, proto.Uint64(4)
	f.control(edit, nil)
	f.control(seek, ErrFenced)
	if _, err := f.topic.Access(f.s, "billing", "backup", "reader"); err != ErrDenied {
		t.Fatal("edited ACL fell back to the bootstrap grant")
	}
}

func TestTimeSeekAndExpiredPromotion(t *testing.T) {
	f := newControlFixture(t)
	f.sub.Group = "audit"
	d, err := f.topic.Subscribe(f.s, f.sub, "auditor", 0)
	if err != nil {
		t.Fatal(err)
	}
	f.reopen(60) // Offset 0 expired for replay, still physically pinned by billing.
	if _, err := f.topic.Ack(f.s, f.ackRequest(d.AckToken), "auditor"); err != ErrExpired {
		t.Fatalf("expired ACK: %v", err)
	}
	promote := f.request(updateGroup)
	promote.Policy = &cluster.SubscriptionPolicy{Principals: []string{"auditor"}, Protected: true}
	f.control(promote, ErrExpired)
	seek := f.request(seekGroup)
	seek.ExpectedNext = proto.Uint64(0)
	seek.Start = &cluster.ControlRequest_Offset{Offset: 0}
	f.control(seek, ErrExpired)
	seek.Start = &cluster.ControlRequest_Offset{Offset: 5}
	f.control(seek, ErrInvalid)
	for _, ts := range []int64{0, 10, 20} {
		seek.Start = &cluster.ControlRequest_UnixMillis{UnixMillis: ts}
		f.control(seek, ErrExpired)
	}
	seek.Start = &cluster.ControlRequest_UnixMillis{UnixMillis: 21}
	f.control(seek, nil)
	if f.group().Next != 3 || len(f.group().Ranges) != 0 {
		t.Fatal("time seek did not select the first accepted row")
	}
	seek = f.request(seekGroup)
	seek.ExpectedNext = proto.Uint64(3)
	seek.Start = &cluster.ControlRequest_UnixMillis{UnixMillis: 31}
	f.control(seek, nil)
	if f.group().Next != 4 {
		t.Fatal("a future timestamp did not select the exclusive tail")
	}
	f.reopen(80)
	seek = f.request(seekGroup)
	seek.ExpectedNext = proto.Uint64(4)
	seek.Start = &cluster.ControlRequest_UnixMillis{UnixMillis: 100}
	f.control(seek, ErrExpired)
	seek.Start = &cluster.ControlRequest_Earliest{Earliest: true}
	f.control(seek, nil)
	promote.ExpectedRevision = f.group().Control.Audit.Revision
	f.control(promote, nil)
	if !f.group().Control.Policy.Protected || f.group().Next != 4 {
		t.Fatal("promotion changed the repaired replay cursor")
	}
}

func TestControlInvalidPolicyAndCounterExhaustion(t *testing.T) {
	f := newControlFixture(t)
	f.sub.Group = "extra"
	q := f.request(createGroup)
	q.Start = &cluster.ControlRequest_Latest{Latest: true}
	for _, p := range []*cluster.SubscriptionPolicy{
		{}, {Principals: []string{""}}, {Principals: []string{"bank", "bank"}},
		{Principals: []string{"bank"}, ReplayMillis: 51}, {Principals: []string{"bank"}, ReplayBytes: 2049},
		{Principals: []string{"bank"}, MaxNacks: 1}, {Principals: []string{"bank"}, Protected: true, ReplayBytes: 1},
		{Principals: []string{"bank"}, Kind: 4}, {Principals: []string{"bank"}, KeyPrefix: make([]byte, 512)},
	} {
		q.Policy = p
		f.control(q, ErrInvalid)
	}
	q.Policy = &cluster.SubscriptionPolicy{Principals: []string{"bank"}}
	for _, reason := range []string{" ", strings.Repeat("x", 129)} {
		q.Reason = reason
		f.control(q, ErrInvalid)
	}
	q.Reason = "new Group"
	f.control(q, nil)
	ptrs := []*uint64{&f.group().Epoch, &f.group().Control.Generation, &f.group().Control.Audit.Revision}
	for _, ptr := range ptrs {
		saved := *ptr
		*ptr = math.MaxUint64
		f.control(f.request(deleteGroup), ErrFull)
		*ptr = saved
	}
}

func TestControlSlotLimitReservesDefaultsAndTombstones(t *testing.T) {
	f := newControlFixture(t)
	create := func(name string) *cluster.ControlRequest {
		f.sub.Group = name
		q := f.request(createGroup)
		q.Start = &cluster.ControlRequest_Latest{Latest: true}
		q.Policy = &cluster.SubscriptionPolicy{Principals: []string{"bank"}}
		return q
	}
	// Leave room for exactly 128 managed names in the real table.
	for i := range MaxGroupSlots - 130 {
		f.topic.Groups["g"+strconv.FormatInt(int64(i), 36)] = []string{"b"}
	}
	for i := range 128 {
		f.control(create("projector"+strconv.Itoa(i)), nil)
	}
	f.control(f.request(deleteGroup), nil)
	f.control(create("new-name"), ErrFull)
	f.control(create("projector127"), nil)
	f.sub.Group = "billing"
	f.sub.Generation = 0
	if d := f.pull(0); d.NextOffset != 0 || len(f.s.Groups) != 129 {
		t.Fatal("online definitions took the reserved bootstrap slot")
	}
}

func TestAckReleasesOnlyOptionalBytes(t *testing.T) {
	f := newControlFixture(t)
	f.sub.MaxEvents = 1
	f.sub.Group = "audit"
	first, err := f.topic.Subscribe(f.s, f.sub, "auditor", 0)
	if err != nil {
		t.Fatal(err)
	}
	stale := f.ackRequest(first.AckToken)
	f.sub.Group = "billing"
	f.ack(f.ackRequest(f.pull(0).AckToken), nil)
	if len(f.s.History) != 4 {
		t.Fatal("ACK reclaimed replay history before time or byte pressure")
	}
	// Set the cap to four rows including a little offset framing slack.
	f.topic.RetentionBytes = 8
	for _, e := range f.s.History {
		f.topic.RetentionBytes += proto.Size(e)
	}
	in := []*cluster.TopicEvent{testEvent(4, 16), testEvent(5, 16)}
	offset, n, err := f.topic.AppendBatch(f.s, in, 1, f.s.Next)
	if err != nil || offset != 4 || n != 1 || f.s.History[0].Offset != 1 {
		t.Fatalf("wrong accepted prefix under mixed byte pressure: %d %d %v", offset, n, err)
	}
	if _, err := f.topic.Ack(f.s, stale, "auditor"); err != ErrExpired {
		t.Fatalf("unread replay offset survived byte expiry: %v", err)
	}
	if d := f.pull(0); d.Events[0].Offset != 1 {
		t.Fatal("pressure evicted a protected row")
	}
}

func TestAckEffectReceiptBinding(t *testing.T) {
	f := newControlFixture(t)
	f.sub.MaxEvents = 1
	first := f.pull(0)
	f.sub.MaxEvents = 2
	second := f.pull(1)
	ack := f.ackRequest(second.AckToken)
	ack.Effects = &kv.ApplyRequest{Keyspace: "shop", Mutations: []*kv.Mutation{
		{Key: []byte("projection"), Operation: &kv.Mutation_PutValue{PutValue: []byte("done")}},
	}}
	f.ack(ack, ErrFenced)
	f.ack(f.ackRequest(second.AckToken), nil)
	ack.AckToken, ack.AdditionalTokens = first.AckToken, [][]byte{second.AckToken}
	f.ack(ack, ErrInvalid)
	ack.AdditionalTokens = nil
	if d := f.ack(ack, nil); d.NextOffset != 2 {
		t.Fatal("effect ACK left a completed prefix uncommitted")
	}
	f.reopen(35)
	before := proto.CloneOf(f.s)
	f.ack(ack, nil)
	if !proto.Equal(before, f.s) {
		t.Fatal("effect receipt replay applied a second change")
	}
	ack.Effects.Mutations[0].Operation = &kv.Mutation_Delete{Delete: &kv.Delete{}}
	f.ack(ack, ErrFenced)
	ack.Effects = nil
	f.ack(ack, ErrFenced)
}

func TestNackRevokesWindowAndPinsQuarantine(t *testing.T) {
	f := newControlFixture(t)
	update := f.request(updateGroup)
	update.Policy = &cluster.SubscriptionPolicy{Principals: []string{"bank", "backup"}, Protected: true, MaxNacks: 2}
	f.control(update, nil)
	nack := func(q *cluster.NackRequest, want error) *cluster.NackResponse {
		t.Helper()
		before := proto.CloneOf(f.s)
		r, err := f.topic.Nack(f.s, q, "bank")
		if err != want || err != nil && !proto.Equal(f.s, before) {
			t.Fatalf("NACK returned %v, want %v with no state change on failure", err, want)
		}
		return r
	}
	inspect := func() *cluster.InspectResponse {
		t.Helper()
		q := &cluster.InspectRequest{Topic: f.sub.Topic, Group: f.sub.Group, Target: f.sub.Target}
		if _, err := f.topic.Inspect(f.s, q, "intruder", false); err != ErrDenied {
			t.Fatalf("foreign inspection: %v", err)
		}
		out, err := f.topic.Inspect(f.s, q, "admin", true)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	head := f.pull(0)
	later := f.pull(1)
	if len(head.Events) != 1 || len(later.Events) != 1 || later.Events[0].Offset != 1 {
		t.Fatal("retryable ranges must be single records")
	}
	q := &cluster.NackRequest{Target: f.sub.Target, Topic: f.sub.Topic, Group: f.sub.Group,
		Consumer: f.sub.Consumer, AckToken: later.AckToken, Reason: "invalid input"}
	nack(q, ErrFenced)
	q.AckToken = head.AckToken
	q.Reason = " "
	nack(q, ErrInvalid)
	q.Reason = "invalid input"
	if _, err := f.topic.Nack(f.s, q, "backup"); err != ErrFenced {
		t.Fatalf("another authorized principal completed the head: %v", err)
	}
	epoch := f.group().Epoch
	first := nack(q, nil)
	if first.Quarantined || first.NextOffset != 0 || first.Attempts != 1 || len(f.group().Ranges) != 0 ||
		f.group().Owner != "" || f.group().Epoch <= epoch {
		t.Fatal("first NACK failed to revoke the entire window without progress")
	}
	f.ack(f.ackRequest(later.AckToken), ErrFenced)
	f.reopen(100) // Only the protection pin now keeps these rows.
	before := proto.CloneOf(f.s)
	if !proto.Equal(first, nack(q, nil)) || !proto.Equal(before, f.s) {
		t.Fatal("lost NACK reply consumed another attempt")
	}
	wrong := proto.CloneOf(q)
	wrong.Reason = "retry with a different reason"
	nack(wrong, ErrFenced)
	wrong = proto.CloneOf(q)
	wrong.Target.ClusterIncarnation = []byte("other")
	nack(wrong, ErrFenced)
	retry := f.pull(0)
	if bytes.Equal(retry.AckToken, head.AckToken) || !proto.Equal(retry.Events[0], head.Events[0]) {
		t.Fatal("retry skipped the failed record or reused a token")
	}
	f.reopen(f.group().LeaseUntilMillis)
	q.AckToken = retry.AckToken
	nack(q, ErrFenced)
	if d := inspect(); d.NackCount != 1 || d.OldestAgeMillis != f.s.NowMillis-10 || d.PendingBytes != d.RetainedBytes {
		t.Fatal("lease expiry changed attempts or lost pending work")
	}
	q.AckToken = f.pull(0).AckToken
	terminal := nack(q, nil)
	if !terminal.Quarantined || terminal.NextOffset != 1 || terminal.Attempts != 2 {
		t.Fatalf("wrong terminal response: %v", terminal)
	}
	f.reopen(f.s.NowMillis + 1)
	if !proto.Equal(terminal, nack(q, nil)) || f.topic.ProtectedFloor(f.s) != 0 {
		t.Fatal("terminal retry lost the original event")
	}
	d := inspect()
	if !proto.Equal(d.DeadLetter, head.Events[0]) || d.DeadLetterInfo.GetAttempts() != 2 ||
		d.NackCount != 0 || d.NextOffset != 1 || d.PendingBytes+uint64(proto.Size(d.DeadLetter)) != d.RetainedBytes {
		t.Fatalf("inspection returned an inconsistent quarantine: %v", d)
	}
	for _, action := range []cluster.ControlAction{seekGroup, updateGroup, deleteGroup} {
		edit := f.request(action)
		edit.ExpectedNext, edit.ReleaseProtection = proto.Uint64(1), true
		if action == seekGroup {
			edit.Start = &cluster.ControlRequest_Latest{Latest: true}
		}
		if action == updateGroup {
			edit.Policy = update.Policy
		}
		f.control(edit, ErrFenced)
	}
	assignment := f.request(assignGroup)
	assignment.Assignment = &cluster.Assignment{Principal: "bank", Consumer: f.sub.Consumer, Revision: 1}
	f.control(assignment, nil)
	if !proto.Equal(inspect().DeadLetter, head.Events[0]) {
		t.Fatal("new assignment discarded an occupied slot")
	}
	q.AckToken = f.pull(0).AckToken
	if result := nack(q, nil); result.Attempts != 1 || result.NextOffset != 1 || result.Quarantined {
		t.Fatal("quarantined offset leaked its attempts to its successor")
	}
	q.AckToken = f.pull(0).AckToken
	nack(q, ErrFull)
	release := f.request(releaseHeld)
	release.DeadLetterId = head.Events[0].EventId
	f.control(release, ErrFenced)
	release.ReleaseProtection = true
	f.control(release, ErrInvalid)
	release.ExpectedNext = proto.Uint64(0)
	f.control(release, ErrFenced)
	release.ExpectedNext = proto.Uint64(1)
	release.DeadLetterId = later.Events[0].EventId
	f.control(release, ErrFenced)
	release.DeadLetterId = head.Events[0].EventId
	lease, gen := f.group().LeaseUntilMillis, f.sub.Generation
	f.control(release, nil)
	if f.group().LeaseUntilMillis != lease || f.sub.Generation != gen || f.s.History[0].Offset != 1 {
		t.Fatal("release revoked a live assignment or reclaimed past the next pending event")
	}
	if result := nack(q, nil); result.NextOffset != 2 || !result.Quarantined || result.Attempts != 2 {
		t.Fatal("blocked terminal NACK was not retryable after release")
	}
	f.control(release, nil) // Exact prior receipt must never clear the new slot.
	if d = inspect(); !proto.Equal(d.DeadLetter, later.Events[0]) || f.topic.ProtectedFloor(f.s) != 1 {
		t.Fatal("a stale release erased a later quarantine")
	}
}
