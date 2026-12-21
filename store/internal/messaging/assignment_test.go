package messaging

import (
	"bytes"
	"math"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

func releaseFor(in *cluster.SubscribeRequest, epoch uint64) *cluster.ReleaseAssignmentRequest {
	return &cluster.ReleaseAssignmentRequest{Topic: in.Topic, Target: in.Target, Group: in.Group, Consumer: in.Consumer, Generation: in.Generation, Epoch: epoch}
}

func TestConditionalReleaseFencesOutstandingAndDelayedOpens(t *testing.T) {
	f := newControlFixture(t)
	f.sub.ExpectedAssignmentEpoch = proto.Uint64(0)
	d := f.pull(0)
	if d.AssignmentEpoch == 0 {
		t.Fatal("missing delivery epoch")
	}
	q := releaseFor(f.sub, d.AssignmentEpoch)
	competitor := proto.CloneOf(f.sub)
	competitor.Consumer = "replacement"
	competitor.ExpectedAssignmentEpoch = proto.Uint64(d.AssignmentEpoch)
	try := func(sub *cluster.SubscribeRequest, principal string, want error) {
		t.Helper()
		before := proto.CloneOf(f.s)
		if _, err := f.topic.Subscribe(f.s, sub, principal, 0); err != want || !proto.Equal(before, f.s) {
			t.Fatalf("Subscribe: %v want %v without state change", err, want)
		}
	}
	try(competitor, "bank", ErrFenced)
	competitor.WaitForAssignment = true
	try(competitor, "backup", ErrHeld)
	try(competitor, "auditor", ErrDenied)
	competitor.Generation++
	try(competitor, "backup", ErrFenced)
	competitor.Generation--
	competitor.StartOffset = proto.Uint64(1)
	try(competitor, "backup", ErrFenced)
	if err := f.topic.ReleaseAssignment(f.s, q, "bank"); err != nil {
		t.Fatal(err)
	}
	f.reopen(40)
	g := f.group()
	if g.Owner != "" || g.Next != d.NextOffset || g.Epoch != d.AssignmentEpoch+1 || g.LeaseUntilMillis != 0 || g.Principal != "" || len(g.Incarnation) != 0 || len(g.Ranges) != 0 || len(f.s.History) != 4 {
		t.Fatalf("released state: %v", g)
	}
	f.ack(f.ackRequest(d.AckToken), ErrFenced)
	try(f.sub, "bank", ErrFenced) // delayed initial open pinned to zero
	f.sub.ExpectedAssignmentEpoch = proto.Uint64(d.AssignmentEpoch)
	try(f.sub, "bank", ErrFenced) // delayed reconnect before takeover
	f.sub.ExpectedAssignmentEpoch = proto.Uint64(g.Epoch)
	next := f.pull(0)
	if next.AssignmentEpoch <= d.AssignmentEpoch || bytes.Equal(next.AckToken, d.AckToken) || !proto.Equal(next.Events[0], d.Events[0]) {
		t.Fatalf("incorrect replay: %v", next)
	}
	f.ack(f.ackRequest(d.AckToken), ErrFenced)
	if err := f.topic.ReleaseAssignment(f.s, q, "bank"); err != ErrFenced {
		t.Fatalf("late release: %v", err)
	}
	f.ack(f.ackRequest(next.AckToken), nil)
	q.Epoch = next.AssignmentEpoch
	if err := f.topic.ReleaseAssignment(f.s, q, "bank"); err != nil {
		t.Fatal(err)
	}
	if g.Next != 4 || len(g.LastAck) != 0 || len(g.Ranges) != 0 {
		t.Fatalf("drained state: %v", g)
	}
	f.sub.ExpectedAssignmentEpoch = proto.Uint64(g.Epoch)
	idle, err := f.topic.Subscribe(f.s, f.sub, "bank", 0)
	if err != nil {
		t.Fatal(err)
	}
	if idle.AssignmentEpoch == 0 || len(idle.Events) != 0 {
		t.Fatalf("incorrect readiness: %v", idle)
	}
	f.s.NowMillis += AssignmentMillis / 2
	f.sub.ExpectedAssignmentEpoch = proto.Uint64(idle.AssignmentEpoch)
	heartbeat, err := f.topic.Subscribe(f.s, f.sub, "bank", 0)
	if err != nil {
		t.Fatal(err)
	}
	if heartbeat.AssignmentEpoch != idle.AssignmentEpoch {
		t.Fatal("heartbeat changed epoch")
	}
	if err := f.topic.ReleaseAssignment(f.s, releaseFor(f.sub, idle.AssignmentEpoch), "bank"); err != nil {
		t.Fatal(err)
	}
}

func TestReleaseRejectsInvalidEvidenceAndExpires(t *testing.T) {
	f := newControlFixture(t)
	d := f.pull(0)
	q := releaseFor(f.sub, d.AssignmentEpoch)
	reject := func(principal string, want error, mutate func(*cluster.ReleaseAssignmentRequest)) {
		t.Helper()
		in := proto.CloneOf(q)
		if mutate != nil {
			mutate(in)
		}
		before := proto.CloneOf(f.s)
		if err := f.topic.ReleaseAssignment(f.s, in, principal); err != want || !proto.Equal(before, f.s) {
			t.Fatalf("Release: %v want %v without state change", err, want)
		}
	}
	reject("backup", ErrFenced, nil)
	reject("auditor", ErrDenied, nil)
	reject("bank", ErrFenced, func(in *cluster.ReleaseAssignmentRequest) { in.Consumer = "replacement" })
	reject("bank", ErrFenced, func(in *cluster.ReleaseAssignmentRequest) { in.Generation++ })
	reject("bank", ErrFenced, func(in *cluster.ReleaseAssignmentRequest) { in.Epoch++ })
	reject("bank", ErrFenced, func(in *cluster.ReleaseAssignmentRequest) { in.Target.ClusterIncarnation = []byte("different") })
	reject("bank", ErrInvalid, func(in *cluster.ReleaseAssignmentRequest) { in.Epoch = 0 })
	reject("bank", ErrInvalid, func(in *cluster.ReleaseAssignmentRequest) { in.Target = nil })
	f.s.NowMillis = f.group().LeaseUntilMillis
	reject("bank", ErrFenced, nil)
	f.sub.ExpectedAssignmentEpoch = proto.Uint64(d.AssignmentEpoch)
	f.sub.WaitForAssignment = true
	f.sub.Consumer = "replacement"
	next := f.pull(0)
	if next.AssignmentEpoch != d.AssignmentEpoch+1 || next.NextOffset != d.NextOffset {
		t.Fatalf("expiry: %v", next)
	}
	q = releaseFor(f.sub, math.MaxUint64-1)
	f.group().Epoch = q.Epoch
	reject("bank", ErrFull, nil)
}
