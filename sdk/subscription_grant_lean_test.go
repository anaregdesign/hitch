//go:build leandiff

package sdk

import (
	"encoding/json"
	"os"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
)

func TestLeanGrant(t *testing.T) {
	var data struct {
		Grants []struct {
			Attached, Pending, Held, Parked, Ok bool
			Frames, Events, Bytes               uint32
		}
		SetCases []struct {
			Start, Parked, Winner int
			Frames, Events, Bytes uint32
			Free                  [3]uint32
		}
	}
	raw, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil || json.Unmarshal(raw, &data) != nil || len(data.Grants) != 576 || len(data.SetCases) != 576 {
		t.Fatal("missing grant cases", err)
	}
	for _, q := range data.Grants {
		p := grantPool{free: SubscriptionLimits{q.Events, q.Bytes, q.Frames}}
		m := memberState{parked: q.Parked}
		m.MaxEvents = 1
		m.MaxBytes = 328192
		if q.Held {
			m.held = 1
		}
		if q.Pending {
			m.pending = 1
			p.pending = 1
		}
		if p.grant(&m, q.Attached) != q.Ok {
			t.Fatal(q)
		}
	}
	for _, q := range data.SetCases {
		p := grantPool{cursor: q.Start, free: SubscriptionLimits{q.Events, q.Bytes, q.Frames}, pending: 3}
		entries := make([]memberState, 3)
		owners := make([]memberRoute, 3)
		r := &setRoute{attached: true, commands: make(chan setCommand, 3)}
		for i := range entries {
			m := &entries[i]
			m.MaxEvents = uint32(i + 1)
			m.MaxBytes = uint32((3 - i) * 4)
			m.pending = 1
			m.parked = q.Parked == i
			owners[i] = memberRoute{r, i}
		}
		if err := p.dispatch(entries, owners); err != nil {
			t.Fatal(err)
		}
		got := 3
		free := SubscriptionLimits{q.Events, q.Bytes, q.Frames}
		if len(r.commands) > 0 {
			got = (<-r.commands).index
			free.charge(entries[got].window())
		}
		if q.Winner != got || q.Free != [3]uint32{free.MaxInFlight, free.MaxEvents, free.MaxBytes} {
			t.Fatal(q, got, free)
		}
	}
}

func TestLeanOpening(t *testing.T) {
	var cases struct {
		Openings []struct {
			Wait, First, Again bool
			Seen, Inspected    uint64
		}
	}
	data, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases.Openings) != 18 {
		t.Fatalf("got %d opening cases", len(cases.Openings))
	}
	limits := SubscriptionLimits{2, 128, 1}
	for _, c := range cases.Openings {
		members := testMembers(1)
		members[0].Subscription.WaitForAssignment = c.Wait
		entries, err := validateMembers(members, limits, nil)
		if err != nil {
			t.Fatal(err)
		}
		set := &SubscriptionSet{ctx: t.Context(), frames: make(chan *MemberDelivery, 1)}
		r := &setRoute{members: []int{0}, limits: limits}
		f := &cluster.SubscribeManyResponse{FrameId: 1, Delivery: &Delivery{AssignmentEpoch: c.Seen}}
		if err := set.accept(r, entries, f); err != nil {
			t.Fatal(err)
		}
		sub := &entries[0].Subscription
		if sub.WaitForAssignment != c.First || *sub.ExpectedAssignmentEpoch != c.Seen {
			t.Fatalf("acquired %+v", c)
		}
		if err := applyCommand(entries, setCommand{0, releaseCredit, 1}, memberRoute{}); err != nil {
			t.Fatal(err)
		}
		entries[0].terminal = true
		if err := applyCommand(entries, setCommand{0, refreshMember, c.Inspected}, memberRoute{}); err != nil {
			t.Fatal(err)
		}
		if entries[0].terminal || sub.WaitForAssignment != c.Again || *sub.ExpectedAssignmentEpoch != c.Inspected {
			t.Fatalf("refreshed %+v", c)
		}
	}
}
