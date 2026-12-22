//go:build leandiff

package sdk

import (
	"encoding/json"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"os"
	"reflect"
	"testing"
)

func TestLeanSplit(t *testing.T) {
	var cases struct {
		Allocations []struct {
			Floors []uint32
			Budget uint32
			Shares []uint32
		}
	}
	data, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases.Allocations) != 612 {
		t.Fatalf("got %d budget cases", len(cases.Allocations))
	}
	for _, c := range cases.Allocations {
		got := splitSubscriptionBudget(c.Floors, c.Budget)
		if !reflect.DeepEqual(got, c.Shares) {
			t.Fatalf("floors %v, total %d: got %v, want %v", c.Floors, c.Budget, got, c.Shares)
		}
	}
}

func TestLeanRaise(t *testing.T) {
	var cases struct {
		Raises []struct {
			Rooms  []uint32
			Budget uint32
			Shares []uint32
		}
	}
	data, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases.Raises) != 468 {
		t.Fatalf("got %d coverage cases", len(cases.Raises))
	}
	for _, c := range cases.Raises {
		routes := []*setRoute{{members: []int{0}}, {members: []int{0}}}
		for i, extra := range c.Rooms {
			if extra != 0 {
				routes[i].members = append(routes[i].members, i+1)
			}
		}
		got := routeShares(routes, c.Budget, func(i int) uint32 {
			if i == 0 {
				return 5
			}
			return c.Rooms[i-1]
		})
		if !reflect.DeepEqual(got, c.Shares) {
			t.Fatalf("rooms %v, total %d: got %v, want %v", c.Rooms, c.Budget, got, c.Shares)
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
