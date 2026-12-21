//go:build leandiff

package sdk

import (
	"encoding/json"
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
