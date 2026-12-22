package integration

import (
	"context"
	"slices"
	"testing"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/sdk"
)

// Run after all streams have joined, before another consumer can open.
func checkAssignmentBatch(t *testing.T, ctx context.Context, c, limited *sdk.Client, members []sdk.SubscriptionMember) {
	t.Helper()
	p := make([]sdk.AssignmentPosition, len(members))
	for i, m := range members {
		p[i] = sdk.AssignmentPosition{Keyspace: m.Keyspace, Subscription: m.Subscription}
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	watch, err := c.WatchAssignments(ctx, p)
	check(err)
	snapshot, err := watch.Receive()
	if err != nil || !slices.Equal(snapshot.Assigned, []int{0, 1, 2}) {
		t.Fatalf("missing bootstrap positions %v %v", snapshot, err)
	}
	check(watch.Close())
	denied, err := limited.WatchAssignments(ctx, p[2:])
	if err == nil {
		_, err = denied.Receive()
		denied.Close()
	}
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("watch grant: %v", err)
	}
	before, err := c.InspectMany(ctx, p)
	check(err)
	for i, a := range p {
		item := before[i]
		if !item.Confirmed || item.State == nil || item.State.Owner != a.Subscription.Consumer {
			t.Fatalf("inspect %d: %+v", i, item)
		}
		space, err := c.Keyspace(a.Keyspace)
		check(err)
		single, err := space.Inspect(ctx, a.Subscription)
		check(err)
		if single.NextOffset != item.State.NextOffset || single.Epoch != item.State.Epoch || single.Generation != item.State.Generation {
			t.Fatal("batch crossed positions")
		}
		p[i].Subscription.ExpectedAssignmentEpoch = &item.State.Epoch
		p[i].Subscription.RoutingRevision = item.State.RoutingRevision
	}
	if _, err := c.ReleaseAssignments(ctx, append(p, p[0])); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal("duplicate dispatch", err)
	}
	for _, release := range []bool{false, true} {
		call := limited.InspectMany
		if release {
			call = limited.ReleaseAssignments
		}
		rejected, err := call(ctx, p[2:])
		if err != nil || len(rejected) != 1 || rejected[0].State != nil || rejected[0].Confirmed || connect.CodeOf(rejected[0].Err) != connect.CodePermissionDenied {
			t.Fatalf("grant release=%v: %+v %v", release, rejected, err)
		}
	}
	oldEpoch := before[0].State.Epoch - 1
	if oldEpoch == 0 {
		t.Fatal("expected a replacement lease")
	}
	p[0].Subscription.ExpectedAssignmentEpoch = &oldEpoch
	mixed, err := c.ReleaseAssignments(ctx, p)
	check(err)
	if mixed[0].Confirmed || connect.CodeOf(mixed[0].Err) != connect.CodeAborted || !mixed[1].Confirmed || !mixed[2].Confirmed {
		t.Fatalf("mixed releases: %+v", mixed)
	}
	after, err := c.InspectMany(ctx, p)
	check(err)
	for i, v := range after {
		if !v.Confirmed || v.State.NextOffset != before[i].State.NextOffset || (i == 0) != (v.State.Owner == p[i].Subscription.Consumer) || i != 0 && v.State.LeaseUntilMillis != 0 {
			t.Fatalf("release changed cursor or replacement %d %+v", i, v)
		}
	}
	p[0].Subscription.ExpectedAssignmentEpoch = &before[0].State.Epoch
	final, err := c.ReleaseAssignments(ctx, p[:1])
	check(err)
	if !final[0].Confirmed {
		t.Fatalf("final release: %+v", final)
	}
	t.Log("batch inspection and fenced handoff across Keyspaces preserved cursors")
}
