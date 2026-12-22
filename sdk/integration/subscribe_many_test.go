package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/proto"
)

// Both modes consume real bodies across Keyspaces, Topics, Groups and
// partitions. The fixture gives each mode its own retain-until-ack Topics.
func TestSubscribeManyConformance(t *testing.T) {
	dir := os.Getenv("HITCH_BACKEND_PKI")
	if dir == "" {
		t.Skip("requires deploy/compose/conformance.sh")
	}
	roots := loadRoots(t, dir)
	for _, mode := range []string{"direct", "gateway"} {
		t.Run(mode, func(t *testing.T) {
			open := func(other bool) *sdk.Client {
				t.Helper()
				role := "coordinator"
				if mode == "gateway" {
					role = "client"
				}
				if other {
					role = "other-" + role
				}
				cert := loadCertificate(t, filepath.Join(dir, role))
				if mode == "gateway" {
					return newGatewayClient(t, roots, cert, "https://gateway-1:8443")
				}
				c, err := sdk.NewDirectClient(sdk.DirectConfig{Credentials: sdk.Credentials{RootCAs: roots, Certificate: cert},
					SeedStores: []sdk.SeedStore{{StoreID: 1, Origin: "https://store-1:8443"}, {StoreID: 2, Origin: "https://store-2:8443"}, {StoreID: 3, Origin: "https://store-3:8443"}}})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(c.Close)
				return c
			}
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			checkSubscriptionSet(t, ctx, mode, open(false), open(true))
		})
	}
}

func checkSubscriptionSet(t *testing.T, ctx context.Context, mode string, c, limited *sdk.Client) {
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	main, peer := keyspace(t, c, "default"), keyspace(t, c, "secondary")
	spaces := []*sdk.Keyspace{main, main, peer}
	member := func(space *sdk.Keyspace, topic string, partition uint32, group string) sdk.SubscriptionMember {
		t.Helper()
		sub := sdk.Subscription{TopicID: topic + "-" + mode, Partition: partition, Group: group, Consumer: "owner", MaxInFlight: 1}
		state, err := space.Inspect(ctx, sub)
		must(err)
		sub.ClusterIncarnation, sub.Generation, sub.ExpectedAssignmentEpoch = state.Incarnation, state.Generation, &state.Epoch
		return sdk.SubscriptionMember{Keyspace: space.Name(), Subscription: sub, MaxEvents: 1, MaxBytes: 4096}
	}
	members := []sdk.SubscriptionMember{member(main, "many", 0, "main"), member(main, "many", 1, "main"), member(peer, "peer", 0, "extra")}
	// All three members fit exactly. Splitting credit equally between
	// leaders would block the second main partition while the first is held.
	limits := sdk.SubscriptionLimits{MaxEvents: 3, MaxBytes: 3 * 4096, MaxInFlight: 3}
	if bad, err := c.SubscribeMany(ctx, []sdk.SubscriptionMember{members[0], members[0]}, limits); err == nil {
		bad.Close()
		t.Fatal("duplicate member accepted")
	}
	t.Log("checking forbidden keyspace")
	denied, err := limited.SubscribeMany(ctx, members[2:], limits)
	if err == nil {
		frame, readErr := denied.Receive()
		err = readErr
		if err == nil {
			err = frame.Err
		}
		denied.Close()
	}
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("denied Keyspace: %v", err)
	}

	t.Log("acquiring prior lease")
	// A competing lease invalidates just member zero's opening epoch.
	prior := members[0].Subscription
	prior.Consumer = "prior"
	idle, err := main.Subscribe(ctx, prior, nil, 1, 4096)
	must(err)
	ready, err := idle.Receive()
	must(err)
	must(idle.Close())
	if ready.AssignmentEpoch == 0 || len(ready.Events) != 0 {
		t.Fatal("expected empty leased partition")
	}
	t.Log("acquiring all")
	set, err := c.SubscribeMany(ctx, members, limits)
	must(err)
	defer set.Close()
	for {
		f, err := set.Receive()
		must(err)
		if f.Index == 0 {
			if connect.CodeOf(f.Err) != connect.CodeAborted || f.Delivery != nil {
				t.Fatalf("stale member: %+v", f)
			}
			break
		}
		must(f.Err)
		if len(f.Delivery.Events) != 0 {
			t.Fatal("unexpected prior publication")
		}
		f.Release()
	}
	t.Log("refreshing")
	must(main.ReleaseAssignment(ctx, prior, ready.AssignmentEpoch))
	free, err := main.Inspect(ctx, prior)
	must(err)
	if free.Epoch <= ready.AssignmentEpoch || free.Owner != "" {
		t.Fatal("expected fenced handoff")
	}
	must(set.Refresh(0, free.Epoch))

	publish := func(i int, label string) *sdk.Publication {
		t.Helper()
		sub := members[i].Subscription
		// This fixture has exactly two partitions on the main Topic.
		for n := 0; ; n++ {
			key := []byte(fmt.Sprintf("many-%s-%d-%d", label, i, n))
			hash := sha256.Sum256(key)
			if i < 2 && binary.BigEndian.Uint32(hash[:4])%2 != sub.Partition {
				continue
			}
			body := &sdk.Publication{TopicId: sub.TopicID, Key: key, Payload: []byte(label)}
			publishEvent(t, ctx, spaces[i], spaces[i], body)
			return body
		}
	}
	next := func(i int, want *sdk.Publication) *sdk.MemberDelivery {
		t.Helper()
		t.Log("awaiting", i, string(want.Payload))
		for {
			f, err := set.Receive()
			must(err)
			must(f.Err)
			d := f.Delivery
			if d == nil || f.Index < 0 || f.Index >= len(members) || d.AssignmentEpoch == 0 || !bytes.Equal(d.Incarnation, members[f.Index].Subscription.ClusterIncarnation) {
				t.Fatal("invalid member or fence")
			}
			if len(d.Events) == 0 {
				f.Release()
				continue
			}
			if f.Index != i || len(d.Events) != 1 || len(d.AckToken) != 32 || d.OutstandingBytes == 0 || d.OutstandingBytes > 4096 || !proto.Equal(d.Events[0].Publication, want) {
				t.Fatalf("unexpected member %d or event for %d", f.Index, i)
			}
			return f
		}
	}
	ack := func(f *sdk.MemberDelivery) {
		t.Helper()
		i, d := f.Index, f.Delivery
		n, err := spaces[i].Ack(ctx, members[i].Subscription, d.AckToken)
		must(err)
		if n != d.Events[0].Offset+1 {
			t.Fatal("wrong durable prefix")
		}
	}

	// Hold a delivery without ACK or credit. Park the second member after
	// ACK. The third member must keep making progress on this same stream.
	first := publish(0, "held")
	held := next(0, first)
	second := next(1, publish(1, "park"))
	ack(second)
	resume := second.Park()
	waiting := publish(1, "after-park")
	third := next(2, publish(2, "independent"))
	ack(third)
	third.Release()
	resume()
	resume()
	second = next(1, waiting)
	ack(second)
	second.Release()
	old := proto.CloneOf(held.Delivery)
	held.Release()
	must(set.Close())
	got, err := main.Inspect(ctx, members[0].Subscription)
	must(err)
	if got.NextOffset != old.NextOffset {
		t.Fatal("credit or close advanced the cursor")
	}
	must(main.ReleaseAssignment(ctx, members[0].Subscription, old.AssignmentEpoch))
	members[0] = member(main, "many", 0, "main")
	members[0].Subscription.Consumer = "replacement"
	set, err = c.SubscribeMany(ctx, members[:1], limits)
	must(err)
	defer set.Close()
	again := next(0, first)
	if again.Delivery.AssignmentEpoch <= old.AssignmentEpoch || bytes.Equal(again.Delivery.AckToken, old.AckToken) || !proto.Equal(again.Delivery.Events[0], old.Events[0]) {
		t.Fatal("reconnect lost the event or reused the old lease")
	}
	ack(again)
	again.Release()
	must(set.Close())
	for i, m := range members {
		state, err := spaces[i].Inspect(ctx, m.Subscription)
		must(err)
		if state.NextOffset != state.EndOffset || state.OutstandingRanges != 0 || state.NextOffset == 0 {
			t.Fatalf("member %d not drained", i)
		}
	}
	checkAssignmentBatch(t, ctx, c, limited, members)
	t.Log("stale lease isolated, held and parked peers progressed, credit stayed independent of ACK, unacked body redelivered")
}
