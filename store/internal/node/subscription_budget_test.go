package node

import (
	"context"
	"fmt"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/messaging"
)

func TestSubscriptionBudgetChecks(t *testing.T) {
	var b subscriptionBudget
	b.init(config.SubscriptionLimits{Streams: 1, Members: 1, Bytes: 10, Checks: 1})
	if !b.take(subscriptionUsage{1, 1, 10}) || b.take(subscriptionUsage{0, 0, ^uint64(0)}) || b.take(subscriptionUsage{1, 0, 0}) || b.take(subscriptionUsage{0, 1, 0}) {
		t.Fatal("accepted overflow or rejected exact fit")
	}
	b.release(subscriptionUsage{1, 1, 10})
	if err := b.enter(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	for i := range 80 {
		wg.Go(func() {
			c := t.Context()
			if i%2 == 0 {
				c = ctx
			}
			if err := b.enter(c); err != nil {
				if i%2 != 0 {
					t.Error(err)
				}
				return
			}
			defer b.leave()
			if len(b.checks) != 1 {
				t.Error("check overcommit")
			}
		})
	}
	stop()
	b.leave()
	wg.Wait()
	var out strings.Builder
	b.metrics(&out)
	if len(b.checks) != 0 || b.used != (subscriptionUsage{}) || strings.Count(out.String(), "refusals_total") != 4 {
		t.Fatal(out.String())
	}
}

// Use actual HTTP/2 Store handlers. Initially parked members pay their
// whole metadata cost without acquiring a lease or advancing a cursor.
func TestSubscriptionAdmissionAtScale(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationClusterWithStores(t, "off", true, "default:80", 3)
	topics := make([]string, 33)
	for i := range topics {
		topics[i] = fmt.Sprintf(`{"keyspace":"default","id":"events%d","partitions":256,"publishers":["test-coordinator"],"groups":{"worker":["test-coordinator"]},"retention_bytes":8192,"retain_until_ack":true}`, i)
	}
	policy, err := messaging.Parse("[" + strings.Join(topics, ",") + "]")
	if err != nil {
		t.Fatal(err)
	}
	limits := config.DefaultSubscriptionLimits()
	limits.Streams = 257
	limits.Members = 65537
	for _, p := range f.stores[1:] {
		p.cfg.Messaging = policy
		p.cfg.Subscriptions = limits
		f.start(p.ID)
	}
	target := f.leader(catalogGroupID).node.catalog.Route(2).Target
	leader := f.leader(2)
	c := &http.Client{Transport: f.client(leader, f.writer).Transport}
	sets := clusterv1connect.NewSubscriptionSetServiceClient(c, leader.origin)
	ordinary := clusterv1connect.NewMessagingServiceClient(c, leader.origin)
	ctx, stop := context.WithTimeout(f.ctx, 90*time.Second)
	defer stop()
	var parked []uint32
	var members []*cluster.SubscribeRequest
	for i := range maxSetMembers {
		parked = append(parked, uint32(i))
		members = append(members, &cluster.SubscribeRequest{Target: target, Topic: &cluster.TopicPartition{Keyspace: "default", TopicId: fmt.Sprintf("events%d", i/256), Partition: uint32(i % 256)}, Group: "worker", Consumer: "reader", MaxEvents: 1, MaxBytes: 512})
	}
	open := func(parent context.Context, count int) *connect.BidiStreamForClient[cluster.SubscribeManyRequest, cluster.SubscribeManyResponse] {
		stream := sets.SubscribeMany(parent)
		msg := &cluster.SubscribeManyOpen{Subscriptions: members[:count], MaxEvents: 1, MaxBytes: 512, MaxInFlight: 1, InitiallyParked: parked[:count]}
		if err := stream.Send(&cluster.SubscribeManyRequest{Command: &cluster.SubscribeManyRequest_Open{Open: msg}}); err != nil {
			t.Fatal(err)
		}
		return stream
	}
	wait := func(s, m uint64) {
		f.wait("charged subscription budgets", func() bool {
			b := &leader.node.messages.budget
			b.mu.Lock()
			defer b.mu.Unlock()
			return b.used == (subscriptionUsage{s, m, s*(streamCharge+512) + m*memberCharge})
		})
	}
	// Page one stays staged. Failure on the last page cannot acquire a
	// lease or make any part of the selection available to readers.
	for _, test := range []struct {
		name string
		code connect.Code
	}{
		{"disconnect", 0}, {"duplicate", connect.CodeInvalidArgument}, {"forbidden", connect.CodePermissionDenied}, {"ok", 0},
	} {
		sub, cancel := context.WithCancel(ctx)
		stream := sets.SubscribeMany(sub)
		send := func(page *cluster.SubscribeManyOpen) {
			t.Helper()
			if err := stream.Send(&cluster.SubscribeManyRequest{Command: &cluster.SubscribeManyRequest_Open{Open: page}}); err != nil {
				t.Fatal(err)
			}
		}
		send(&cluster.SubscribeManyOpen{Subscriptions: members, MaxEvents: 1, MaxBytes: 512, MaxInFlight: 1, InitiallyParked: parked, More: true})
		wait(1, maxSetMembers)
		if test.name != "disconnect" {
			topic, space := "events32", "default"
			if test.name == "duplicate" {
				topic = "events0"
			}
			if test.name == "forbidden" {
				space = "forbidden"
			}
			last := &cluster.SubscribeRequest{Target: target, Topic: &cluster.TopicPartition{Keyspace: space, TopicId: topic}, Group: "worker", Consumer: "reader", MaxEvents: 1, MaxBytes: 512}
			send(&cluster.SubscribeManyOpen{Subscriptions: []*cluster.SubscribeRequest{last}, MaxEvents: 1, MaxBytes: 512, MaxInFlight: 1, InitiallyParked: []uint32{0}})
			d, err := stream.Receive()
			if test.code != 0 {
				if connect.CodeOf(err) != test.code {
					t.Fatalf("%s final page: %v %v", test.name, d, err)
				}
			} else {
				if err != nil || !d.GetAttached() {
					t.Fatalf("attachment: %v %v", d, err)
				}
				wait(1, maxSetMembers+1)
			}
		}
		cancel()
		_ = stream.CloseRequest()
		_ = stream.CloseResponse()
		wait(0, 0)
	}
	for _, tc := range []struct{ pages, count int }{{256, 1}, {8, maxSetMembers}} {
		sub, cancel := context.WithCancel(ctx)
		var closers []func() error
		for range tc.pages {
			x := open(sub, tc.count)
			closers = append(closers, x.CloseResponse)
		}
		if tc.count == 1 {
			q, err := ordinary.Subscribe(sub, connect.NewRequest(members[0]))
			if err != nil {
				t.Fatal(err)
			}
			if !q.Receive() {
				t.Fatal(q.Err())
			}
			closers = append(closers, q.Close)
			wait(257, 256)
		} else {
			x := open(sub, 1)
			closers = append(closers, x.CloseResponse)
			wait(9, 65537)
		}
		excess := open(ctx, 1)
		if _, err := excess.Receive(); connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Fatalf("expected RESOURCE_EXHAUSTED: %v", err)
		}
		_ = excess.CloseRequest()
		_ = excess.CloseResponse()
		t.Logf("accepted %d sets of %d with one extra stream and rejected excess", tc.pages, tc.count)
		cancel()
		for _, close := range closers {
			_ = close()
		}
		wait(0, 0)
	}
}

// Compare fixed helpers with and without a shared cap. This synthetic
// benchmark does not measure network throughput or storage latency.
func BenchmarkSubscriptionReaders(b *testing.B) {
	for _, enabled := range []bool{false, true} {
		b.Run(fmt.Sprintf("shared=%v", enabled), func(b *testing.B) {
			const helpers = 64 * setChecks
			var done sync.WaitGroup
			input := make(chan struct{})
			var concurrent, peak atomic.Int64
			var budget subscriptionBudget
			budget.init(config.DefaultSubscriptionLimits())
			for range helpers {
				done.Go(func() {
					for range input {
						if enabled {
							if err := budget.enter(b.Context()); err != nil {
								b.Error(err)
								return
							}
						}
						n := concurrent.Add(1)
						for {
							p := peak.Load()
							if p >= n || peak.CompareAndSwap(p, n) {
								break
							}
						}
						time.Sleep(200 * time.Microsecond)
						concurrent.Add(-1)
						if enabled {
							budget.leave()
						}
					}
				})
			}
			runtime.GC()
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			b.ResetTimer()
			for range b.N {
				input <- struct{}{}
			}
			close(input)
			done.Wait()
			b.StopTimer()
			b.ReportMetric(float64(peak.Load()), "checks-max")
			b.ReportMetric(float64(m.HeapAlloc)/1048576, "MiB-heap")
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "checks/s")
		})
	}
}
