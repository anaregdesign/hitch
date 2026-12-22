package sdk

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"fmt"
	"net/http/httptest"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/pb/hitch/messaging/v1/messagingv1connect"
)

// Run with nine verified distinct Store leaders of whistle.ci/jobs,
// mounted coordinator credentials and a disposable, empty worker Group.
func TestSubscriptionNineStores(t *testing.T) {
	dir := os.Getenv("HITCH_NINE_PKI")
	if dir == "" {
		t.Skip("requires nine-leader qualification fixture")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cert, err := tls.LoadX509KeyPair(dir+"/cert.pem", dir+"/key.pem")
	must(err)
	pem, err := os.ReadFile(dir + "/ca.pem")
	must(err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		t.Fatal("bad roots")
	}
	c, err := NewDirectClient(DirectConfig{Credentials: Credentials{RootCAs: roots, Certificate: cert}, SeedStores: []SeedStore{{StoreID: 1, Origin: "https://store-1:8443"}, {StoreID: 2, Origin: "https://store-2:8443"}, {StoreID: 3, Origin: "https://store-3:8443"}}})
	must(err)
	defer c.Close()
	space, err := c.Keyspace("whistle.ci")
	must(err)
	_, h := NewGatewaySubscriptionSetHandler(func(_ context.Context, k string) (*Client, error) {
		if k != "whistle.ci" {
			return nil, invalidSet()
		}
		return c, nil
	})
	ts := httptest.NewUnstartedServer(h)
	ts.EnableHTTP2 = true
	ts.StartTLS()
	defer ts.Close()
	gateway := newClient(&gatewayBackend{sets: messagingv1connect.NewSubscriptionSetServiceClient(ts.Client(), ts.URL)}, 5*time.Second)
	for _, mode := range []string{"direct", "gateway"} {
		for _, width := range []uint32{8, 1} {
			func() {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				client := c
				if mode == "gateway" {
					client = gateway
				}
				var members []SubscriptionMember
				for i := range 9 {
					sub := Subscription{TopicID: "jobs", Partition: uint32(i), Group: "worker", Consumer: "owner", MaxInFlight: 1}
					info, err := space.Inspect(ctx, sub)
					must(err)
					sub.ClusterIncarnation, sub.Generation, sub.ExpectedAssignmentEpoch = info.Incarnation, info.Generation, &info.Epoch
					members = append(members, SubscriptionMember{space.Name(), sub, 1, 328192})
				}
				set, err := client.SubscribeMany(ctx, members, SubscriptionLimits{width, 4 << 20, width})
				must(err)
				defer set.Close()
				ready := map[int]bool{}
				frames := 0
				for len(ready) < 9 {
					f, err := set.Receive()
					must(err)
					must(f.Err)
					if len(f.Delivery.Events) > 0 {
						t.Fatal("unexpected replay")
					}
					ready[f.Index] = true
					f.Release()
					frames++
				}
				if marker := os.Getenv("HITCH_MOVE_MARKER"); marker != "" && mode == "direct" && width == 8 {
					must(os.WriteFile(marker+"/open", []byte("ok"), 0600))
					for {
						if _, e := os.Stat(marker + "/balanced"); e == nil {
							break
						}
						must(ctx.Err())
						time.Sleep(50 * time.Millisecond)
					}
				}
				time.Sleep(250 * time.Millisecond)
				runtime.GC()
				var mem runtime.MemStats
				runtime.ReadMemStats(&mem)
				start := time.Now()
				var key []byte
				for i := 0; ; i++ {
					key = []byte(fmt.Sprint(i))
					sum := sha256.Sum256(key)
					if binary.BigEndian.Uint32(sum[:4])%9 == 8 {
						break
					}
				}
				payload := fmt.Sprintf("%s-%d", mode, width)
				msg := &Publication{TopicId: "jobs", Key: key, Payload: []byte(payload)}
				req, err := space.PreparePublish(ctx, msg)
				must(err)
				result, err := space.Publish(ctx, req.OperationId, msg)
				must(err)
				if result.GetApplied() == nil {
					t.Fatal(result)
				}
				for {
					f, err := set.Receive()
					must(err)
					must(f.Err)
					d := f.Delivery
					if len(d.Events) == 0 {
						f.Release()
						frames++
						continue
					}
					if f.Index != 8 || string(d.Events[0].Publication.Payload) != payload {
						t.Fatal("wrong publication")
					}
					t.Logf("%s width %d ready frames %d, resident goroutines %d heap %d, publish to ninth receive %v", mode, width, frames, runtime.NumGoroutine(), mem.HeapAlloc, time.Since(start))
					_, err = space.Ack(ctx, members[8].Subscription, d.AckToken)
					must(err)
					f.Release()
					break
				}
			}()
		}
	}
}
