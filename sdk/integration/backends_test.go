package integration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/proto"
)

// Run the same binary on the Compose network. Each mode uses independent
// credentials and the same two-shard data path. No Store address reaches
// the Gateway constructor.
func TestBackendConformance(t *testing.T) {
	dir := os.Getenv("HITCH_BACKEND_PKI")
	if dir == "" {
		t.Skip("run on the two-Gateway Compose network with HITCH_BACKEND_PKI")
	}
	roots := loadRoots(t, dir)
	cred := func(role string) sdk.Credentials {
		return sdk.Credentials{Certificate: loadCertificate(t, filepath.Join(dir, role)), RootCAs: roots}
	}
	seeds := []sdk.SeedStore{{StoreID: 1, Origin: "https://store-1:8443"}, {StoreID: 2, Origin: "https://store-2:8443"}, {StoreID: 3, Origin: "https://store-3:8443"}}
	for _, mode := range []string{"direct", "gateway"} {
		t.Run(mode, func(t *testing.T) {
			role, principal := "coordinator", "test-coordinator"
			if mode == "gateway" {
				role, principal = "client", "test-client"
			}
			open := func(c sdk.Credentials, endpoint string) *sdk.Client {
				t.Helper()
				if mode == "gateway" {
					return newGatewayClient(t, roots, c.Certificate, endpoint)
				}
				client, err := sdk.NewDirectClient(sdk.DirectConfig{SeedStores: seeds, Credentials: c})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(client.Close)
				return client
			}
			operator := func(c sdk.Credentials) (*sdk.MessagingAdmin, error) {
				if mode == "gateway" {
					return sdk.NewGatewayMessagingAdmin(sdk.GatewayConfig{Endpoint: "https://gateway-2:8443", Credentials: c})
				}
				return sdk.NewDirectMessagingAdmin(sdk.DirectConfig{SeedStores: seeds, Credentials: c})
			}
			data, outsider := cred(role), cred("other-"+role)
			client := open(data, "https://gateway-1:8443")
			other := open(data, "https://gateway-2:8443")
			limited := open(outsider, "https://gateway-2:8443")
			if invalid, err := operator(data); err == nil {
				invalid.Close()
				t.Fatal("data certificate accepted for Group administration")
			}
			admin, err := operator(cred("operator"))
			if err != nil {
				t.Fatal(err)
			}
			defer admin.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			defer cancel()
			if err = client.UpdateCredentials(outsider); err == nil {
				t.Fatal("credential rotation changed the authenticated principal")
			}
			mismatched := data
			mismatched.Certificate.PrivateKey = outsider.Certificate.PrivateKey
			if err = client.UpdateCredentials(mismatched); err == nil {
				t.Fatal("accepted a private key from a different principal")
			}
			if err = client.Ping(ctx); err != nil {
				t.Fatalf("failed credential rotation broke the original client: %v", err)
			}
			space, peer := keyspace(t, client, "default"), keyspace(t, other, "default")
			stranger := keyspace(t, limited, "default")
			tag := fmt.Sprintf("%s-%d", mode, time.Now().UnixNano())
			left, right := append([]byte{0x11}, tag...), append([]byte{0xf1}, tag...)
			unauthorized := keyspace(t, client, "forbidden")
			if _, err := unauthorized.Get(ctx, &sdk.GetRequest{Key: left}); !errors.Is(err, sdk.ErrPermissionDenied) {
				t.Fatalf("unauthorized read: %v", err)
			}
			if _, err := unauthorized.BatchGetKeys(ctx, [][]byte{left, right}); !errors.Is(err, sdk.ErrPermissionDenied) {
				t.Fatalf("unauthorized independent read: %v", err)
			}
			exerciseBatchGuards(t, ctx, space, peer, tag)
			for _, keys := range [][][]byte{{left}, {left, right}} {
				q := &sdk.ApplyRequest{}
				for _, k := range keys {
					q.Mutations = append(q.Mutations, sdk.PutMutation(k, []byte(tag)))
				}
				if len(keys) == 2 {
					if _, err := space.ApplySingleShard(ctx, q); !errors.Is(err, sdk.ErrCrossShard) {
						t.Fatalf("strict 1PC: %v", err)
					}
				}
				prepared, err := space.PrepareApply(ctx, q)
				if err != nil {
					t.Fatal(err)
				}
				applied, err := peer.Apply(ctx, prepared)
				if err != nil || applied.GetApplied() == nil {
					t.Fatalf("prepared apply: %v %v", applied, err)
				}
				lookup, err := space.LookupApply(ctx, prepared)
				if err != nil || !proto.Equal(applied, lookup) {
					t.Fatalf("lookup: %v %v", lookup, err)
				}
				repeated, err := peer.Apply(ctx, prepared)
				if err != nil || !proto.Equal(repeated, applied) {
					t.Fatalf("replay: %v %v", repeated, err)
				}
			}
			snap, err := space.OpenSnapshot(ctx, 20*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer snap.Close(ctx)
			put(t, ctx, peer, left, []byte("updated"))
			records, err := snap.BatchGet(ctx, &sdk.BatchGetRequest{Keys: [][]byte{left, right, left}})
			if err != nil || len(records.Results) != 3 || string(records.Results[0].Record.Value) != tag {
				t.Fatalf("snapshot batch: %v %v", records, err)
			}
			page, err := snap.Scan(ctx, &sdk.ScanRequest{Range: &sdk.KeyRange{Start: left}, Limit: 1})
			if err != nil || len(page.NextPageToken) == 0 {
				t.Fatalf("snapshot scan: %v %v", page, err)
			}
			if _, err = snap.Scan(ctx, &sdk.ScanRequest{Range: &sdk.KeyRange{Start: left}, Limit: 1, PageToken: page.NextPageToken}); err != nil {
				t.Fatal(err)
			}
			if err = snap.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err = snap.Get(ctx, &sdk.GetRequest{Key: left}); !errors.Is(err, sdk.ErrSnapshotExpired) {
				t.Fatal(err)
			}
			raw, err := space.GetRaw(ctx, &sdk.GetRequest{Key: left})
			if err != nil {
				t.Fatal(err)
			}
			var decoded sdk.GetResponse
			if err = proto.Unmarshal(raw.Bytes(), &decoded); err != nil || !bytes.Equal(decoded.GetRecord().GetValue(), []byte("updated")) {
				t.Fatalf("raw get: %v", err)
			}
			raw.Release()
			raw.Release()
			if _, err = space.RetryCAS(ctx, sdk.CASOptions{}, func(ctx context.Context, i int) (*sdk.ApplyRequest, error) {
				return &sdk.ApplyRequest{Checks: []*sdk.Check{sdk.CheckRevision(left, decoded.Record.Revision)}, Mutations: []*sdk.Mutation{sdk.PutMutation(left, bytes.Repeat([]byte("x"), 512<<10))}}, nil
			}); err != nil {
				t.Fatal(err)
			}
			if got := space.BulkGet(ctx, [][]byte{left, right}); got[0].Err != nil || got[1].Err != nil || len(got[0].Response.Record.Value) != 512<<10 {
				t.Fatalf("bulk: %v", got)
			}
			exerciseDirectMultiShardBatchGetKeys(t, space)
			t.Run("concurrent-apply", func(t *testing.T) {
				exerciseConcurrentApply(t, ctx, space, peer, tag)
			})
			t.Run("group", func(t *testing.T) {
				exerciseGroup(t, ctx, space, peer, stranger, admin, principal, tag)
			})
		})
	}
}

// Exercise the first guarded write from a different client. A point read of
// the target between BatchGet and Apply could mask a leftover intent.
func exerciseBatchGuards(t *testing.T, ctx context.Context, reader, writer *sdk.Keyspace, tag string) {
	t.Helper()
	key := func(prefix byte) []byte { return append([]byte{prefix}, tag...) }
	a, b, c, d := key(1), key(2), key(0x81), key(0x82)
	for _, k := range [][]byte{a, b, c, d} {
		put(t, ctx, writer, k, []byte("initial"))
	}
	for _, keys := range [][][]byte{{a, b, c}, {a, c, b, d}} {
		for _, independent := range []bool{false, true} {
			var rows []*sdk.BatchGetResult
			var err error
			if independent {
				rows, err = reader.BatchGetKeys(ctx, keys)
			} else {
				var batch *sdk.BatchGetResponse
				batch, err = reader.BatchGet(ctx, &sdk.BatchGetRequest{Keys: keys})
				rows = batch.GetResults()
			}
			if err != nil || len(rows) != len(keys) {
				t.Fatalf("batch read failed: %v, %d rows", err, len(rows))
			}
			for i, k := range keys {
				if !bytes.Equal(k, b) && !bytes.Equal(k, c) {
					continue
				}
				guard := &sdk.ApplyRequest{
					Checks:    []*sdk.Check{sdk.CheckRevision(k, rows[i].GetRecord().GetRevision())},
					Mutations: []*sdk.Mutation{sdk.PutMutation(k, []byte("updated"))},
				}
				if out, err := writer.Apply(ctx, guard); err != nil || out.GetApplied() == nil {
					t.Fatalf("first Apply after %d keys (independent=%t) on %x: %v, %v", len(keys), independent, k, out, err)
				}
				if out, err := writer.Apply(ctx, guard); err != nil || out.GetConditionFailed() == nil {
					t.Fatalf("stale revision on %x: %v, %v", k, out, err)
				}
			}
		}
	}
}

func exerciseGroup(t *testing.T, ctx context.Context, s, peer, stranger *sdk.Keyspace, admin *sdk.MessagingAdmin, principal, group string) {
	t.Helper()
	topic := &sdk.ClusterTopicPartition{Keyspace: s.Name(), TopicId: "events"}
	state, err := admin.Inspect(ctx, topic, group)
	if err != nil {
		t.Fatal(err)
	}
	_, err = admin.Control(ctx, &sdk.ClusterControlRequest{
		Topic: topic, Group: group, ExpectedIncarnation: state.Incarnation, ExpectedRevision: state.Revision,
		Reason: "conformance", Action: sdk.ClusterControlAction_CONTROL_ACTION_CREATE,
		Start:  &sdk.ClusterControlRequest_Latest{Latest: true},
		Policy: &sdk.ClusterSubscriptionPolicy{Protected: true, Principals: []string{principal}, MaxNacks: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	sub := sdk.Subscription{TopicID: topic.TopicId, Group: group, Consumer: "worker"}
	state, err = s.Inspect(ctx, sub)
	if err != nil {
		t.Fatal(err)
	}
	sub.Generation, sub.ClusterIncarnation = state.Generation, state.Incarnation
	p := &sdk.Publication{TopicId: topic.TopicId, Key: []byte(group), Payload: []byte("message")}
	// Cover the transactional publication path on both backends. The
	// subsequent lease and reassignment tests use standalone Publish.
	prepared, err := s.PrepareApply(ctx, &sdk.ApplyRequest{
		Mutations:    []*sdk.Mutation{sdk.PutMutation(p.Key, []byte("committed"))},
		Publications: []*sdk.Publication{p},
	})
	if err != nil {
		t.Fatal(err)
	}
	if out, err := peer.Apply(ctx, prepared); err != nil || out.GetApplied() == nil {
		t.Fatalf("apply with publication: %v %v", out, err)
	}
	flashlightRecord(t, ctx, s, p.Key, []byte("committed"))
	d := receiveEvent(t, ctx, s, sub)
	if !proto.Equal(d.Events[0].Publication, p) {
		t.Fatalf("unexpected publication: %v", d.Events[0])
	}
	exerciseMessagingDenials(t, ctx, stranger, s, sub, d)
	if _, err = peer.Nack(ctx, sub, d.AckToken, "retry"); err != nil {
		t.Fatal(err)
	}
	retry := receiveEvent(t, ctx, peer, sub)
	if !bytes.Equal(d.Events[0].EventId, retry.Events[0].EventId) || bytes.Equal(d.AckToken, retry.AckToken) {
		t.Fatal("incorrect redelivery")
	}
	anchor := sdk.TopicAnchor(topic)
	effects := &sdk.ApplyRequest{Mutations: []*sdk.Mutation{sdk.PutMutation(anchor, []byte(group))}}
	for range 2 {
		if next, err := s.AckWithEffects(ctx, sub, retry.AckToken, effects); err != nil || next <= retry.Events[0].Offset {
			t.Fatalf("effects: %d %v", next, err)
		}
	}
	flashlightRecord(t, ctx, peer, anchor, []byte(group))
	if !t.Run("assignment-release", func(t *testing.T) {
		exerciseAssignmentRelease(t, ctx, s, peer, stranger, sub)
	}) {
		return
	}
	if !t.Run("lease-and-reconnect", func(t *testing.T) {
		exerciseLease(t, ctx, s, peer, sub)
	}) {
		return
	}
	if !t.Run("reassignment", func(t *testing.T) {
		exerciseReassignment(t, ctx, s, stranger, admin, topic, sub)
	}) {
		return
	}
	// A protected test Group must not pin future messages in a reused fixture.
	state, err = s.Inspect(ctx, sub)
	if err != nil || state.NextOffset != state.EndOffset || state.OutstandingRanges != 0 {
		t.Fatalf("Group not drained: %v %v", state, err)
	}
	_, err = admin.Control(ctx, &sdk.ClusterControlRequest{
		Topic: topic, Group: group, ExpectedIncarnation: state.Incarnation, ExpectedRevision: state.Revision,
		ExpectedNext: &state.NextOffset, ReleaseProtection: true,
		Action: sdk.ClusterControlAction_CONTROL_ACTION_DELETE, Reason: "conformance complete",
	})
	if err != nil {
		t.Fatal(err)
	}
}
