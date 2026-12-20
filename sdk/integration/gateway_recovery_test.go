package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/proto"
)

// The proxy drops a confirmed response. Only the saved request crosses to
// the second Gateway. A fresh caller has no in-memory route or txn state.
func TestGatewayPreparedRecovery(t *testing.T) {
	f := releaseFixtureFor(t)
	dir := filepath.Dir(f.env)
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	app := keyspace(t, newGatewayClient(t, f.roots, f.client, f.origins[0]), "default")
	peer := keyspace(t, newGatewayClient(t, f.roots, f.client, f.origins[1]), "default")
	otherCert := loadCertificate(t, filepath.Join(dir, "other-client"))
	other := keyspace(t, newGatewayClient(t, f.roots, otherCert, f.origins[1]), "default")
	first := rawClient(t, f.roots, f.client, f.origins[0])
	second := rawClient(t, f.roots, f.client, f.origins[1])
	stranger := rawClient(t, f.roots, otherCert, f.origins[1])
	for _, cross := range []bool{false, true} {
		change := f.pair("save", 1, cross)
		if cross {
			change = f.pair("distributed", 2, true)
		}
		saved, err := app.PrepareApply(ctx, change.request())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := other.Apply(ctx, saved); !errors.Is(err, sdk.ErrPermissionDenied) {
			t.Fatalf("other principal submitted the operation: %v", err)
		}
		if _, err := other.LookupApply(ctx, saved); !errors.Is(err, sdk.ErrPermissionDenied) {
			t.Fatalf("other principal looked up the operation: %v", err)
		}
		altered := proto.CloneOf(saved)
		altered.OperationId[8] ^= 1
		if _, err := app.Apply(ctx, altered); !errors.Is(err, sdk.ErrPermissionDenied) {
			t.Fatalf("altered timestamp accepted: %v", err)
		}
		drop := &responseDropGateway{upstream: first, commit: true}
		_, handler := kvv1connect.NewKVServiceHandler(drop)
		server := httptest.NewUnstartedServer(handler)
		server.EnableHTTP2 = true
		server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: f.roots, Certificates: []tls.Certificate{loadCertificate(t, filepath.Join(dir, "gateway-1"))}}
		server.StartTLS()
		t.Cleanup(server.Close)
		lost := keyspace(t, newGatewayClient(t, f.roots, f.client, server.URL, f.origins[1]), "default")
		_, err = lost.Apply(ctx, saved)
		if !errors.Is(err, sdk.ErrUnknownCommit) || drop.calls.Load() != 1 || drop.forwards.Load() != 1 {
			t.Fatalf("dropped reply: %v, calls=%d", err, drop.calls.Load())
		}
		confirmed, err := peer.LookupApply(ctx, saved)
		if err != nil || confirmed.GetApplied() == nil {
			t.Fatalf("outcome: %v, %v", confirmed, err)
		}
		replay, err := peer.Apply(ctx, saved)
		if err != nil || !proto.Equal(confirmed, replay) {
			t.Fatalf("replay: %v, %v", replay, err)
		}
	}
	key := []byte("snapshot/" + f.nonce)
	put(t, ctx, app, key, []byte("before"))
	opened, err := first.OpenSnapshot(ctx, connect.NewRequest(&kv.OpenSnapshotRequest{Keyspace: "default", TtlMs: 20000}))
	if err != nil {
		t.Fatal(err)
	}
	put(t, ctx, app, key, []byte("after"))
	read := &kv.ReadSnapshotRequest{Token: opened.Msg.Token, Operation: &kv.ReadSnapshotRequest_Get{Get: &kv.GetRequest{Keyspace: "default", Key: key}}}
	closeReq := &kv.CloseSnapshotRequest{Keyspace: "default", Token: opened.Msg.Token}
	if _, err := stranger.ReadSnapshot(ctx, connect.NewRequest(read)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("read by stranger: %v", err)
	}
	if _, err := stranger.CloseSnapshot(ctx, connect.NewRequest(closeReq)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("close by stranger: %v", err)
	}
	r, err := second.ReadSnapshot(ctx, connect.NewRequest(read))
	if err != nil || !bytes.Equal(r.Msg.GetGet().GetRecord().GetValue(), []byte("before")) {
		t.Fatalf("cross-instance read: %v %v", r, err)
	}
	if _, err = second.CloseSnapshot(ctx, connect.NewRequest(closeReq)); err != nil {
		t.Fatal(err)
	}
	if _, err = first.ReadSnapshot(ctx, connect.NewRequest(read)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("revived released lease: %v", err)
	}
}
