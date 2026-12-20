package identity

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/url"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/sdk"
)

func TestParseGrantsRejectsAmbiguousMappings(t *testing.T) {
	const client = `{"role":"client","id":"worker","keyspaces":["default"],"cert_file":"coordinator.pem","key_file":"coordinator.key"}`
	const operator = `{"role":"operator","id":"worker","keyspaces":["default"],"cert_file":"operator.pem","key_file":"operator.key"}`
	list := "[" + operator + "," + client + "]"
	grants, err := ParseGrants(list)
	if err != nil || len(grants) != 2 || grants[0].Role != "client" || grants[1].Role != "operator" {
		t.Fatalf("grants %v, %v", grants, err)
	}
	for _, bad := range []string{"", "null", "[]", list + " null", "[" + operator + "]", "[" + client + "," + client + "]",
		strings.Replace(list, "client", "coordinator", 1),
		strings.Replace(list, `"default"`, `"default","default"`, 1),
		strings.Replace(list, `"default"`, `"*"`, 1),
		strings.Replace(list, `"worker"`, `"../worker"`, 1),
		strings.Replace(list, `"id":`, `"extra":true,"id":`, 1),
		strings.Replace(list, `"operator.key"`, `""`, 1),
	} {
		if _, err := ParseGrants(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestPrincipalRequiresCurrentTrustRoleAndKeyspace(t *testing.T) {
	now := time.Now()
	anchor := &x509.Certificate{Raw: []byte("current"), IsCA: true, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour)}
	state := func(role, id string) *tls.ConnectionState {
		leaf := &x509.Certificate{URIs: []*url.URL{{Scheme: "hitch", Host: role, Path: "/" + id}}, NotBefore: anchor.NotBefore, NotAfter: anchor.NotAfter}
		return &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{leaf, anchor}}}
	}
	keys := map[string]bool{"default": true}
	key := bytes.Repeat([]byte{1}, 32)
	client, admin := new(sdk.Client), new(sdk.MessagingAdmin)
	streams, drain := context.WithCancel(t.Context())
	set := &credentialSet{streams: streams, drain: drain, anchors: [][]byte{anchor.Raw}, principals: map[peer]*principal{
		{"client", "worker"}:   {keyspaces: keys, client: client, signingKey: key},
		{"operator", "worker"}: {keyspaces: keys, admin: admin},
	}}
	set.refs.Store(1)
	creds := new(Credentials)
	creds.active.Store(set)
	denied := func(err error) {
		t.Helper()
		if connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Fatalf("expected permission denied, got %v", err)
		}
	}
	for _, unauthorized := range []*tls.ConnectionState{nil, state("coordinator", "worker"), state("operator", "worker"), state("client", "other")} {
		_, _, err := creds.Authenticate(t.Context(), unauthorized, "client", false)
		denied(err)
	}
	expired := state("client", "worker")
	expired.VerifiedChains[0][0].NotAfter = now.Add(-time.Minute)
	_, _, err := creds.Authenticate(t.Context(), expired, "client", false)
	denied(err)
	stale := state("client", "worker")
	stale.VerifiedChains[0][1] = &x509.Certificate{Raw: []byte("retired"), NotBefore: anchor.NotBefore, NotAfter: anchor.NotAfter}
	_, _, err = creds.Authenticate(t.Context(), stale, "client", false)
	denied(err)
	ctx, release, err := creds.Authenticate(t.Context(), state("client", "worker"), "client", false)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := Client(ctx, "default"); err != nil || got != client || !bytes.Equal(SigningKey(ctx), key) {
		t.Fatal("incorrect client or signing authority", err)
	}
	_, err = Client(ctx, "private")
	denied(err)
	_, err = Admin(ctx, "default")
	denied(err)
	ops, releaseOps, err := creds.Authenticate(t.Context(), state("operator", "worker"), "operator", false)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := Admin(ops, "default"); err != nil || got != admin || SigningKey(ops) != nil {
		t.Fatal("incorrect admin authority", err)
	}
	_, err = Admin(ops, "private")
	denied(err)
	_, err = Client(ops, "default")
	denied(err)
	peerState := state("client", "worker")
	peerState.VerifiedChains[0][0].NotAfter = anchor.NotAfter.Add(time.Hour)
	subscription, end, err := creds.Authenticate(t.Context(), peerState, "client", true)
	if err != nil {
		t.Fatal(err)
	}
	if deadline, ok := subscription.Deadline(); !ok || !deadline.Equal(anchor.NotAfter) {
		t.Fatalf("stream deadline = %v, want earliest chain expiry %v", deadline, anchor.NotAfter)
	}
	creds.Close()
	select {
	case <-subscription.Done():
		if got := context.Cause(subscription); got != sdk.ErrUnavailable {
			t.Fatalf("subscription drain cause = %v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("subscription remained pinned to retiring credentials")
	}
	if ctx.Err() != nil {
		t.Fatal("drain canceled in-flight unary work")
	}
	end()
	if set.refs.Load() != 2 {
		t.Fatalf("outstanding generation references = %d", set.refs.Load())
	}
	_, _, err = creds.Authenticate(t.Context(), state("client", "worker"), "client", false)
	denied(err)
	release()
	releaseOps()
	if set.refs.Load() != 0 {
		t.Fatalf("leaked credentials after draining: %d", set.refs.Load())
	}
}
