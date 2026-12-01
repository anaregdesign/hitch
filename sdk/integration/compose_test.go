package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"github.com/anaregdesign/hitch/sdk"
)

func TestGatewayCompose(t *testing.T) {
	env := os.Getenv("HITCH_COMPOSE_FIXTURE_ENV")
	if env == "" {
		t.Skip("set HITCH_COMPOSE_FIXTURE_ENV to the running Compose fixture's environment file")
	}
	origins := []string{"https://localhost:18451", "https://localhost:18452"}
	roots := loadRoots(t, filepath.Dir(env))
	clientCertificate := loadCertificate(t, filepath.Join(filepath.Dir(env), "client"))
	client := newClient(t, roots, clientCertificate, origins...)
	left := keyspace(t, client, 1)
	right := keyspace(t, client, math.MaxUint32)

	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	boundaryKey := []byte{0x80}
	waitGet(t, ctx, left, boundaryKey)
	put(t, ctx, left, boundaryKey, nil)
	put(t, ctx, right, boundaryKey, []byte("separate namespace"))
	empty, err := left.Get(ctx, &kv.GetRequest{Key: boundaryKey})
	if err != nil || empty.Record == nil || len(empty.Record.Value) != 0 || len(empty.ReadView) == 0 {
		t.Fatalf("empty value read = %v, %v", empty, err)
	}
	batch, err := left.BatchGet(ctx, &kv.BatchGetRequest{
		Keys: [][]byte{boundaryKey, {0x81}, boundaryKey}, ReadView: empty.ReadView,
	})
	if err != nil || len(batch.GetResults()) != 3 || batch.Results[0].Record == nil ||
		batch.Results[1].Record != nil || batch.Results[2].Record == nil {
		t.Fatalf("batch duplicates and miss = %v, %v", batch, err)
	}
	if _, err := left.BatchGet(ctx, &kv.BatchGetRequest{Keys: [][]byte{{0x7f}, boundaryKey}}); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("cross-shard BatchGet = %v", err)
	}
	page, err := left.Scan(ctx, &kv.ScanRequest{})
	if err != nil || len(page.Records) != 0 || len(page.NextPageToken) == 0 {
		t.Fatalf("first empty shard page = %v, %v", page, err)
	}
	fresh := keyspace(t, newClient(t, roots, clientCertificate, origins[1]), 1)
	resumed, err := fresh.Scan(ctx, &kv.ScanRequest{PageToken: page.NextPageToken})
	if err != nil || len(resumed.Records) != 1 || !bytes.Equal(resumed.Records[0].Key, boundaryKey) || len(resumed.NextPageToken) != 0 {
		t.Fatalf("page on second Gateway = %v, %v", resumed, err)
	}
	if _, err := right.Scan(ctx, &kv.ScanRequest{PageToken: page.NextPageToken}); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("cross-Keyspace token = %v", err)
	}
	maxPage, err := right.Scan(ctx, &kv.ScanRequest{})
	if err != nil || len(maxPage.GetRecords()) != 1 || string(maxPage.Records[0].Value) != "separate namespace" || len(maxPage.NextPageToken) != 0 {
		t.Fatalf("max Keyspace page = %v, %v", maxPage, err)
	}
	put(t, ctx, left, boundaryKey, []byte("changed"))
	if _, err := left.Get(ctx, &kv.GetRequest{Key: boundaryKey, ReadView: empty.ReadView}); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("stale read view = %v", err)
	}

	raw := rawClient(t, roots, clientCertificate, origins[0])
	_, getErr := raw.Get(ctx, connect.NewRequest(&kv.GetRequest{Key: boundaryKey}))
	_, batchErr := raw.BatchGet(ctx, connect.NewRequest(&kv.BatchGetRequest{Keys: [][]byte{boundaryKey}}))
	_, scanErr := raw.Scan(ctx, connect.NewRequest(&kv.ScanRequest{}))
	_, applyErr := raw.Apply(ctx, connect.NewRequest(&kv.ApplyRequest{}))
	for _, err := range []error{getErr, batchErr, scanErr, applyErr} {
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("zero Keyspace returned %v", err)
		}
	}
	gatewayCert := loadCertificate(t, filepath.Join(filepath.Dir(env), "gateway"))
	misplaced := rawClient(t, roots, gatewayCert, origins[0])
	if _, err := misplaced.Get(ctx, connect.NewRequest(&kv.GetRequest{KeyspaceId: 1, Key: boundaryKey})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("Gateway identity on a public procedure returned %v", err)
	}

	compose(t, env, "kill", "gateway-1")
	t.Cleanup(func() { compose(t, env, "start", "gateway-1") })
	failover := keyspace(t, newClient(t, roots, clientCertificate, origins...), math.MaxUint32)
	witness, err := failover.Get(ctx, &kv.GetRequest{Key: boundaryKey})
	if err != nil || string(witness.GetRecord().GetValue()) != "separate namespace" {
		t.Fatalf("read after Gateway loss = %v, %v", witness, err)
	}
}

func newClient(t *testing.T, roots *x509.CertPool, certificate tls.Certificate, origins ...string) *sdk.Client {
	t.Helper()
	client, err := sdk.NewClient(sdk.Config{Origins: origins, Certificate: certificate, RootCAs: roots, AttemptTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.CloseIdleConnections)
	return client
}

func rawClient(t *testing.T, roots *x509.CertPool, certificate tls.Certificate, origin string) kvv1connect.KVServiceClient {
	t.Helper()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, Certificates: []tls.Certificate{certificate}}
	t.Cleanup(transport.CloseIdleConnections)
	return kvv1connect.NewKVServiceClient(&http.Client{Transport: transport}, origin)
}

func loadRoots(t *testing.T, dir string) *x509.CertPool {
	t.Helper()
	pem, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		t.Fatal("no fixture trust anchors")
	}
	return pool
}

func loadCertificate(t *testing.T, dir string) tls.Certificate {
	t.Helper()
	certificate, err := tls.LoadX509KeyPair(filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem"))
	if err != nil {
		t.Fatal(err)
	}
	return certificate
}

func keyspace(t *testing.T, client *sdk.Client, id uint32) *sdk.Keyspace {
	t.Helper()
	space, err := client.Keyspace(id)
	if err != nil {
		t.Fatal(err)
	}
	return space
}

func put(t *testing.T, ctx context.Context, space *sdk.Keyspace, key, value []byte) {
	t.Helper()
	response, err := space.Apply(ctx, &kv.ApplyRequest{Mutations: []*kv.Mutation{{Key: key, Operation: &kv.Mutation_PutValue{PutValue: value}}}})
	if err != nil || response.GetApplied() == nil {
		t.Fatalf("Apply(%x) = %v, %v", key, response, err)
	}
}

func waitGet(t *testing.T, ctx context.Context, space *sdk.Keyspace, key []byte) {
	t.Helper()
	wait, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	var err error
	for wait.Err() == nil {
		_, err = space.Get(wait, &kv.GetRequest{Key: key})
		if err == nil {
			return
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-wait.Done():
		}
	}
	t.Fatalf("Gateway did not become ready: %v", err)
}

func compose(t *testing.T, env string, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	command := exec.CommandContext(ctx, "sh", append([]string{"../../deploy/compose/hitch-compose.sh", env}, args...)...)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatal(fmt.Errorf("docker compose %v: %w\n%s", args, err, output))
	}
}
