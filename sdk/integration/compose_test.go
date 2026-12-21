package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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
	client := newGatewayClient(t, roots, clientCertificate, origins...)
	maxKeyspace := strings.Repeat("z", 64)
	left := keyspace(t, client, sdk.DefaultKeyspace)
	right := keyspace(t, client, maxKeyspace)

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
	if rows, err := left.BatchGet(ctx, &kv.BatchGetRequest{Keys: [][]byte{{0x7f}, boundaryKey}}); err != nil || len(rows.GetResults()) != 2 {
		t.Fatalf("cross-shard BatchGet = %v", err)
	}
	page, err := left.Scan(ctx, &kv.ScanRequest{})
	if err != nil || len(page.Records) != 0 || len(page.NextPageToken) == 0 {
		t.Fatalf("first empty shard page = %v, %v", page, err)
	}
	fresh := keyspace(t, newGatewayClient(t, roots, clientCertificate, origins[1]), sdk.DefaultKeyspace)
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
	// The empty left page can still receive a record at 00. Validate that
	// its guard fences a write on the right shard after such an insertion.
	rs := sdk.NewReadSet()
	rows, err := rs.ObserveRange(ctx, left, nil)
	if err != nil || len(rows) != 1 || rs.Len() != 2 {
		t.Fatalf("guarded scan across empty first shard = %v, %v, %v", rows, rs.Checks(), err)
	}
	put(t, ctx, fresh, []byte{0}, []byte("insert"))
	rejected, err := left.Apply(ctx, rs.ApplyRequest(sdk.PutMutation(boundaryKey, []byte("forbidden"))))
	if err != nil || rejected.GetConditionFailed() == nil {
		t.Fatalf("insertion into guarded gap was not detected: %v, %v", rejected, err)
	}

	put(t, ctx, left, boundaryKey, []byte("changed"))
	if _, err := left.Get(ctx, &kv.GetRequest{Key: boundaryKey, ReadView: empty.ReadView}); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("stale read view = %v", err)
	}

	prefixKeyspaces := []string{"a", "a-", "a.", "a/", "a0", "app", "app2"}
	binaryKeys := [][]byte{{0x00}, {0x00, 0xff}, {0xff}}
	for _, ks := range prefixKeyspaces {
		space := keyspace(t, client, ks)
		for _, k := range binaryKeys {
			put(t, ctx, space, k, []byte(ks+":"+fmt.Sprintf("%x", k)))
		}
	}
	for _, ks := range prefixKeyspaces {
		space := keyspace(t, client, ks)
		scanned, err := space.Scan(ctx, &kv.ScanRequest{})
		if err != nil || len(scanned.GetRecords()) != len(binaryKeys) || len(scanned.GetNextPageToken()) != 0 {
			t.Fatalf("Scan(%q) = %v, %v", ks, scanned, err)
		}
		for i, k := range binaryKeys {
			want := ks + ":" + fmt.Sprintf("%x", k)
			if !bytes.Equal(scanned.Records[i].Key, k) || string(scanned.Records[i].Value) != want {
				t.Fatalf("Scan(%q)[%d] = (%x, %q), want (%x, %q)", ks, i, scanned.Records[i].Key, scanned.Records[i].Value, k, want)
			}
		}
	}

	raw := rawClient(t, roots, clientCertificate, origins[0])
	_, getErr := raw.Get(ctx, connect.NewRequest(&kv.GetRequest{Key: boundaryKey}))
	_, batchErr := raw.BatchGet(ctx, connect.NewRequest(&kv.BatchGetRequest{Keys: [][]byte{boundaryKey}}))
	_, scanErr := raw.Scan(ctx, connect.NewRequest(&kv.ScanRequest{}))
	_, applyErr := raw.Apply(ctx, connect.NewRequest(&kv.ApplyRequest{}))
	_, invalidErr := raw.Get(ctx, connect.NewRequest(&kv.GetRequest{Keyspace: "bad:colon", Key: boundaryKey}))
	for _, err := range []error{getErr, batchErr, scanErr, applyErr, invalidErr} {
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("invalid Keyspace returned %v", err)
		}
	}
	coordinatorCert := loadCertificate(t, filepath.Join(filepath.Dir(env), "coordinator"))
	misplaced := rawClient(t, roots, coordinatorCert, origins[0])
	if _, err := misplaced.Get(ctx, connect.NewRequest(&kv.GetRequest{Keyspace: sdk.DefaultKeyspace, Key: boundaryKey})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("coordinator identity on a public procedure returned %v", err)
	}

	compose(t, env, "kill", "gateway-1")
	t.Cleanup(func() { compose(t, env, "start", "gateway-1") })
	failover := keyspace(t, newGatewayClient(t, roots, clientCertificate, origins...), maxKeyspace)
	witness, err := failover.Get(ctx, &kv.GetRequest{Key: boundaryKey})
	if err != nil || string(witness.GetRecord().GetValue()) != "separate namespace" {
		t.Fatalf("read after Gateway loss = %v, %v", witness, err)
	}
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

func keyspace(t *testing.T, client *sdk.Client, name string) *sdk.Keyspace {
	t.Helper()
	space, err := client.Keyspace(name)
	if err != nil {
		t.Fatal(err)
	}
	return space
}

func put(t *testing.T, ctx context.Context, space kvKeyspace, key, value []byte) {
	t.Helper()
	response, err := space.Apply(ctx, &kv.ApplyRequest{Mutations: []*kv.Mutation{{Key: key, Operation: &kv.Mutation_PutValue{PutValue: value}}}})
	if err != nil || response.GetApplied() == nil {
		t.Fatalf("Apply(%x) = %v, %v", key, response, err)
	}
}

func waitGet(t *testing.T, ctx context.Context, space kvKeyspace, key []byte) {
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
	t.Fatalf("KV endpoint did not become ready: %v", err)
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
