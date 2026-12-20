package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/gateway/internal/identity"
	"github.com/anaregdesign/hitch/gateway/internal/metrics"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type fakeClusterStore struct {
	clusterv1connect.UnimplementedPlacementServiceHandler
	clusterv1connect.UnimplementedStoreKVServiceHandler
	incarnation []byte
	origin      string
}

func (f *fakeClusterStore) LookupShard(_ context.Context, _ *connect.Request[cluster.LookupShardRequest]) (*connect.Response[cluster.LookupShardResponse], error) {
	return connect.NewResponse(&cluster.LookupShardResponse{
		Route: &cluster.ShardRoute{
			Target: &cluster.ShardTarget{
				ShardId:            2,
				RangeEpoch:         1,
				MembershipVersion:  1,
				ClusterIncarnation: f.incarnation,
			},
			Range: &cluster.PhysicalKeyRange{
				Start: []byte("0\x00"), // Include the Catalog ping position.
				End:   []byte("secondary\x00"),
			},
			Replicas: []*cluster.ShardReplica{{
				ReplicaId: 1,
				Store:     &cluster.StoreEndpoint{StoreId: 1, Origin: f.origin},
			}},
			LeaderReplicaId: 1,
		},
	}), nil
}

func (f *fakeClusterStore) Get(_ context.Context, req *connect.Request[cluster.GetRequest]) (*connect.Response[cluster.GetResponse], error) {
	if string(req.Msg.Request.Key) == "miss" {
		return connect.NewResponse(&cluster.GetResponse{
			Response: &kv.GetResponse{ReadView: []byte("rv-miss")},
		}), nil
	}
	return connect.NewResponse(&cluster.GetResponse{
		Response: &kv.GetResponse{
			Record:   &kv.Record{Key: req.Msg.Request.Key, Value: []byte("value-ok"), Revision: []byte("rev-1")},
			ReadView: []byte("rv-get"),
		},
	}), nil
}

func (f *fakeClusterStore) BatchGet(_ context.Context, req *connect.Request[cluster.BatchGetRequest]) (*connect.Response[cluster.BatchGetResponse], error) {
	results := make([]*kv.BatchGetResult, len(req.Msg.Request.Keys))
	for i, k := range req.Msg.Request.Keys {
		results[i] = &kv.BatchGetResult{
			Record: &kv.Record{Key: k, Value: append([]byte("b:"), k...), Revision: []byte("rev-b")},
		}
	}
	return connect.NewResponse(&cluster.BatchGetResponse{
		Response: &kv.BatchGetResponse{
			Results:  results,
			ReadView: []byte("rv-batch"),
		},
	}), nil
}

func (f *fakeClusterStore) Scan(_ context.Context, _ *connect.Request[cluster.ScanRequest]) (*connect.Response[cluster.ScanResponse], error) {
	return connect.NewResponse(&cluster.ScanResponse{
		Records: []*kv.Record{
			{Key: []byte("k1"), Value: []byte("v1"), Revision: []byte("r1")},
			{Key: []byte("k2"), Value: []byte("v2"), Revision: []byte("r2")},
		},
		HasMore:  false,
		ReadView: []byte("rv-scan"),
	}), nil
}

type gatewayFixture struct {
	files                   identity.Files
	direct                  sdk.DirectConfig
	client, operator, other sdk.Credentials
	creds                   *identity.Credentials
	observability           *metrics.Metrics
}

func newGatewayFixture(t *testing.T, registerStore func(*http.ServeMux)) *gatewayFixture {
	t.Helper()
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(caCert)

	issue := func(serial int64, rawURI string, usages []x509.ExtKeyUsage) (tls.Certificate, string, string) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		uri, err := url.Parse(rawURI)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: rawURI},
			NotBefore:    now.Add(-time.Hour),
			NotAfter:     now.Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  usages,
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
			URIs:         []*url.URL{uri},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
		certFile := filepath.Join(dir, fmt.Sprintf("cert-%d.pem", serial))
		keyFile := filepath.Join(dir, fmt.Sprintf("key-%d.pem", serial))
		if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
			t.Fatal(err)
		}
		pair, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			t.Fatal(err)
		}
		return pair, certFile, keyFile
	}

	store1Pair, _, _ := issue(2, "hitch://store/1", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth})
	store2Pair, _, _ := issue(3, "hitch://store/2", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth})
	store3Pair, _, _ := issue(4, "hitch://store/3", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth})
	_, gwCert, gwKey := issue(5, "hitch://gateway/gw-1", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	coordinatorPair, coordCert, coordKey := issue(6, "hitch://coordinator/app-1", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	clientPair, _, _ := issue(7, "hitch://client/app-1", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	operatorPair, _, _ := issue(8, "hitch://operator/ops-1", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})

	_, otherCert, otherKey := issue(9, "hitch://coordinator/app-2", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	otherPair, _, _ := issue(10, "hitch://client/app-2", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	_, operatorCert, operatorKey := issue(11, "hitch://operator/ops-1", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})

	fakeStore := &fakeClusterStore{incarnation: bytes.Repeat([]byte{0x42}, 16)}
	storeMux := http.NewServeMux()
	storeMux.Handle(clusterv1connect.NewPlacementServiceHandler(fakeStore))
	storeMux.Handle(clusterv1connect.NewStoreKVServiceHandler(fakeStore))
	if registerStore != nil {
		registerStore(storeMux)
	}
	startStore := func(pair tls.Certificate) *httptest.Server {
		srv := httptest.NewUnstartedServer(storeMux)
		srv.EnableHTTP2 = true
		srv.TLS = &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{pair},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    roots,
			NextProtos:   []string{"h2", "http/1.1"},
		}
		srv.StartTLS()
		t.Cleanup(srv.Close)
		return srv
	}
	store1Srv := startStore(store1Pair)
	store2Srv := startStore(store2Pair)
	store3Srv := startStore(store3Pair)
	fakeStore.origin = store1Srv.URL

	observability := metrics.New()
	signingPath := filepath.Join(dir, "signing-key")
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(signingPath, key, 0600); err != nil {
		t.Fatal(err)
	}
	direct := sdk.DirectConfig{
		SeedStores: []sdk.SeedStore{
			{StoreID: 1, Origin: store1Srv.URL},
			{StoreID: 2, Origin: store2Srv.URL},
			{StoreID: 3, Origin: store3Srv.URL},
		},
		OperationTimeout: 5 * time.Second,
		Observe:          observability.Observe,
	}
	files := identity.Files{
		CertFile: gwCert, KeyFile: gwKey, CAFile: caPath, SigningKeyFile: signingPath,
		Principals: []identity.Grant{
			{Role: "client", ID: "app-1", Keyspaces: []string{"default"}, CertFile: coordCert, KeyFile: coordKey},
			{Role: "client", ID: "app-2", Keyspaces: []string{"default"}, CertFile: otherCert, KeyFile: otherKey},
			{Role: "operator", ID: "ops-1", Keyspaces: []string{"default"}, CertFile: operatorCert, KeyFile: operatorKey},
		},
	}
	creds, err := identity.Load(files, "gw-1", direct)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(creds.Close)

	direct.Credentials = sdk.Credentials{Certificate: coordinatorPair, RootCAs: roots}
	return &gatewayFixture{
		direct: direct, creds: creds, observability: observability, files: files,
		client:   sdk.Credentials{Certificate: clientPair, RootCAs: roots},
		other:    sdk.Credentials{Certificate: otherPair, RootCAs: roots},
		operator: sdk.Credentials{Certificate: operatorPair, RootCAs: roots},
	}
}

func (f *gatewayFixture) serve(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(handler)
	srv.EnableHTTP2 = true
	srv.TLS = f.creds.ServerTLS()
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

func TestGatewayLeanReadFastPathProtoGRPCJSONAndMetrics(t *testing.T) {
	fixture := newGatewayFixture(t, nil)
	observability, creds := fixture.observability, fixture.creds
	clientPair, operatorPair, roots := fixture.client.Certificate, fixture.operator.Certificate, fixture.client.RootCAs
	path, service := sdk.NewGatewayKVHandler(identity.Client, identity.SigningKey,
		connect.WithReadMaxBytes(maxPublicMessageBytes),
		connect.WithSendMaxBytes(maxPublicMessageBytes),
		connect.WithInterceptors(observability),
	)
	gwMux := http.NewServeMux()
	gwMux.Handle(path, requirePrincipal(creds, "client", service, 5*time.Second))
	gwMux.HandleFunc("/metrics", observability.ServeHTTP)

	gwSrv := fixture.serve(t, gwMux)

	clientHTTP := &http.Client{
		Transport: &http.Transport{
			ForceAttemptHTTP2: true,
			TLSClientConfig: &tls.Config{
				MinVersion:   tls.VersionTLS13,
				Certificates: []tls.Certificate{clientPair},
				RootCAs:      roots,
			},
		},
	}

	// 1. Connect binary proto client + gRPC client both exercise the raw read fast path.
	for _, client := range []kvv1connect.KVServiceClient{
		kvv1connect.NewKVServiceClient(clientHTTP, gwSrv.URL),
		kvv1connect.NewKVServiceClient(clientHTTP, gwSrv.URL, connect.WithGRPC()),
	} {
		for _, badKS := range []string{"", "-invalid", "bad space", "bad:colon"} {
			_, badErr := client.Get(t.Context(), connect.NewRequest(&kv.GetRequest{
				Keyspace: badKS,
				Key:      []byte("doc-1"),
			}))
			if connect.CodeOf(badErr) != connect.CodeInvalidArgument {
				t.Fatalf("Get(%q) code = %v, want invalid_argument", badKS, connect.CodeOf(badErr))
			}
		}
		forged := connect.NewRequest(&kv.GetRequest{Keyspace: "private", Key: []byte("doc-1")})
		forged.Header().Set("X-Hitch-Principal", "admin")
		if _, err := client.Get(t.Context(), forged); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Fatalf("forged principal escaped grant: %v", err)
		}
		getResp, err := client.Get(t.Context(), connect.NewRequest(&kv.GetRequest{
			Keyspace: "default",
			Key:      []byte("doc-1"),
		}))
		if err != nil {
			t.Fatalf("Get err = %v", err)
		}
		if string(getResp.Msg.GetRecord().GetValue()) != "value-ok" || string(getResp.Msg.GetReadView()) != "rv-get" {
			t.Fatalf("unexpected Get response: %+v", getResp.Msg)
		}
		missResp, err := client.Get(t.Context(), connect.NewRequest(&kv.GetRequest{
			Keyspace: "default",
			Key:      []byte("miss"),
		}))
		if err != nil || missResp.Msg.GetRecord() != nil || string(missResp.Msg.GetReadView()) != "rv-miss" {
			t.Fatalf("unexpected miss Get response: %+v, err=%v", missResp, err)
		}
		batchResp, err := client.BatchGet(t.Context(), connect.NewRequest(&kv.BatchGetRequest{
			Keyspace: "default",
			Keys:     [][]byte{[]byte("a"), []byte("b")},
		}))
		if err != nil || len(batchResp.Msg.GetResults()) != 2 ||
			string(batchResp.Msg.Results[1].GetRecord().GetValue()) != "b:b" {
			t.Fatalf("unexpected BatchGet response: %+v, err=%v", batchResp, err)
		}
		scanResp, err := client.Scan(t.Context(), connect.NewRequest(&kv.ScanRequest{
			Keyspace: "default",
			Limit:    10,
		}))
		if err != nil || len(scanResp.Msg.GetRecords()) != 2 || string(scanResp.Msg.GetReadView()) != "rv-scan" {
			t.Fatalf("unexpected Scan response: %+v, err=%v", scanResp, err)
		}
	}

	// 2. Small responses are sent uncompressed even when Accept-Encoding: gzip is advertised,
	//    while gzip-compressed requests remain accepted.
	rawReqBytes, err := proto.Marshal(&kv.GetRequest{Keyspace: "default", Key: []byte("doc-1")})
	if err != nil {
		t.Fatal(err)
	}
	var gzBuf bytes.Buffer
	gzWriter := gzip.NewWriter(&gzBuf)
	if _, err := gzWriter.Write(rawReqBytes); err != nil {
		t.Fatal(err)
	}
	if err := gzWriter.Close(); err != nil {
		t.Fatal(err)
	}
	httpReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, gwSrv.URL+kvv1connect.KVServiceGetProcedure, &gzBuf)
	if err != nil {
		t.Fatal(err)
	}
	httpReq.Header.Set("Content-Type", "application/proto")
	httpReq.Header.Set("Content-Encoding", "gzip")
	httpReq.Header.Set("Accept-Encoding", "gzip")
	httpResp, err := clientHTTP.Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	respBody, err := io.ReadAll(httpResp.Body)
	_ = httpResp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if httpResp.StatusCode != http.StatusOK || httpResp.Header.Get("Content-Encoding") != "" {
		t.Fatalf("status=%d Content-Encoding=%q, want 200 uncompressed", httpResp.StatusCode, httpResp.Header.Get("Content-Encoding"))
	}
	var decodedGet kv.GetResponse
	if err := proto.Unmarshal(respBody, &decodedGet); err != nil || string(decodedGet.GetRecord().GetValue()) != "value-ok" {
		t.Fatalf("decoded GetResponse = %+v, err=%v", &decodedGet, err)
	}

	// 3. Content-Type: application/json cleanly falls back to the standard Connect JSON handler.
	jsonPayload, err := protojson.Marshal(&kv.GetRequest{Keyspace: "default", Key: []byte("doc-1")})
	if err != nil {
		t.Fatal(err)
	}
	jsonReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, gwSrv.URL+kvv1connect.KVServiceGetProcedure, bytes.NewReader(jsonPayload))
	if err != nil {
		t.Fatal(err)
	}
	jsonReq.Header.Set("Content-Type", "application/json; charset=utf-8")
	jsonResp, err := clientHTTP.Do(jsonReq)
	if err != nil {
		t.Fatal(err)
	}
	jsonBody, err := io.ReadAll(jsonResp.Body)
	_ = jsonResp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if jsonResp.StatusCode != http.StatusOK {
		t.Fatalf("JSON fallback status = %d, body = %s", jsonResp.StatusCode, jsonBody)
	}
	var jsonGet kv.GetResponse
	if err := protojson.Unmarshal(jsonBody, &jsonGet); err != nil || string(jsonGet.GetRecord().GetValue()) != "value-ok" {
		t.Fatalf("JSON GetResponse = %+v, err=%v", &jsonGet, err)
	}

	// 4. Verify Gateway public RPC and Store RPC metrics recorded all raw read operations.
	opsHTTP := &http.Client{
		Transport: &http.Transport{
			ForceAttemptHTTP2: true,
			TLSClientConfig: &tls.Config{
				MinVersion:   tls.VersionTLS13,
				Certificates: []tls.Certificate{operatorPair},
				RootCAs:      roots,
			},
		},
	}
	if _, err := kvv1connect.NewKVServiceClient(opsHTTP, gwSrv.URL).Get(t.Context(), connect.NewRequest(&kv.GetRequest{Keyspace: "default", Key: []byte("doc-1")})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("operator executed client request: %v", err)
	}
	mResp, err := opsHTTP.Get(gwSrv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	mTextBytes, err := io.ReadAll(mResp.Body)
	_ = mResp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	mText := string(mTextBytes)
	for _, wantMetric := range []string{
		`hitch_gateway_rpc_requests_total{method="Get",outcome="ok"}`,
		`hitch_gateway_rpc_requests_total{method="BatchGet",outcome="ok"}`,
		`hitch_gateway_rpc_requests_total{method="Scan",outcome="ok"}`,
		`hitch_gateway_store_rpc_requests_total{operation="get",outcome="ok"}`,
		`hitch_gateway_store_rpc_requests_total{operation="batch_get",outcome="ok"}`,
		`hitch_gateway_store_rpc_requests_total{operation="scan",outcome="ok"}`,
	} {
		if !strings.Contains(mText, wantMetric) {
			t.Fatalf("metrics missing %s:\n%s", wantMetric, mText)
		}
	}
}
