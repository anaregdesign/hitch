package integration

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

type tierProcess struct {
	binary, name, logDir string
	env                  []string
	address              atomic.Pointer[string]
	cmd                  *exec.Cmd
	done                 chan error
	log                  string
}

var tierListenAddress = regexp.MustCompile(`(?:Store|Gateway) listening[^\n]* address=(127\.0\.0\.1:[1-9][0-9]*)`)

func (p *tierProcess) start(ctx context.Context) error {
	if p.cmd != nil {
		return fmt.Errorf("%s already running", p.name)
	}
	log, err := os.CreateTemp(p.logDir, p.name+"-*.log")
	if err != nil {
		return err
	}
	p.log = log.Name()
	cmd := exec.Command(p.binary)
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "HITCH_") {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	cmd.Env = append(cmd.Env, p.env...)
	cmd.Stdout, cmd.Stderr = log, log
	startErr := cmd.Start()
	closeErr := log.Close()
	if startErr != nil {
		return errors.Join(startErr, closeErr)
	}
	done := make(chan error, 1)
	p.cmd, p.done = cmd, done
	go func() { done <- cmd.Wait() }()
	if closeErr != nil {
		return closeErr
	}
	wait, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	return tierPoll(wait, func() (bool, error) {
		select {
		case err := <-p.done:
			p.cmd = nil
			return false, fmt.Errorf("%s exited before binding: %v", p.name, err)
		default:
		}
		raw, err := os.ReadFile(p.log)
		if err != nil {
			return false, err
		}
		if match := tierListenAddress.FindSubmatch(raw); match != nil {
			address := string(match[1])
			p.address.Store(&address)
			return true, nil
		}
		return false, nil
	})
}

func (p *tierProcess) stop(signal os.Signal) error {
	if p.cmd == nil {
		return nil
	}
	err := p.cmd.Process.Signal(signal)
	select {
	case exit := <-p.done:
		p.cmd = nil
		p.address.Store(nil)
		if signal == os.Kill {
			var killed *exec.ExitError
			if errors.As(exit, &killed) && killed.Sys().(syscall.WaitStatus).Signal() == syscall.SIGKILL {
				return err
			}
		}
		return errors.Join(err, exit)
	case <-time.After(12 * time.Second):
		killErr := p.cmd.Process.Kill()
		waitErr := <-p.done
		p.cmd = nil
		p.address.Store(nil)
		return errors.Join(fmt.Errorf("%s shutdown exceeded its deadline", p.name), err, killErr, waitErr)
	}
}

func (p *tierProcess) backend() string {
	address := p.address.Load()
	if address == nil {
		return "https://127.0.0.1:0"
	}
	return "https://" + *address
}

type tierLinkFault struct {
	store   uint64
	peer    uint64
	delay   time.Duration // Zero cuts both Raft directions, but not client RPCs.
	outOnly bool
	in, out atomic.Uint64
	delayed atomic.Uint64
}

type tierFixture struct {
	*releaseFixture
	dir, pki        string
	wire            *qualificationWire
	stores          [5]*tierProcess
	gateways        [2]*tierProcess
	coord           *http.Client
	peer            *http.Client
	coordinators    map[string]*http.Client
	links           atomic.Pointer[tierLinkFault]
	direct, gateway kvKeyspace
}

func tierRun(t *testing.T, name string, run func(context.Context, *testing.T, string, map[string]any)) {
	t.Helper()
	output := os.Getenv("HITCH_TIER2_OUTPUT")
	if output == "" {
		t.Skip("run deploy/compose/qualify-tier2.sh")
	}
	dir := filepath.Join(output, name)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	start := time.Now()
	result := map[string]any{"gate": name}
	t.Cleanup(func() {
		result["elapsed_ms"] = time.Since(start).Milliseconds()
		result["passed"] = !t.Failed()
		raw, err := json.MarshalIndent(result, "", "  ")
		if err == nil {
			err = os.WriteFile(filepath.Join(dir, "summary.json"), append(raw, '\n'), 0o600)
		}
		if err != nil {
			t.Error(err)
		}
	})
	run(ctx, t, dir, result)
}

func newTierFixture(ctx context.Context, t *testing.T, logs string, trace, fourth, reclaim, stall bool) *tierFixture {
	t.Helper()
	dir := t.TempDir()
	pki := os.Getenv("HITCH_TIER2_PKI")
	f := &tierFixture{dir: dir, pki: pki, wire: &qualificationWire{origins: make(map[uint64]string)}}
	f.releaseFixture = &releaseFixture{
		t: t, roots: loadRoots(t, pki),
		admin: loadCertificate(t, filepath.Join(pki, "operator")), client: loadCertificate(t, filepath.Join(pki, "client")),
		nonce: "tier2", store: func(id uint64) string { return f.wire.origins[id] },
	}
	f.coord = f.http(t, "coordinator")
	f.peer = f.http(t, "store-1")
	f.coordinators = map[string]*http.Client{
		"test-coordinator": f.coord, "test-client": f.http(t, "coordinator-1"),
	}
	incarnation := make([]byte, 16)
	if _, err := rand.Read(incarnation); err != nil {
		t.Fatal(err)
	}
	peers := map[string]*http.Transport{}
	for _, role := range []string{"operator", "coordinator", "coordinator-1", "coordinator-2", "store-1", "store-2", "store-3", "store-4"} {
		cert := loadCertificate(t, filepath.Join(pki, role))
		transport := newFixtureTransport(f.roots, cert)
		peers[string(cert.Leaf.Raw)] = transport
		t.Cleanup(transport.CloseIdleConnections)
	}
	last := uint64(3)
	if fourth {
		last = 4
	}
	for id := uint64(1); id <= last; id++ {
		name := fmt.Sprintf("store-%d", id)
		binary := os.Getenv("HITCH_TIER2_STORE")
		if stall {
			binary = os.Getenv("HITCH_TIER2_STORE_STALL")
		}
		p := &tierProcess{binary: binary, name: name, logDir: logs}
		f.stores[id] = p
		f.wire.origins[id] = f.bridge(t, id, p, peers, trace)
	}
	for id := uint64(1); id <= last; id++ {
		p := f.stores[id]
		path := filepath.Join(dir, p.name)
		p.env = append(f.tlsEnv(p.name),
			fmt.Sprintf("HITCH_STORE_ID=%d", id), "HITCH_STORE_DATA_DIR="+path, "HITCH_STORE_LISTEN_ADDR=127.0.0.1:0",
			"HITCH_STORE_SEEDS="+f.wire.seedEnv(), "HITCH_STORE_TRAFFIC_SPLIT_MODE=off",
			"HITCH_STORE_KEYSPACE_GRANTS=coordinator/test-client=default,coordinator/test-coordinator=default",
			"HITCH_STORE_RECLAIM_TRANSACTIONS="+strconv.FormatBool(reclaim))
		if id <= 3 {
			p.env = append(p.env, "HITCH_STORE_BOOTSTRAP=true", "HITCH_CLUSTER_INCARNATION="+hex.EncodeToString(incarnation))
		}
		if stall {
			p.env = append(p.env, "HITCH_TIER2_WAL_ARM="+f.walArm(id))
		}
		if id <= 3 {
			f.start(t, ctx, p)
		}
	}
	for index := range f.gateways {
		name := fmt.Sprintf("gateway-%d", index+1)
		coordinator := filepath.Join(pki, fmt.Sprintf("coordinator-%d", index+1))
		p := &tierProcess{binary: os.Getenv("HITCH_TIER2_GATEWAY"), name: name, logDir: logs, env: append(f.tlsEnv(name),
			"HITCH_GATEWAY_ID="+name, "HITCH_GATEWAY_LISTEN_ADDR=127.0.0.1:0", "HITCH_STORE_SEEDS="+f.wire.seedEnv(),
			"HITCH_GATEWAY_SIGNING_KEY_FILE="+filepath.Join(pki, "gateway-signing.key"),
			qualificationPrincipal(t, coordinator))}
		f.gateways[index] = p
		f.origins = append(f.origins, tierGatewayOrigin(t, p))
		f.start(t, ctx, p)
		waitGet(t, ctx, f.keyspace(f.origins[index]), []byte{0x10})
	}
	f.direct = qualificationDirect(t, f.pki, f.wire.seeds(), sdk.DefaultKeyspace)
	f.gateway = f.keyspace()
	waitGet(t, ctx, f.direct, []byte{0x10})
	if fourth {
		f.start(t, ctx, f.stores[4])
	}
	return f
}

func (f *tierFixture) start(t *testing.T, ctx context.Context, p *tierProcess) {
	t.Helper()
	t.Cleanup(func() {
		if err := p.stop(syscall.SIGTERM); err != nil {
			t.Errorf("%s cleanup: %v", p.name, err)
		}
	})
	if err := p.start(ctx); err != nil {
		t.Fatalf("%s startup: %v", p.name, err)
	}
}

func (f *tierFixture) tlsEnv(role string) []string {
	dir := filepath.Join(f.pki, role)
	return []string{"HITCH_TLS_CA_FILE=" + filepath.Join(dir, "ca.pem"),
		"HITCH_TLS_CERT_FILE=" + filepath.Join(dir, "cert.pem"), "HITCH_TLS_KEY_FILE=" + filepath.Join(dir, "key.pem")}
}

func (f *tierFixture) walArm(id uint64) string {
	return filepath.Join(f.dir, fmt.Sprintf("stall-store-%d", id))
}

func (f *tierFixture) http(t *testing.T, role string) *http.Client {
	t.Helper()
	transport := newFixtureTransport(f.roots, loadCertificate(t, filepath.Join(f.pki, role)))
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{Transport: transport}
}

func (f *tierFixture) bridge(t *testing.T, id uint64, p *tierProcess, peers map[string]*http.Transport, trace bool) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle("/", &httputil.ReverseProxy{Rewrite: func(req *httputil.ProxyRequest) {
		address := p.address.Load()
		host := "127.0.0.1:0"
		if address != nil {
			host = *address
		}
		req.SetURL(&url.URL{Scheme: "https", Host: host})
	}, Transport: fixtureRelay{}, ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
		http.Error(w, "fixture backend unavailable", http.StatusServiceUnavailable)
	}})
	if trace {
		attachWire(f.wire, mux, id, p.backend)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		uris := r.TLS.PeerCertificates[0].URIs
		if len(uris) != 1 || peers[string(r.TLS.PeerCertificates[0].Raw)] == nil {
			http.Error(w, "fixture identity required", http.StatusForbidden)
			return
		}
		caller := uris[0].String()
		if fault := f.links.Load(); fault != nil && uris[0].Host == "store" &&
			strings.HasPrefix(r.URL.Path, "/"+clusterv1connect.RaftTransportServiceName+"/") {
			from, _ := strconv.ParseUint(strings.TrimPrefix(uris[0].Path, "/"), 10, 64)
			if fault.delay == 0 && (id == fault.store || from == fault.store) {
				if id == fault.store {
					fault.in.Add(1)
				} else {
					fault.out.Add(1)
				}
				if from == fault.store || !fault.outOnly {
					http.Error(w, "fixture Raft link cut", http.StatusServiceUnavailable)
					return
				}
			}
			if fault.delay > 0 && id == fault.store && (fault.peer == 0 || from == fault.peer) {
				if !tierSleep(r.Context(), fault.delay) {
					return
				}
				fault.delayed.Add(1)
			}
		}
		ctx := context.WithValue(r.Context(), fixturePeerKey{}, wirePeer{caller: caller, transport: peers[string(r.TLS.PeerCertificates[0].Raw)], serial: r.TLS.PeerCertificates[0].SerialNumber.String()})
		mux.ServeHTTP(w, r.WithContext(ctx))
	}))
	server.EnableHTTP2 = true
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs: f.roots, Certificates: []tls.Certificate{loadCertificate(t, filepath.Join(f.pki, p.name))}}
	server.StartTLS()
	t.Cleanup(server.Close)
	return server.URL
}

func tierGatewayOrigin(t *testing.T, p *tierProcess) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		var relays sync.WaitGroup
		defer close(done)
		defer relays.Wait()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			relays.Go(func() {
				defer conn.Close()
				address := p.address.Load()
				if address == nil {
					return
				}
				backend, err := net.DialTimeout("tcp", *address, 300*time.Millisecond)
				if err != nil {
					return
				}
				defer backend.Close()
				var copies sync.WaitGroup
				copies.Go(func() {
					_, _ = io.Copy(backend, conn)
					_ = backend.Close()
				})
				_, _ = io.Copy(conn, backend)
				_ = conn.Close()
				copies.Wait()
			})
		}
	}()
	t.Cleanup(func() {
		if err := listener.Close(); err != nil {
			t.Error(err)
		}
		<-done
	})
	return "https://" + listener.Addr().String()
}

func tierSleep(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func tierPoll(ctx context.Context, check func() (bool, error)) error {
	for ctx.Err() == nil {
		if ok, err := check(); ok || err != nil {
			return err
		}
		tierSleep(ctx, 25*time.Millisecond)
	}
	return ctx.Err()
}

func (f *tierFixture) rawGet(ctx context.Context, store uint64, route *cluster.ShardRoute, key []byte) (*kv.GetResponse, error) {
	client := clusterv1connect.NewStoreKVServiceClient(f.coord, f.storeOrigin(store))
	reply, err := client.Get(ctx, connect.NewRequest(&cluster.GetRequest{Target: route.Target, Request: &kv.GetRequest{Keyspace: sdk.DefaultKeyspace, Key: key}}))
	if err != nil {
		return nil, err
	}
	return reply.Msg.Response, nil
}

func (f *releaseFixture) metrics(ctx context.Context, id uint64) (map[string]uint64, error) {
	client := f.operatorHTTP()
	defer client.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.storeOrigin(id)+"/metrics", nil)
	if err != nil {
		return nil, err
	}
	response, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Store %d /metrics: %s", id, response.Status)
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	values := make(map[string]uint64)
	for _, line := range strings.Split(string(raw), "\n") {
		name, text, ok := strings.Cut(line, " ")
		if ok && strings.HasPrefix(name, "hitch_store_") {
			if value, err := strconv.ParseUint(text, 10, 64); err == nil {
				values[name] = value
			}
		}
	}
	return values, nil
}

func (f *tierFixture) waitStoreReady(ctx context.Context, p *tierProcess) {
	f.t.Helper()
	id, err := strconv.ParseUint(strings.TrimPrefix(p.name, "store-"), 10, 64)
	if err != nil {
		f.t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	if err := tierPoll(wait, func() (bool, error) {
		m, err := f.metrics(wait, id)
		return err == nil && m["hitch_store_raft_groups"] == 3 &&
			m["hitch_store_raft_groups_without_leader"] == 0 && m["hitch_store_raft_max_apply_lag_entries"] == 0, nil
	}); err != nil {
		f.t.Fatalf("%s did not rejoin with its 3 Raft groups: %v", p.name, err)
	}
}

func (f *tierFixture) leader(ctx context.Context, route *cluster.ShardRoute, key []byte, exclude uint64) uint64 {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	var leader uint64
	err := tierPoll(ctx, func() (bool, error) {
		for _, replica := range route.Replicas {
			id := replica.GetStore().GetStoreId()
			if id == exclude {
				continue
			}
			hop, done := context.WithTimeout(ctx, 160*time.Millisecond)
			_, err := f.rawGet(hop, id, route, key)
			done()
			if err == nil {
				leader = id
				return true, nil
			}
		}
		return false, nil
	})
	if err != nil {
		f.t.Fatalf("no serving leader for shard %d (excluded %d): %v", route.Target.ShardId, exclude, err)
	}
	return leader
}
