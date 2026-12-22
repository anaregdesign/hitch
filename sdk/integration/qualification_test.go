package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/proto"
)

type parityFixture struct {
	*releaseFixture
	wire    *qualificationWire
	mode    string
	gateway [2]*exec.Cmd
	dir     string
	peer    *http.Client
}

func TestFaultParity(t *testing.T) {
	mode := os.Getenv("HITCH_QUAL_PATH")
	if mode == "" {
		t.Skip("run deploy/compose/qualify-faults.sh with Docker and Go")
	}
	if (mode != "direct" && mode != "gateway") || os.Getenv("HITCH_COMPOSE_RELEASE_ENV") == "" || os.Getenv("HITCH_QUAL_LOG_DIR") == "" {
		t.Fatal("qualification requires a direct or gateway path, a fresh fixture, and a log directory")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	f := releaseFixtureFor(t)
	q := &parityFixture{releaseFixture: f, wire: f.startWire(), mode: mode, dir: filepath.Dir(f.env)}
	// Query decisions under the transaction owner. A Store leaf alone
	// cannot stand in for a peer with the active replication policy.
	owner := "coordinator"
	if mode == "gateway" {
		owner = "coordinator-2"
	}
	peerTransport := newFixtureTransport(f.roots, loadCertificate(t, filepath.Join(q.dir, owner)))
	t.Cleanup(peerTransport.CloseIdleConnections)
	q.peer = &http.Client{Transport: peerTransport}
	f.resolve = q.resolveFault
	f.open = func(t *testing.T, name string) kvKeyspace {
		if q.mode == "direct" {
			return qualificationDirect(t, q.dir, q.wire.seeds(), name)
		}
		return keyspace(t, newGatewayClient(t, f.roots, f.client, f.origins...), name)
	}
	if mode == "gateway" {
		q.startGateway(t, 0)
		q.startGateway(t, 1)
	}
	waitGet(t, ctx, f.keyspace(), []byte{0x10})
	f.waitReplicasCaughtUp(ctx)
	catalog, left := f.placement(ctx, []byte{0x10})
	_, right := f.placement(ctx, []byte{0xf0})
	if left.Target.ShardId == right.Target.ShardId {
		t.Fatal("expected the common two-shard layout")
	}
	t.Logf("qualification path=%s incarnation=%x catalog=store-%d lower=%s upper=%s",
		mode, left.Target.ClusterIncarnation, catalog, shardDescription(left), shardDescription(right))
	t.Run("catalog_leader", func(t *testing.T) {
		catalog, _ := f.placement(ctx, []byte{0x10})
		q.stopStore(t, ctx, "catalog-leader", fmt.Sprintf("store-%d", catalog))
	})
	t.Run("shard_leader", func(t *testing.T) {
		q.stopStore(t, ctx, "shard-leader", f.leaderStoreService(ctx, []byte{0x10}))
	})
	t.Run("minority_rejoin", func(t *testing.T) { q.minority(t, ctx) })
	t.Run("lost_responses", func(t *testing.T) { q.lostResponses(t, ctx) })
	t.Run("coordinator_exit", func(t *testing.T) { q.coordinatorExit(t, ctx) })
	t.Run("split_and_relocate", func(t *testing.T) { q.topology(t, ctx) })
	t.Run("adopter_examples", func(t *testing.T) { q.adopterExamples(t, ctx) })
	t.Run("flashlight_compatibility", func(t *testing.T) {
		exerciseFlashlight(t, q.open(t, sdk.DefaultKeyspace), q.open(t, "secondary"))
	})
	t.Run("roles_and_backup_fence", func(t *testing.T) { q.rolesAndFence(t, ctx) })
}

func newFixtureTransport(roots *x509.CertPool, cert tls.Certificate) *http.Transport {
	return &http.Transport{ForceAttemptHTTP2: true,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, Certificates: []tls.Certificate{cert}},
	}
}

func qualificationDirect(t *testing.T, dir string, seeds []sdk.SeedStore, name string) kvKeyspace {
	t.Helper()
	client, err := sdk.NewDirectClient(sdk.DirectConfig{SeedStores: seeds, Credentials: sdk.Credentials{
		RootCAs: loadRoots(t, dir), Certificate: loadCertificate(t, filepath.Join(dir, "coordinator")),
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	space, err := client.Keyspace(name)
	if err != nil {
		t.Fatal(err)
	}
	return space
}

func (q *parityFixture) startGateway(t *testing.T, index int) {
	t.Helper()
	binary := os.Getenv("HITCH_QUAL_GATEWAY")
	if binary == "" {
		t.Fatal("set HITCH_QUAL_GATEWAY to the source-built Gateway executable")
	}
	if len(q.origins) == 0 || q.origins[0] == "https://localhost:18451" {
		q.origins = make([]string, len(q.gateway))
	}
	if q.origins[index] == "" {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		q.origins[index] = "https://" + listener.Addr().String()
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
	}
	id := fmt.Sprintf("gateway-%d", index+1)
	server := filepath.Join(q.dir, id)
	coordinator := filepath.Join(q.dir, fmt.Sprintf("coordinator-%d", index+1))
	command := exec.Command(binary)
	command.Env = append(os.Environ(),
		"HITCH_GATEWAY_ID="+id, "HITCH_GATEWAY_LISTEN_ADDR="+strings.TrimPrefix(q.origins[index], "https://"),
		"HITCH_GATEWAY_HEALTH_ADDR=", "HITCH_GATEWAY_READINESS_ADDR=", "HITCH_GATEWAY_REQUEST_TIMEOUT=10s", "HITCH_STORE_SEEDS="+q.wire.seedEnv(),
		"HITCH_TLS_CA_FILE="+filepath.Join(server, "ca.pem"),
		"HITCH_TLS_CERT_FILE="+filepath.Join(server, "cert.pem"), "HITCH_TLS_KEY_FILE="+filepath.Join(server, "key.pem"),
		"HITCH_GATEWAY_SIGNING_KEY_FILE="+filepath.Join(q.dir, "gateway-signing.key"),
		qualificationPrincipal(t, coordinator),
	)
	startQualificationProcess(t, command, id)
	q.gateway[index] = command
	space := keyspace(t, newGatewayClient(t, q.roots, q.client, q.origins[index]), sdk.DefaultKeyspace)
	waitGet(t, t.Context(), space, []byte{0x10})
}

func startQualificationProcess(t *testing.T, cmd *exec.Cmd, name string) {
	t.Helper()
	log, err := os.OpenFile(filepath.Join(os.Getenv("HITCH_QUAL_LOG_DIR"), name+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdout, cmd.Stderr = log, log
	startErr := cmd.Start()
	closeErr := log.Close()
	if startErr != nil {
		t.Fatal(startErr)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	if closeErr != nil {
		t.Fatal(closeErr)
	}
}

func killQualificationProcess(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	var exit *exec.ExitError
	if err := cmd.Wait(); !errors.As(err, &exit) || exit.ExitCode() != -1 {
		t.Fatalf("coordinator did not exit by signal: %v", err)
	}
}

func (q *parityFixture) stopStore(t *testing.T, ctx context.Context, scenario, service string) {
	f := *q.releaseFixture
	f.t = t
	var stopped atomic.Bool
	t.Cleanup(func() {
		if stopped.Load() {
			compose(t, f.env, "start", service)
		}
	})
	f.exerciseFault(ctx, scenario, service, func() error {
		_, err := f.dockerCompose(ctx, "kill", service)
		stopped.Store(err == nil)
		return err
	})
	f.logPlacement(ctx)
	compose(t, f.env, "start", service)
	stopped.Store(false)
	f.waitReplicasCaughtUp(ctx)
}

func (q *parityFixture) minority(t *testing.T, ctx context.Context) {
	f := *q.releaseFixture
	f.t = t
	service := f.leaderStoreService(ctx, []byte{0x10})
	container, err := f.dockerCompose(ctx, "ps", "-q", service)
	if err != nil || container == "" {
		t.Fatalf("locate minority Store: %q, %v", container, err)
	}
	network, err := f.command(ctx, "docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{println .NetworkID}}{{end}}", container)
	if err != nil || network == "" || strings.Contains(network, "\n") {
		t.Fatalf("locate minority fixture network: %q, %v", network, err)
	}
	var disconnected atomic.Bool
	t.Cleanup(func() {
		if disconnected.Load() {
			if err := rejoin(ctx, &f, network, service, container); err != nil {
				t.Error(err)
			}
		}
	})
	f.exerciseFault(ctx, "minority-rejoin", service, func() error {
		_, err := f.command(ctx, "docker", "network", "disconnect", network, container)
		disconnected.Store(err == nil)
		return err
	})
	f.logPlacement(ctx)
	start := time.Now()
	if err := rejoin(ctx, &f, network, service, container); err != nil {
		t.Fatal(err)
	}
	disconnected.Store(false)
	f.waitReplicasCaughtUp(ctx)
	t.Logf("%s caught up in %d ms after rejoin", service, time.Since(start).Milliseconds())
}

func shardDescription(route *cluster.ShardRoute) string {
	var replicas []string
	for _, replica := range route.Replicas {
		replicas = append(replicas, fmt.Sprintf("%d@%d", replica.ReplicaId, replica.Store.StoreId))
	}
	return fmt.Sprintf("shard=%d range=[%x,%x) epoch=%d version=%d leader=%d replicas=%s", route.Target.ShardId,
		route.Range.Start, route.Range.End, route.Target.RangeEpoch, route.Target.MembershipVersion, route.LeaderReplicaId, strings.Join(replicas, ","))
}

func (f *releaseFixture) logPlacement(ctx context.Context) {
	f.t.Helper()
	leader, route := f.placement(ctx, []byte{0x10})
	f.t.Logf("placement catalog=store-%d %s", leader, shardDescription(route))
}

func (q *parityFixture) terminal(ctx context.Context, t *testing.T, ref *cluster.TxnRef) *cluster.PrimaryStatus {
	t.Helper()
	f := *q.releaseFixture
	f.t = t
	wait, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var last string
	for wait.Err() == nil {
		route := f.shardRoute(wait, ref.PrimaryKey)
		for _, replica := range route.Replicas {
			if replica.ReplicaId != route.LeaderReplicaId {
				continue
			}
			client := clusterv1connect.NewTransactionServiceClient(q.peer, backendOrigin(replica.Store.StoreId))
			hop, done := context.WithTimeout(wait, 700*time.Millisecond)
			result, err := client.GetPrimaryStatus(hop, connect.NewRequest(&cluster.GetPrimaryStatusRequest{Target: route.Target, Transaction: ref}))
			done()
			if err != nil {
				last = err.Error()
				break
			}
			status := result.Msg.GetStatus()
			switch last = primaryOutcome(status); last {
			case "committed", "condition_failed", "rolled_back":
				return status
			}
		}
		time.Sleep(75 * time.Millisecond)
	}
	t.Fatalf("transaction %s/%d has no terminal decision: %s", ref.CoordinatorId, ref.StartTs, last)
	return nil
}

func (q *parityFixture) resolveFault(ctx context.Context, t *testing.T, write receiptWrite, receipt string) string {
	t.Helper()
	events := q.wire.forKey(write.key)
	logDispatches(t, write, events)
	forwarded := make(map[attemptKey]*cluster.TxnRef)
	for _, event := range events {
		if event.Forwarded && event.Outcome != "route_rejected" && event.Outcome != "no_connection" &&
			(strings.Contains(event.Procedure, "Prewrite") || event.Procedure == clusterv1connect.StoreKVServiceApplyProcedure ||
				strings.Contains(event.Procedure, "FinishPrimary")) {
			forwarded[event.identity()] = event.ref
		}
	}
	committed := ""
	for _, ref := range forwarded {
		status := q.terminal(ctx, t, ref)
		outcome := primaryOutcome(status)
		t.Logf("terminal operation=%s coordinator=%s start_ts=%d decision=%s", write.value, ref.CoordinatorId, ref.StartTs, outcome)
		if outcome == "committed" {
			if committed != "" {
				t.Fatal("more than one transaction committed for the same operation")
			}
			committed = decisionRevision(ref, status)
		}
	}
	if committed != "" {
		revision, err := hex.DecodeString(committed)
		if err != nil {
			t.Fatal(err)
		}
		space := q.open(t, sdk.DefaultKeyspace)
		if waitReceipt(t, ctx, space, write, revision) != "receipt confirmed" {
			t.Fatal("terminal commit did not match the stored receipt")
		}
		return receiptCommitted(committed)
	}
	if receipt == "receipt confirmed" {
		t.Fatal("receipt present without a matching durable decision")
	}
	if len(forwarded) == 0 {
		return "no write dispatch"
	}
	return "all dispatched attempts durably rejected"
}

func receiptCommitted(revision string) string { return "receipt confirmed: " + revision }

func logDispatches(t *testing.T, write receiptWrite, events []storeDispatch) {
	t.Helper()
	raw, err := json.Marshal(events)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("dispatch operation=%s %s", write.value, raw)
}

func TestFaultParityCoordinatorProcess(t *testing.T) {
	if os.Getenv("HITCH_QUAL_CHILD") != "1" {
		t.Skip("fault-parity coordinator subprocess")
	}
	seeds := make([]sdk.SeedStore, 3)
	if err := json.Unmarshal([]byte(os.Getenv("HITCH_QUAL_CHILD_SEEDS")), &seeds); err != nil {
		t.Fatal(err)
	}
	request := new(kv.ApplyRequest)
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	if err := proto.Unmarshal(raw, request); err != nil {
		t.Fatal(err)
	}
	space := qualificationDirect(t, os.Getenv("HITCH_QUAL_CHILD_PKI"), seeds, sdk.DefaultKeyspace)
	response, err := space.Apply(t.Context(), request)
	t.Fatalf("coordinator exited its Apply before being killed: %v, %v", response, err)
}

func (q *parityFixture) coordinatorExit(t *testing.T, ctx context.Context) {
	for _, phase := range []struct {
		name, procedure, reached, final string
	}{
		{"after_prewrite", clusterv1connect.TransactionServicePrewriteProcedure + "/secondary", "prepared", "rolled_back"},
		{"after_primary_commit", clusterv1connect.TransactionServiceFinishPrimaryProcedure + "/commit", "committed", "committed"},
	} {
		t.Run(phase.name, func(t *testing.T) {
			write := q.pair(phase.name, 1, true)
			cut := q.wire.arm(t, write.key, phase.procedure, false, true)
			before, _ := q.recoveryMetrics(t, ctx)
			var command *exec.Cmd
			results := make(chan error, 1)
			if q.mode == "direct" {
				binary, err := os.Executable()
				if err != nil {
					t.Fatal(err)
				}
				raw, err := proto.Marshal(write.request())
				if err != nil {
					t.Fatal(err)
				}
				seeds, err := json.Marshal(q.wire.seeds())
				if err != nil {
					t.Fatal(err)
				}
				command = exec.Command(binary, "-test.run=^TestFaultParityCoordinatorProcess$")
				command.Stdin = bytes.NewReader(raw)
				command.Env = append(os.Environ(), "HITCH_QUAL_CHILD=1", "HITCH_QUAL_CHILD_SEEDS="+string(seeds), "HITCH_QUAL_CHILD_PKI="+q.dir)
				startQualificationProcess(t, command, phase.name)
			} else {
				command = q.gateway[0]
				space := keyspace(t, newGatewayClient(t, q.roots, q.client, q.origins[0]), sdk.DefaultKeyspace)
				waitGet(t, ctx, space, write.key)
				go func() {
					_, err := space.Apply(ctx, write.request())
					results <- err
				}()
			}
			captured := waitWireCut(t, ctx, cut)
			if captured.Outcome != phase.reached {
				t.Fatalf("wanted durable %s, got %+v", phase.reached, captured)
			}
			stopped := time.Now()
			killQualificationProcess(t, command)
			if q.mode == "gateway" {
				select {
				case err := <-results:
					if !errors.Is(err, sdk.ErrUnknownCommit) {
						t.Fatalf("Gateway death did not leave an ambiguous client outcome: %v", err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			status := q.terminal(ctx, t, captured.ref)
			for ctx.Err() == nil {
				completed, intents := q.recoveryMetrics(t, ctx)
				if completed > before && intents == 0 {
					break
				}
				select {
				case <-time.After(100 * time.Millisecond):
				case <-ctx.Done():
					t.Fatal("Stores did not resolve all intents before application readback")
				}
			}
			if actual := primaryOutcome(status); actual != phase.final {
				t.Fatalf("Stores resolved transaction to %s, want %s", actual, phase.final)
			}
			t.Logf("operation=%s original_start_ts=%d decision=%s revision=%s store-only settlement_ms=%d",
				write.value, captured.Start, phase.final, decisionRevision(captured.ref, status), time.Since(stopped).Milliseconds())
			events := q.wire.forKey(write.key)
			logDispatches(t, write, events)
			for _, event := range events {
				if event.identity() != captured.identity() || strings.HasSuffix(event.Procedure, "/rollback") ||
					(phase.final == "rolled_back" && strings.HasSuffix(event.Procedure, "/commit")) {
					t.Fatalf("coordinator continued or was replayed after its fault: %+v", event)
				}
			}
			healthy := q.open(t, sdk.DefaultKeyspace)
			if q.mode == "gateway" {
				healthy = keyspace(t, newGatewayClient(t, q.roots, q.client, q.origins[1]), sdk.DefaultKeyspace)
			}
			revision, err := hex.DecodeString(decisionRevision(captured.ref, status))
			if err != nil {
				t.Fatal(err)
			}
			receipt := waitReceipt(t, ctx, healthy, write, revision)
			if (receipt == "receipt confirmed") != (phase.final == "committed") {
				t.Fatalf("receipt differs from %s: %s", phase.final, receipt)
			}
			if q.mode == "gateway" {
				q.startGateway(q.t, 0)
			}
		})
	}
}

func waitWireCut(t *testing.T, ctx context.Context, cut *wireCut) storeDispatch {
	t.Helper()
	wait, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	select {
	case event := <-cut.reached:
		return event
	case <-wait.Done():
		t.Fatalf("fault did not reach %s: %v", cut.procedure, wait.Err())
		return storeDispatch{}
	}
}

func (q *parityFixture) recoveryMetrics(t *testing.T, ctx context.Context) (float64, float64) {
	t.Helper()
	client := q.operatorHTTP()
	defer client.CloseIdleConnections()
	var completed, intents float64
	for id := uint64(1); id <= 3; id++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, backendOrigin(id)+"/metrics", nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
		response.Body.Close()
		if err != nil || response.StatusCode != http.StatusOK {
			t.Fatalf("read recovery metrics from Store %d: %s, %v", id, response.Status, err)
		}
		completed += qualificationMetric(t, raw, "hitch_store_recovery_completed_total")
		intents += qualificationMetric(t, raw, "hitch_store_unresolved_intents")
	}
	return completed, intents
}

func qualificationMetric(t *testing.T, raw []byte, metric string) float64 {
	t.Helper()
	for line := range strings.SplitSeq(string(raw), "\n") {
		if value, ok := strings.CutPrefix(line, metric+" "); ok {
			number, err := strconv.ParseFloat(value, 64)
			if err != nil {
				t.Fatal(err)
			}
			return number
		}
	}
	t.Fatalf("missing metric %s", metric)
	return 0
}

func qualificationPrincipal(t *testing.T, coordinator string) string {
	t.Helper()
	grants, err := json.Marshal([]map[string]any{{
		"role": "client", "id": "test-client", "keyspaces": []string{"default", "secondary"},
		"cert_file": filepath.Join(coordinator, "cert.pem"), "key_file": filepath.Join(coordinator, "key.pem"),
	}})
	if err != nil {
		t.Fatal(err)
	}
	return "HITCH_GATEWAY_PRINCIPALS=" + string(grants)
}
