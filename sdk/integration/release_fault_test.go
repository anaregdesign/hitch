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
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

type releaseFixture struct {
	t       *testing.T
	env     string
	roots   *x509.CertPool
	client  tls.Certificate
	admin   tls.Certificate
	nonce   string
	origins []string
	store   func(uint64) string
	open    func(*testing.T, string) kvKeyspace
	resolve func(context.Context, *testing.T, receiptWrite, string) string
}

func releaseFixtureFor(t *testing.T) *releaseFixture {
	t.Helper()
	env := os.Getenv("HITCH_COMPOSE_RELEASE_ENV")
	if env == "" {
		t.Skip("set HITCH_COMPOSE_RELEASE_ENV to a running three-Store, two-Gateway Compose fixture")
	}
	dir := filepath.Dir(env)
	return &releaseFixture{
		t: t, env: env, roots: loadRoots(t, dir),
		client:  loadCertificate(t, filepath.Join(dir, "client")),
		admin:   loadCertificate(t, filepath.Join(dir, "operator")),
		nonce:   fmt.Sprintf("%d", time.Now().UnixNano()),
		origins: []string{"https://localhost:18451", "https://localhost:18452"},
	}
}

func (f *releaseFixture) keyspace(origins ...string) kvKeyspace {
	f.t.Helper()
	if f.open != nil && len(origins) == 0 {
		return f.open(f.t, sdk.DefaultKeyspace)
	}
	if len(origins) == 0 {
		origins = f.origins
	}
	return keyspace(f.t, newGatewayClient(f.t, f.roots, f.client, origins...), sdk.DefaultKeyspace)
}

func (f *releaseFixture) command(ctx context.Context, name string, args ...string) (string, error) {
	command := exec.CommandContext(ctx, name, args...)
	out, err := command.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%s %v: %w\n%s", name, args, err, out)
	}
	return strings.TrimSpace(string(out)), nil
}

func (f *releaseFixture) dockerCompose(ctx context.Context, args ...string) (string, error) {
	return f.command(ctx, "sh", append([]string{"../../deploy/compose/hitch-compose.sh", f.env}, args...)...)
}

func (f *releaseFixture) leaderStoreService(ctx context.Context, key []byte) string {
	f.t.Helper()
	route := f.shardRoute(ctx, key)
	for _, replica := range route.GetReplicas() {
		if replica.ReplicaId == route.LeaderReplicaId {
			return fmt.Sprintf("store-%d", replica.GetStore().GetStoreId())
		}
	}
	f.t.Fatal("leader replica is absent from the shard route")
	return ""
}

func (f *releaseFixture) shardRoute(ctx context.Context, key []byte) *cluster.ShardRoute {
	f.t.Helper()
	_, route := f.placement(ctx, key)
	return route
}

func (f *releaseFixture) placement(ctx context.Context, key []byte) (uint64, *cluster.ShardRoute) {
	f.t.Helper()
	return f.lookupPlacement(ctx, key, true)
}

func (f *releaseFixture) lookupPlacement(ctx context.Context, key []byte, requireLeaderHint bool) (uint64, *cluster.ShardRoute) {
	f.t.Helper()
	httpClient := f.operatorHTTP()
	defer httpClient.CloseIdleConnections()
	physicalKey := physicalKeyFor(sdk.DefaultKeyspace, key)
	for ctx.Err() == nil {
		for id := uint64(1); id <= 3; id++ {
			client := clusterv1connect.NewPlacementServiceClient(httpClient, f.storeOrigin(id))
			hop, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
			reply, err := client.LookupShard(hop, connect.NewRequest(&cluster.LookupShardRequest{PhysicalKey: physicalKey}))
			cancel()
			if err != nil {
				continue
			}
			if route := reply.Msg.GetRoute(); route.GetTarget().GetShardId() != 0 && (!requireLeaderHint || route.GetLeaderReplicaId() != 0) {
				return id, route
			}
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
		}
	}
	if requireLeaderHint {
		f.t.Fatalf("could not discover a leader replica for the shard: %v", ctx.Err())
	}
	f.t.Fatalf("could not discover the shard placement: %v", ctx.Err())
	return 0, nil
}

func (f *releaseFixture) storeOrigin(id uint64) string {
	if f.store != nil {
		return f.store(id)
	}
	return backendOrigin(id)
}

func (f *releaseFixture) operatorHTTP() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: f.roots, Certificates: []tls.Certificate{f.admin}}
	return &http.Client{Transport: transport, Timeout: 700 * time.Millisecond}
}

func (f *releaseFixture) waitReplicasCaughtUp(ctx context.Context) {
	f.t.Helper()
	wait, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	client := f.operatorHTTP()
	defer client.CloseIdleConnections()
	var err error
	for wait.Err() == nil {
		for id := 1; id <= 3; id++ {
			err = caughtUp(wait, client, id)
			if err != nil {
				break
			}
		}
		if err == nil {
			return
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-wait.Done():
		}
	}
	f.t.Fatalf("fixture Stores did not recover their local Raft replicas: %v", err)
}

func caughtUp(ctx context.Context, client *http.Client, id int) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("https://localhost:%d/metrics", 18440+id), nil)
	if err != nil {
		return err
	}
	reply, err := client.Do(req)
	if err != nil {
		return err
	}
	defer reply.Body.Close()
	metrics, err := io.ReadAll(io.LimitReader(reply.Body, 1<<20))
	if err != nil {
		return err
	}
	// This fresh fixture has replicas of two shard Raft groups and the catalog Raft group on each Store.
	for _, metric := range []string{
		"hitch_store_raft_groups 3",
		"hitch_store_raft_groups_without_leader 0",
		"hitch_store_raft_max_apply_lag_entries 0",
		"hitch_store_raft_max_replication_lag_entries 0",
	} {
		if reply.StatusCode != http.StatusOK || !bytes.Contains(metrics, []byte("\n"+metric+"\n")) {
			return fmt.Errorf("Store %d /metrics returned %s or did not contain %q", id, reply.Status, metric)
		}
	}
	return nil
}

type receiptWrite struct {
	key, receipt, value []byte
}

var errReceiptInvariant = errors.New("receipt invariant violated")

func (f *releaseFixture) pair(scenario string, attempt int, crossShard bool) receiptWrite {
	suffix := fmt.Sprintf("release/%s/%s/%03d", f.nonce, scenario, attempt)
	receiptPosition := byte(0x10)
	if crossShard {
		receiptPosition = 0xf0
	}
	return receiptWrite{
		key: append([]byte{0x10}, "business/"+suffix...), receipt: append([]byte{receiptPosition}, "receipt/"+suffix...),
		value: []byte(suffix),
	}
}

func (w receiptWrite) request() *kv.ApplyRequest {
	request := new(kv.ApplyRequest)
	for _, key := range [][]byte{w.key, w.receipt} {
		request.Checks = append(request.Checks, &kv.Check{
			Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT},
		})
		request.Mutations = append(request.Mutations, &kv.Mutation{
			Key: key, Operation: &kv.Mutation_PutValue{PutValue: w.value},
		})
	}
	return request
}

func (w receiptWrite) verify(ctx context.Context, space kvKeyspace, expectedRevision []byte) (string, error) {
	b, err := space.Get(ctx, &kv.GetRequest{Key: w.receipt})
	if err != nil {
		return "", fmt.Errorf("read receipt: %w", err)
	}
	a, err := space.Get(ctx, &kv.GetRequest{Key: w.key})
	if err != nil {
		return "", fmt.Errorf("read business: %w", err)
	}
	if b.Record == nil && a.Record != nil {
		// Different reads have different read points. Check the receipt after
		// observing the business value before calling this a partial commit.
		b, err = space.Get(ctx, &kv.GetRequest{Key: w.receipt})
		if err != nil {
			return "", fmt.Errorf("read receipt after business: %w", err)
		}
	}
	if a.Record == nil && b.Record == nil && len(expectedRevision) == 0 {
		return "receipt absent; outcome may still be pending", nil
	}
	if a.Record == nil || b.Record == nil {
		return "", fmt.Errorf("%w: business value and receipt are not both visible", errReceiptInvariant)
	}
	if !bytes.Equal(a.Record.Value, w.value) || !bytes.Equal(b.Record.Value, w.value) ||
		len(a.Record.Revision) == 0 || !bytes.Equal(a.Record.Revision, b.Record.Revision) ||
		(len(expectedRevision) != 0 && !bytes.Equal(b.Record.Revision, expectedRevision)) {
		return "", fmt.Errorf("%w: business and receipt values or committed revisions differ", errReceiptInvariant)
	}
	return "receipt confirmed", nil
}

type releaseEvent struct {
	Sequence    int    `json:"sequence"`
	Operation   string `json:"operation"`
	ElapsedMS   int64  `json:"elapsed_ms"`
	Outcome     string `json:"outcome"`
	Revision    string `json:"revision,omitempty"`
	InitialRead string `json:"initial_read,omitempty"`
	Reconciled  string `json:"reconciled,omitempty"`
	Error       string `json:"error,omitempty"`

	write    receiptWrite
	revision []byte
}

func classifyOutcome(response *kv.ApplyResponse, err error) string {
	switch {
	case response.GetApplied() != nil:
		return "acknowledged"
	case response.GetConditionFailed() != nil:
		return "condition_failed"
	case errors.Is(err, sdk.ErrTransactionConflict):
		return "conflict"
	case errors.Is(err, sdk.ErrUnknownCommit):
		return "unknown"
	default:
		return "unavailable"
	}
}

func (f *releaseFixture) exerciseFault(ctx context.Context, scenario, affected string, fault func() error) []releaseEvent {
	t := f.t
	t.Helper()
	space := f.keyspace()
	baseline := f.pair(scenario, 0, true)
	waitGet(t, ctx, space, baseline.key)
	reply, err := space.Apply(ctx, baseline.request())
	if err != nil || len(reply.GetApplied().GetRevision()) == 0 {
		t.Fatalf("%s baseline Apply: %v, %v", scenario, reply, err)
	}
	if _, err := baseline.verify(ctx, space, reply.GetApplied().Revision); err != nil {
		t.Fatalf("%s baseline readback: %v", scenario, err)
	}
	type faultResult struct {
		finished time.Time
		err      error
	}
	faultDone := make(chan faultResult, 1)
	start := time.Now()
	go func() {
		err := fault()
		faultDone <- faultResult{time.Now(), err}
	}()
	var history []releaseEvent
	var injected, recoveredReads, recovery time.Time
	defer func() {
		type faultHistory struct {
			Scenario   string         `json:"scenario"`
			Affected   string         `json:"affected"`
			InjectedMS *int64         `json:"injected_ms,omitempty"`
			RecoveryMS *int64         `json:"recovery_ms,omitempty"`
			ReadMS     *int64         `json:"reads_ms,omitempty"`
			PreFault   string         `json:"pre_fault_revision"`
			History    []releaseEvent `json:"history"`
		}
		report := faultHistory{Scenario: scenario, Affected: affected,
			PreFault: hex.EncodeToString(reply.GetApplied().Revision), History: history}
		if !injected.IsZero() {
			confirmed := injected.Sub(start).Milliseconds()
			report.InjectedMS = &confirmed
		}
		if !recovery.IsZero() {
			duration := recovery.Sub(start).Milliseconds()
			report.RecoveryMS = &duration
		}
		if !recoveredReads.IsZero() {
			duration := recoveredReads.Sub(start).Milliseconds()
			report.ReadMS = &duration
		}
		raw, err := json.Marshal(report)
		if err != nil {
			t.Error(err)
			return
		}
		t.Logf("release history %s", raw)
	}()
	sustained, reads := 0, 0
	for attempt := 1; sustained < 3 && ctx.Err() == nil; attempt++ {
		select {
		case result := <-faultDone:
			if result.err != nil {
				t.Fatal(result.err)
			}
			injected = result.finished
		default:
		}
		write := f.pair(scenario, attempt, true)
		probe, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		apply, err := space.Apply(probe, write.request())
		event := releaseEvent{Sequence: attempt, Operation: string(write.value), Outcome: classifyOutcome(apply, err), write: write}
		if err != nil {
			event.Error = err.Error()
		}
		if apply.GetApplied() != nil {
			event.revision = bytes.Clone(apply.GetApplied().Revision)
			event.Revision = hex.EncodeToString(event.revision)
			event.InitialRead, err = write.verify(probe, space, event.revision)
			if err != nil {
				event.Error = err.Error()
			}
		}
		cancel()
		event.ElapsedMS = time.Since(start).Milliseconds()
		history = append(history, event)
		if event.Outcome == "acknowledged" && len(event.revision) == 0 {
			t.Fatal("Apply acknowledged puts without a revision")
		}
		if errors.Is(err, errReceiptInvariant) {
			t.Fatal(err)
		}
		if recoveredReads.IsZero() || apply.GetApplied() == nil {
			// A successful read also teaches the SDK which Gateway to use
			// for its next independent write after loss of the first one.
			read, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			result, err := space.Get(read, &kv.GetRequest{Key: baseline.key})
			cancel()
			if !injected.IsZero() && err == nil && bytes.Equal(result.GetRecord().GetRevision(), reply.GetApplied().Revision) {
				reads++
				if reads == 3 && recoveredReads.IsZero() {
					recoveredReads = time.Now()
				}
			} else {
				reads = 0
			}
		}
		if !injected.IsZero() && event.Outcome == "acknowledged" && event.InitialRead == "receipt confirmed" {
			sustained++
		} else {
			sustained = 0
		}
		if sustained < 3 {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if sustained < 3 {
		t.Fatalf("%s never sustained three consecutive write/read probes", scenario)
	}
	recovery = time.Now()
	if _, err := baseline.verify(ctx, space, reply.GetApplied().Revision); err != nil {
		t.Fatalf("%s failed to verify the pre-fault write: %v", scenario, err)
	}
	// Successful probes on other keys establish availability, not the
	// decision of an interrupted transaction. Keep the original outcomes.
	checkedSettlement := false
	for i := range history {
		event := &history[i]
		if scenario == "minority" && event.Outcome == "unknown" && !checkedSettlement {
			if err := f.waitConnectedIntents(ctx, affected); err != nil {
				t.Errorf("sequence=%d original=%s: %v", event.Sequence, event.Outcome, err)
			}
			checkedSettlement = true
		}
		started := time.Now()
		verdict, err := probeReceipt(ctx, space, event.write, event.revision)
		if err != nil {
			t.Errorf("%s sequence=%d original=%s initial=%q budget=5s elapsed=%s: %v",
				scenario, event.Sequence, event.Outcome, event.InitialRead, time.Since(started), err)
			continue
		}
		event.Reconciled = verdict
		if event.Reconciled == "receipt confirmed" && (event.Outcome == "condition_failed" || event.Outcome == "conflict") {
			t.Errorf("sequence %d returned a definite %s but committed a receipt", event.Sequence, event.Outcome)
		}
		if f.resolve != nil {
			event.Reconciled = f.resolve(ctx, t, event.write, event.Reconciled)
		}
	}
	return history
}

func waitReceipt(t *testing.T, ctx context.Context, space kvKeyspace, write receiptWrite, revision []byte) string {
	t.Helper()
	result, err := probeReceipt(ctx, space, write, revision)
	if err != nil {
		t.Fatalf("verify %s: %v", write.value, err)
	}
	return result
}

func probeReceipt(ctx context.Context, space kvKeyspace, write receiptWrite, revision []byte) (string, error) {
	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var err error
	for deadline.Err() == nil {
		var verdict string
		verdict, err = write.verify(deadline, space, revision)
		if err == nil || errors.Is(err, errReceiptInvariant) {
			return verdict, err
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-deadline.Done():
		}
	}
	return "", fmt.Errorf("could not observe receipt (%v): %w", err, deadline.Err())
}

// In this isolated fixture a secondary may outlive the first successful
// probes after election. Use the same finite settlement bound as the Tier 2
// uncommitted pair. Metrics only schedule the probe. They cannot establish
// whether an Apply committed. Keep its independent 5 s read budget.
func (f *releaseFixture) waitConnectedIntents(ctx context.Context, disconnected string) error {
	start := time.Now()
	wait, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	var previous string
	for wait.Err() == nil {
		ready, connected := true, 0
		var state []string
		for id := uint64(1); id <= 3; id++ {
			if fmt.Sprintf("store-%d", id) == disconnected {
				continue
			}
			m, err := f.metrics(wait, id)
			if err != nil {
				ready = false
				state = append(state, fmt.Sprintf("store=%d err=%v", id, err))
				continue
			}
			intents, ok := m["hitch_store_unresolved_intents"]
			if !ok {
				return fmt.Errorf("Store %d missing unresolved intents", id)
			}
			connected++
			ready = ready && intents == 0
			state = append(state, fmt.Sprintf("store=%d leaders=%d intents=%d expiry=%d",
				id, m["hitch_store_raft_local_leaders"], intents, m["hitch_store_recovery_expiry_decisions_total"]))
		}
		if sample := strings.Join(state, ", "); previous != sample {
			f.t.Logf("minority settlement elapsed=%s %s", time.Since(start), sample)
			previous = sample
		}
		if ready && connected == 2 {
			return nil
		}
		if !tierSleep(wait, 100*time.Millisecond) {
			break
		}
	}
	return fmt.Errorf("connected voters did not settle (%s): %w", previous, wait.Err())
}

func TestReleaseFaultHistories(t *testing.T) {
	fixture := releaseFixtureFor(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	space := fixture.keyspace()
	waitGet(t, ctx, space, []byte{0x10})
	fixture.waitReplicasCaughtUp(ctx)
	if fixture.shardRoute(ctx, []byte{0x10}).Target.ShardId == fixture.shardRoute(ctx, []byte{0xf0}).Target.ShardId {
		t.Fatal("fixture must start with two shards separating keys 10 and f0")
	}

	t.Run("minority isolation and rejoin", func(t *testing.T) {
		f := *fixture
		f.t = t
		service := f.leaderStoreService(ctx, []byte{0x10})
		container, err := f.dockerCompose(ctx, "ps", "-q", service)
		if err != nil || container == "" {
			t.Fatalf("locate minority Store: %q, %v", container, err)
		}
		network, err := f.command(ctx, "docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{println .NetworkID}}{{end}}", container)
		if err != nil || network == "" || strings.Contains(network, "\n") {
			t.Fatalf("locate minority's fixture network: %q, %v", network, err)
		}
		var disconnected atomic.Bool
		t.Cleanup(func() {
			if disconnected.Load() {
				if err := rejoin(ctx, &f, network, service, container); err != nil {
					t.Errorf("rejoin minority Store: %v", err)
				}
			}
		})
		events := f.exerciseFault(ctx, "minority", service, func() error {
			_, err := f.command(ctx, "docker", "network", "disconnect", network, container)
			disconnected.Store(err == nil)
			return err
		})
		rejoining := time.Now()
		if err := rejoin(ctx, &f, network, service, container); err != nil {
			t.Fatalf("rejoin minority Store: %v", err)
		}
		disconnected.Store(false)
		f.waitReplicasCaughtUp(ctx)
		t.Logf("minority Store %s caught up %d ms after rejoin began", service, time.Since(rejoining).Milliseconds())
		direct := qualificationDirect(t, filepath.Dir(f.env), f.startWire().seeds(), sdk.DefaultKeyspace)
		for _, event := range events {
			confirmed := event.Reconciled == "receipt confirmed"
			for _, path := range []struct {
				name  string
				space kvKeyspace
			}{{"Gateway", space}, {"Direct", direct}} {
				verdict, err := probeReceipt(ctx, path.space, event.write, event.revision)
				t.Logf("after rejoin %s sequence=%d original=%s result=%q err=%v", path.name, event.Sequence, event.Outcome, verdict, err)
				present := verdict == "receipt confirmed"
				if err != nil || (confirmed && !present) || (present && (event.Outcome == "condition_failed" || event.Outcome == "conflict")) {
					t.Errorf("after rejoin %s sequence=%d original=%s verification=%q err=%v", path.name, event.Sequence, event.Outcome, verdict, err)
				}
				confirmed = confirmed || present
			}
		}
	})
	t.Run("one Store process stops", func(t *testing.T) {
		f := *fixture
		f.t = t
		service := f.leaderStoreService(ctx, []byte{0x10})
		var stopped atomic.Bool
		t.Cleanup(func() {
			if stopped.Load() {
				compose(t, f.env, "start", service)
			}
		})
		f.exerciseFault(ctx, "store-stop", service, func() error {
			_, err := f.dockerCompose(ctx, "kill", service)
			stopped.Store(err == nil)
			return err
		})
		compose(t, f.env, "start", service)
		stopped.Store(false)
		f.waitReplicasCaughtUp(ctx)
	})
	t.Run("one Gateway process stops", func(t *testing.T) {
		f := *fixture
		f.t = t
		t.Cleanup(func() { compose(t, f.env, "start", "gateway-1") })
		f.exerciseFault(ctx, "gateway-stop", "gateway-1", func() error {
			_, err := f.dockerCompose(ctx, "kill", "gateway-1")
			return err
		})
	})
}

func rejoin(ctx context.Context, f *releaseFixture, network, service, container string) error {
	f.t.Helper()
	rejoin, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	_, err := f.command(rejoin, "docker", "network", "connect", "--alias", service, network, container)
	return err
}
