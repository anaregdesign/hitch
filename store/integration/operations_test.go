package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	admin "github.com/anaregdesign/hitch/pb/hitch/admin/v1"
	"github.com/anaregdesign/hitch/pb/hitch/admin/v1/adminv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
)

func TestPhysicalOrderingCompose(t *testing.T) {
	env := os.Getenv("HITCH_COMPOSE_SORT_ENV")
	if env == "" {
		t.Skip("set HITCH_COMPOSE_SORT_ENV to a running fresh operations fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	public := topologyGateway(t, env)
	operator := loadOpsCredentials(t, filepath.Dir(env), "operator", identity.Identity{Role: identity.OperatorRole, ID: "test-operator"})
	const count = 256
	expected := make(map[string]string, count)
	keyFor := func(i int) []byte { return binary.BigEndian.AppendUint32([]byte{0x13, 's'}, uint32(i)) }
	awaitGateway(t, ctx, public, keyFor(0))
	for start := count - 1; start >= 0; start -= 32 {
		request := &kv.ApplyRequest{Keyspace: "default"}
		for i := start; i > start-32; i-- {
			key, value := keyFor(i), bytes.Repeat([]byte{byte(i)}, 4096)
			expected[string(key)] = string(value)
			request.Mutations = append(request.Mutations, &kv.Mutation{Key: key, Operation: &kv.Mutation_PutValue{PutValue: value}})
		}
		result, err := public.Apply(ctx, connect.NewRequest(request))
		if err != nil || result.Msg.GetApplied() == nil {
			t.Fatalf("write ordering fixture: %v, %v", result, err)
		}
	}
	busy := `hitch_store_maintenance_deferred_total{reason="foreground"}`
	completed := `hitch_store_maintenance_duration_seconds_count{outcome="completed"}`
	scrapeLocal := func() string { return scrape(ctx, t, operator.ClientTLS(identity.Store(1)), 18441) }
	initial := scrapeLocal()
	readCount := 0
	loadBegan := time.Now()
	for metricValue(scrapeLocal(), busy) <= metricValue(initial, busy) {
		if ctx.Err() != nil {
			t.Fatal("scheduler did not report foreground pressure")
		}
		for range 20 {
			result := awaitGateway(t, ctx, public, keyFor(readCount%count))
			if string(result.GetRecord().GetValue()) != expected[string(keyFor(readCount%count))] {
				t.Fatal("successful foreground read lost an acknowledged value")
			}
			readCount++
			time.Sleep(30 * time.Millisecond)
		}
	}
	t.Logf("Store deferred sorting after %d acknowledged foreground reads in %s", readCount, time.Since(loadBegan).Round(time.Millisecond))
	quiet := scrapeLocal()
	for current := quiet; ; current = scrapeLocal() {
		if metricValue(current, completed) > metricValue(quiet, completed) {
			t.Logf("Store completed a physical ordering check at idle; bytes unlinked=%d; sampled apply lag=%d",
				metricValue(current, "hitch_store_maintenance_unlinked_bytes_total")-metricValue(quiet, "hitch_store_maintenance_unlinked_bytes_total"),
				metricValue(current, "hitch_store_raft_max_apply_lag_entries"))
			break
		}
		if ctx.Err() != nil {
			t.Fatal("scheduler did not complete idle ordering")
		}
		time.Sleep(200 * time.Millisecond)
	}
	request := &kv.ScanRequest{Keyspace: "default", Range: &kv.KeyRange{Start: []byte{0x13}, End: []byte{0x14}}, Limit: 64}
	seen := 0
	for {
		result, err := public.Scan(ctx, connect.NewRequest(request))
		if err != nil {
			t.Fatal(err)
		}
		for _, record := range result.Msg.Records {
			if !bytes.Equal(record.Key, keyFor(seen)) || string(record.Value) != expected[string(record.Key)] {
				t.Fatalf("physical ordering changed logical record %d", seen)
			}
			seen++
		}
		request.PageToken = result.Msg.NextPageToken
		if len(request.PageToken) == 0 {
			break
		}
	}
	if seen != count {
		t.Fatalf("after sorting, read %d of %d acknowledged records", seen, count)
	}
}

func TestOperationalSurfaces(t *testing.T) {
	env := os.Getenv("HITCH_COMPOSE_OPS_ENV")
	if env == "" {
		t.Skip("set HITCH_COMPOSE_OPS_ENV to the running operations fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 65*time.Second)
	defer cancel()
	root := filepath.Dir(env)
	public := topologyGateway(t, env)
	left, right := []byte{0x43, 'o'}, []byte{0xd3, 'o'}
	awaitGateway(t, ctx, public, left)
	for _, keys := range [][][]byte{{left}, {left, right}} {
		request := &kv.ApplyRequest{Keyspace: "default"}
		for _, key := range keys {
			request.Mutations = append(request.Mutations, &kv.Mutation{Key: key, Operation: &kv.Mutation_PutValue{PutValue: []byte("operations")}})
		}
		result, err := public.Apply(ctx, connect.NewRequest(request))
		if err != nil || result.Msg.GetApplied() == nil {
			t.Fatalf("prepare operational fixture = %v, %v", result, err)
		}
	}
	operator := loadOpsCredentials(t, root, "operator", identity.Identity{Role: identity.OperatorRole, ID: "test-operator"})
	for _, fixture := range []struct {
		name     string
		port     int
		expected identity.Identity
		target   *admin.InstanceTarget
	}{
		{"gateway-1", 18451, identity.Identity{Role: identity.GatewayRole, ID: "gateway-1"}, &admin.InstanceTarget{Instance: &admin.InstanceTarget_GatewayId{GatewayId: "gateway-1"}}},
		{"store-1", 18441, identity.Store(1), &admin.InstanceTarget{Instance: &admin.InstanceTarget_StoreId{StoreId: 1}}},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			rotateFixture(ctx, t, root, operator, fixture.name, fixture.port, fixture.expected, fixture.target)
		})
	}
	gatewayIdentity := identity.Identity{Role: identity.GatewayRole, ID: "gateway-1"}
	gatewayMetrics := scrape(ctx, t, operator.ClientTLS(gatewayIdentity), 18451)
	for _, series := range []string{
		"hitch_gateway_rpc_duration_seconds_bucket", "hitch_gateway_apply_total{mode=\"1pc\",outcome=\"ok\"}",
		"hitch_gateway_apply_total{mode=\"2pc\",outcome=\"ok\"}", "hitch_gateway_route_refreshes_total",
	} {
		if !strings.Contains(gatewayMetrics, series) {
			t.Fatalf("Gateway metrics missing %s", series)
		}
	}
	storeMetrics := scrape(ctx, t, operator.ClientTLS(identity.Store(1)), 18441)
	for _, series := range []string{
		"hitch_store_rpc_duration_seconds_bucket", "hitch_store_raft_groups", "hitch_store_raft_elections_observed_total",
		"hitch_store_unresolved_intents", "hitch_store_recovery_completed_total", "hitch_store_tarp_live_bytes",
	} {
		if !strings.Contains(storeMetrics, series) {
			t.Fatalf("Store metrics missing %s", series)
		}
	}
	if record := transactionGet(t, ctx, public, "default", right); record == nil || string(record.Value) != "operations" {
		t.Fatal("rotations changed previously acknowledged data")
	}
	observeStoreRecovery(ctx, t, env, operator, public, left)
}

func observeStoreRecovery(ctx context.Context, t *testing.T, env string, operator *identity.Credentials, public publicGetter, key []byte) {
	t.Helper()
	f := &fixture{t: t, env: env, setup: make(map[uint64]endpoint)}
	for id := uint64(1); id <= 3; id++ {
		f.setup[id] = f.client(id, "coordinator", identity.Identity{Role: identity.CoordinatorRole, ID: coordinator})
	}
	primaryKey, secondary := []byte{0x60, 'o'}, []byte{0xb1, 'o'}
	f.prepareTransaction(primaryKey, secondary, "abandoned operations fixture")
	primary := f.lookup(txnPhysical(primaryKey), 0)
	secondaryRoute := f.lookup(txnPhysical(secondary), 0)
	scrapeStore := func(id uint64) string {
		return scrape(ctx, t, operator.ClientTLS(identity.Store(id)), 18440+int(id))
	}
	if count := metricValue(scrapeStore(leaderStore(secondaryRoute)), "hitch_store_unresolved_intents"); count == 0 {
		t.Fatal("prewritten secondary was not visible in the Store metrics")
	}
	victim := leaderStore(primary)
	name := fmt.Sprintf("store-%d", victim)
	const elections = "hitch_store_raft_elections_observed_total"
	before := make(map[uint64]uint64)
	for id := uint64(1); id <= 3; id++ {
		if id != victim {
			before[id] = metricValue(scrapeStore(id), elections)
		}
	}
	f.compose("kill", name)
	t.Cleanup(func() { f.compose("start", name) })
	newPrimary := f.lookup(txnPhysical(primaryKey), victim)
	newLeader := leaderStore(newPrimary)
	reply := awaitGateway(t, ctx, public, key)
	if string(reply.GetRecord().GetValue()) != "operations" {
		t.Fatal("leader loss changed acknowledged data")
	}
	if actual := metricValue(scrapeStore(newLeader), elections); actual <= before[newLeader] {
		t.Fatalf("Store %d observed no election following Store %d loss, before %d after %d", newLeader, victim, before[newLeader], actual)
	}
	for {
		observed := scrapeStore(newLeader)
		if metricValue(observed, "hitch_store_recovery_expiry_decisions_total") > 0 && metricValue(observed, "hitch_store_recovery_completed_total") > 0 {
			t.Logf("pending secondary appeared in metrics; Store %d election and recovery counters advanced after stopping Store %d", newLeader, victim)
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("abandoned transaction recovery did not advance Store metrics")
		case <-time.After(150 * time.Millisecond):
		}
	}
}

func metricValue(metrics, name string) uint64 {
	for line := range strings.SplitSeq(metrics, "\n") {
		if value, ok := strings.CutPrefix(line, name+" "); ok {
			parsed, _ := strconv.ParseUint(value, 10, 64)
			return parsed
		}
	}
	return 0
}

func awaitGateway(t *testing.T, ctx context.Context, public publicGetter, key []byte) *kv.GetResponse {
	t.Helper()
	for {
		callCtx, cancel := context.WithTimeout(ctx, time.Second)
		response, err := public.Get(callCtx, connect.NewRequest(&kv.GetRequest{Keyspace: "default", Key: key}))
		cancel()
		if err == nil {
			return response.Msg
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Gateway unavailable: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

type publicGetter interface {
	Get(context.Context, *connect.Request[kv.GetRequest]) (*connect.Response[kv.GetResponse], error)
}

func rotateFixture(ctx context.Context, t *testing.T, root string, operator *identity.Credentials, name string, port int, expected identity.Identity, target *admin.InstanceTarget) {
	t.Helper()
	url := fmt.Sprintf("https://localhost:%d", port)
	config := operator.ClientTLS(expected)
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig = config
	defer transport.CloseIdleConnections()
	client := adminv1connect.NewCredentialAdminServiceClient(&http.Client{Transport: transport}, url)
	current := opsCredentialGeneration(t, root, name, expected)
	next := opsCredentialGeneration(t, root, name+"-next", expected)
	cert := readOpsFile(t, filepath.Join(root, name+"-next", "cert.pem"))
	key := readOpsFile(t, filepath.Join(root, name+"-next", "key.pem"))
	request := func(generation [32]byte) (*connect.Response[admin.RotateCredentialsResponse], error) {
		return client.RotateCredentials(ctx, connect.NewRequest(&admin.RotateCredentialsRequest{Target: target, DesiredGeneration: generation[:]}))
	}
	wrong := &admin.RotateCredentialsRequest{DesiredGeneration: next[:]}
	if expected.Role == identity.StoreRole {
		wrong.Target = &admin.InstanceTarget{Instance: &admin.InstanceTarget_StoreId{StoreId: 9}}
	} else {
		wrong.Target = &admin.InstanceTarget{Instance: &admin.InstanceTarget_GatewayId{GatewayId: "wrong-target"}}
	}
	if _, err := client.RotateCredentials(ctx, connect.NewRequest(wrong)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("wrong rotation target = %v", err)
	}
	nonOperator := loadOpsCredentials(t, root, "client", identity.Identity{Role: identity.ClientRole, ID: "test-client"})
	unprivilegedTransport := http.DefaultTransport.(*http.Transport).Clone()
	unprivilegedTransport.Proxy = nil
	unprivilegedTransport.TLSClientConfig = nonOperator.ClientTLS(expected)
	defer unprivilegedTransport.CloseIdleConnections()
	unprivileged := adminv1connect.NewCredentialAdminServiceClient(&http.Client{Transport: unprivilegedTransport}, url)
	if _, err := unprivileged.RotateCredentials(ctx, connect.NewRequest(&admin.RotateCredentialsRequest{Target: target, DesiredGeneration: next[:]})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("non-operator rotation = %v", err)
	}

	invalid := admin.CredentialRotationFailureReason_CREDENTIAL_ROTATION_FAILURE_REASON_INVALID_REPLACEMENT
	waitForInvalidCandidate := func() {
		t.Helper()
		for cut := time.Now().Add(5 * time.Second); ; {
			_, err := request(next)
			if matchesRotationFailure(err, current, invalid) {
				return
			}
			if err == nil || time.Now().After(cut) {
				t.Fatalf("want rotation failure %v with active generation %x, got %v", invalid, current, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	stageOpsFile(t, filepath.Join(root, name, "key.pem"), key)
	waitForInvalidCandidate()
	if expected.Role == identity.GatewayRole {
		coordinator := coordinatorDirectory(name)
		coordinatorKey := readOpsFile(t, filepath.Join(root, coordinator+"-next", "key.pem"))
		coordinatorCert := readOpsFile(t, filepath.Join(root, coordinator+"-next", "cert.pem"))
		stageOpsFile(t, filepath.Join(root, coordinator, "key.pem"), coordinatorKey)
		stageOpsFile(t, filepath.Join(root, name, "cert.pem"), cert)
		waitForInvalidCandidate()
		stageOpsFile(t, filepath.Join(root, coordinator, "cert.pem"), coordinatorCert)
	} else {
		stageOpsFile(t, filepath.Join(root, name, "cert.pem"), cert)
	}
	loseReply := &rotationReplyLoss{transport: transport}
	lossClient := adminv1connect.NewCredentialAdminServiceClient(&http.Client{Transport: loseReply}, url)
	for cut := time.Now().Add(5 * time.Second); ; {
		_, err := lossClient.RotateCredentials(ctx, connect.NewRequest(&admin.RotateCredentialsRequest{Target: target, DesiredGeneration: next[:]}))
		if errors.Is(err, errRotationReplyLost) {
			break
		}
		if err == nil || time.Now().After(cut) {
			t.Fatalf("could not intercept the successfully applied rotation response: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	activate := func(desired [32]byte) {
		t.Helper()
		for cut := time.Now().Add(5 * time.Second); ; {
			response, err := request(desired)
			if err == nil || time.Now().After(cut) {
				if err != nil || !bytes.Equal(response.Msg.GetActiveGeneration(), desired[:]) {
					t.Fatalf("activate generation %x = %v, %v", desired, response, err)
				}
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	activate(next)
	block, _ := pem.Decode(cert)
	if block == nil {
		t.Fatal("replacement certificate is missing")
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	dial := tls.Dialer{NetDialer: &net.Dialer{}, Config: config}
	connection, err := dial.DialContext(ctx, "tcp", fmt.Sprintf("localhost:%d", port))
	if err != nil {
		t.Fatal(err)
	}
	state := connection.(*tls.Conn).ConnectionState()
	connection.Close()
	if state.PeerCertificates[0].SerialNumber.Cmp(leaf.SerialNumber) != 0 {
		t.Fatal("fresh TLS handshake still used the original certificate")
	}

	caPath := filepath.Join(root, name, "ca.pem")
	bundle := append(readOpsFile(t, caPath), readOpsFile(t, filepath.Join(root, "rollover-ca.pem"))...)
	stageOpsFile(t, caPath, bundle)
	rollover := opsCredentialGeneration(t, root, name, expected)
	if rollover == next {
		t.Fatal("expanding the trust bundle did not change the generation")
	}
	activate(rollover)
	_, err = request(next)
	mismatch := admin.CredentialRotationFailureReason_CREDENTIAL_ROTATION_FAILURE_REASON_GENERATION_MISMATCH
	if !matchesRotationFailure(err, rollover, mismatch) {
		t.Fatalf("want rotation failure %v with active generation %x, got %v", mismatch, rollover, err)
	}
}

func coordinatorDirectory(gatewayDirectory string) string {
	return "coordinator-" + strings.TrimPrefix(gatewayDirectory, "gateway-")
}

func opsCredentialGeneration(t *testing.T, root, directory string, expected identity.Identity) [sha256.Size]byte {
	t.Helper()
	if expected.Role == identity.StoreRole {
		return loadOpsCredentials(t, root, directory, expected).Generation()
	}
	serverChain := opsCertificateDER(t, filepath.Join(root, directory, "cert.pem"))
	coordinatorChain := opsCertificateDER(t, filepath.Join(root, coordinatorDirectory(directory), "cert.pem"))
	otherChain := opsCertificateDER(t, filepath.Join(root, "other-coordinator", "cert.pem"))
	operatorChain := opsCertificateDER(t, filepath.Join(root, "gateway-operator", "cert.pem"))
	anchors := opsCertificateDER(t, filepath.Join(root, directory, "ca.pem"))
	slices.SortFunc(anchors, bytes.Compare)
	anchors = slices.CompactFunc(anchors, bytes.Equal)
	digest := sha256.New()
	digest.Write([]byte("hitch-gateway-credentials-v1\x00"))
	for _, certificates := range [][][]byte{serverChain, coordinatorChain, otherChain, operatorChain, anchors} {
		digest.Write(binary.BigEndian.AppendUint32(nil, uint32(len(certificates))))
		for _, cert := range certificates {
			digest.Write(binary.BigEndian.AppendUint32(nil, uint32(len(cert))))
			digest.Write(cert)
		}
	}
	var generation [sha256.Size]byte
	digest.Sum(generation[:0])
	return generation
}

func opsCertificateDER(t *testing.T, path string) [][]byte {
	t.Helper()
	var certificates [][]byte
	for data := bytes.TrimSpace(readOpsFile(t, path)); len(data) > 0; {
		block, rest := pem.Decode(data)
		if block == nil || block.Type != "CERTIFICATE" {
			t.Fatalf("invalid PEM certificate in %s", path)
		}
		certificates = append(certificates, block.Bytes)
		data = bytes.TrimSpace(rest)
	}
	if len(certificates) == 0 {
		t.Fatalf("no PEM certificates in %s", path)
	}
	return certificates
}

var errRotationReplyLost = errors.New("discarded the successfully applied credential rotation response")

type rotationReplyLoss struct{ transport http.RoundTripper }

func (r *rotationReplyLoss) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := r.transport.RoundTrip(request)
	if err != nil || response.StatusCode != http.StatusOK {
		return response, err
	}
	_, _ = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
	return nil, errRotationReplyLost
}

func matchesRotationFailure(err error, active [32]byte, reason admin.CredentialRotationFailureReason) bool {
	var rpcErr *connect.Error
	if !errors.As(err, &rpcErr) {
		return false
	}
	for _, detail := range rpcErr.Details() {
		value, err := detail.Value()
		if failure, ok := value.(*admin.CredentialRotationFailure); err == nil && ok && failure.GetReason() == reason && bytes.Equal(failure.GetActiveGeneration(), active[:]) {
			return true
		}
	}
	return false
}

func readOpsFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func stageOpsFile(t *testing.T, path string, data []byte) {
	t.Helper()
	// Keep the fixture inode stable across the Docker Desktop host bind mount.
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func loadOpsCredentials(t *testing.T, root, name string, expected identity.Identity) *identity.Credentials {
	t.Helper()
	creds, err := identity.Load(identity.Files{
		CertFile: filepath.Join(root, name, "cert.pem"), KeyFile: filepath.Join(root, name, "key.pem"),
		CAFile: filepath.Join(root, name, "ca.pem"),
	}, expected)
	if err != nil {
		t.Fatal(err)
	}
	return creds
}

func scrape(ctx context.Context, t *testing.T, config *tls.Config, port int) string {
	t.Helper()
	body, err := fetchMetrics(ctx, config, port)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func fetchMetrics(ctx context.Context, config *tls.Config, port int) (string, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig = config
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("https://localhost:%d/metrics", port), nil)
	if err != nil {
		return "", err
	}
	response, err := client.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return "", fmt.Errorf("metrics returned %s", response.Status)
	}
	body, err := io.ReadAll(response.Body)
	return string(body), err
}
