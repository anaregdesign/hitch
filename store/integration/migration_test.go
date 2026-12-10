package integration

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func testPublishedClusterMigrationCompose(t *testing.T, migrationWrapper string) {
	sourceEnv := os.Getenv("HITCH_COMPOSE_BACKUP_SOURCE_ENV")
	restoreEnv := os.Getenv("HITCH_COMPOSE_BACKUP_RESTORE_ENV")
	if sourceEnv == "" || restoreEnv == "" || sourceEnv == restoreEnv {
		t.Fatal("published migration requires two distinct fresh Compose fixtures")
	}
	helperImage := os.Getenv("HITCH_MIGRATION_HELPER_IMAGE")
	destStoreImage := os.Getenv("HITCH_RELEASE_STORE_IMAGE")
	smokeBinary := os.Getenv("HITCH_MIGRATION_SMOKE_BINARY")
	if helperImage == "" || destStoreImage == "" || !filepath.IsAbs(smokeBinary) || !filepath.IsAbs(migrationWrapper) {
		t.Fatal("published migration requires pinned helper/destination Store images and absolute probe and wrapper paths")
	}
	sourceTag := os.Getenv("HITCH_MIGRATION_SOURCE_TAG")
	if sourceTag != "v0.4.0" {
		t.Fatalf("unsupported published migration source %q (expected v0.4.0)", sourceTag)
	}
	sourceCert := "coordinator"
	sourceIdentity := identity.Identity{Role: identity.CoordinatorRole, ID: coordinator}
	t.Logf("published migration source %s uses %s identity %s for Store RPCs", sourceTag, sourceIdentity.Role, sourceIdentity.ID)

	compose := func(ctx context.Context, env string, options []string, args ...string) (string, error) {
		return runComposeCommand(ctx, migrationWrapper, env, options, args...)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	output, err := compose(ctx, sourceEnv, nil, "up", "-d", "--no-build", "store-1", "store-2", "store-3", "gateway-1")
	if err != nil {
		t.Fatalf("start v0.4.0 backup source: %v\n%s", err, output)
	}

	f := &fixture{t: t, env: sourceEnv, setup: make(map[uint64]endpoint)}
	var admins []endpoint
	for id := uint64(1); id <= 3; id++ {
		f.setup[id] = f.client(id, sourceCert, sourceIdentity)
		admins = append(admins, f.client(id, "operator", identity.Identity{Role: identity.OperatorRole, ID: "test-operator"}))
	}
	v04Public := newV04GatewayClient(t, sourceEnv)
	key, upper := restoreBinaryKey(), []byte{0xc2, 'b'}
	v04Public.awaitReady(t, ctx, key)

	// Seed numeric v0.4.0 Keyspaces covering out-of-order mappings (3=app-2, 4=app, 5=app/v2),
	// prefix-adjacent names ("app", "app-2", "app/v2"), binary keys (0x48, 0x00, 0xff),
	// empty values, and a cross-shard 2PC across the v0.4.0 default split (1:80).
	v04Public.put(t, ctx, 1, key, "")
	v04Public.put(t, ctx, 1, upper, "source upper shard")
	v04Public.put(t, ctx, 2, key, "source namespace 2")
	v04Public.put(t, ctx, 3, key, "prefix app-2")
	v04Public.put(t, ctx, 4, key, "prefix app")
	v04Public.put(t, ctx, 5, key, "prefix app/v2")
	v04Public.put(t, ctx, 17, key, "")
	writeV04MigrationTransaction(t, ctx, f, v04Public)

	lastAck := time.Now()
	get := v04Public.get(t, ctx, 1, key)
	if len(get.GetReadView()) == 0 || len(get.GetRecord().GetRevision()) == 0 {
		t.Fatalf("v0.4.0 read view and revision = %v", get)
	}
	scan := v04Public.scan(t, ctx, 1, 1)
	if len(scan.GetNextPageToken()) == 0 {
		t.Fatalf("v0.4.0 scan cursor = %v", scan)
	}

	abandoned := v04PrepareAbandonedTransaction(t, ctx, f, sourceEnv, sourceCert, sourceIdentity, []byte{0x51, 'p'}, []byte{0xa2, 'p'}, "not committed before cut")
	split := v04Physical(1, []byte{0x9a})
	parent := f.lookup(split, 0)
	id := operationID(t, parent.Target.ClusterIncarnation)
	submitChange(t, admins, &cluster.SubmitTopologyChangeRequest{Id: id,
		Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{Target: parent.Target, PhysicalSplitKey: split}},
	})
	if output, err := compose(ctx, sourceEnv, nil, "stop", "gateway-1"); err != nil {
		t.Fatalf("withdraw source Gateway ingress: %v\n%s", err, output)
	}
	assertFixturePortsClosed(t, 18451)
	t.Log("source public Gateway closed before starting the backup fence")

	cutOptions := []string{"HITCH_COMPOSE_BACKUP_CUT_ID=integration-cut"}
	cut := func(args ...string) string {
		t.Helper()
		output, err := compose(ctx, sourceEnv, cutOptions, append([]string{"-f", "../../deploy/compose/backup.yaml"}, args...)...)
		if err != nil {
			t.Fatalf("backup Compose %v: %v\n%s", args, err, output)
		}
		return output
	}
	cut("up", "-d", "--no-build", "store-1", "store-2", "store-3")
	awaitChange(t, admins, id)

	for id := uint64(1); id <= 3; id++ {
		f.setup[id] = f.client(id, "store-1", identity.Store(1))
	}
	primary := f.lookup(v04Physical(1, abandoned.primaryKey), 0)
	for {
		status := v04GetPrimaryStatus(t, ctx, sourceEnv, leaderStore(primary), "store-1", identity.Store(1), primary.Target, abandoned.rawTxnRef)
		if status.GetRolledBack() != nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("pending primary did not expire while the cut was fenced")
		case <-time.After(100 * time.Millisecond):
		}
	}

	fencedCtx, finish := context.WithTimeout(ctx, 2*time.Second)
	statusCode, body := v04StoreGet(t, fencedCtx, sourceEnv, leaderStore(primary), sourceCert, sourceIdentity, primary.Target, 1, abandoned.primaryKey)
	finish()
	if statusCode != http.StatusServiceUnavailable || !strings.Contains(body, "quiescing") {
		t.Fatalf("source coordinator during backup cut returned HTTP %d: %s", statusCode, body)
	}
	t.Log("source split terminated, abandoned primary rolled back, and the source coordinator was fenced")
	awaitMigrationDrain(t, ctx, sourceEnv)

	cut("stop", "gateway-1", "store-1", "store-2", "store-3")
	cutoffAge := time.Since(lastAck)
	limited := append([]string{}, cutOptions...)
	limited = append(limited, "HITCH_COMPOSE_BACKUP_SOURCES=/sources/1")
	output, err = compose(ctx, sourceEnv, limited, "-f", "../../deploy/compose/backup.yaml", "run", "--rm", "cluster-backup")
	if err == nil || !strings.Contains(output, "at least two stopped Store directories are required") {
		t.Fatalf("capture with one Store = %v\n%s", err, output)
	}
	sourceCapture := strings.TrimSpace(cut("run", "--rm", "cluster-backup"))
	t.Logf("v0.4.0 format-1 backup after split and pending transaction recovery: %s", sourceCapture)
	if !strings.Contains(sourceCapture, "logical_sha256=") {
		t.Fatal("v0.4.0 backup did not report its logical digest")
	}
	output, err = compose(ctx, sourceEnv, cutOptions, "-f", "../../deploy/compose/backup.yaml", "run", "--rm", "cluster-backup")
	if err == nil || !strings.Contains(output, "create fresh backup destination") {
		t.Fatalf("recapture attempted to replace the completed backup: %v\n%s", err, output)
	}
	cut("--profile", "*", "down")

	project, found := strings.CutPrefix(strings.SplitN(string(readOpsFile(t, sourceEnv)), "\n", 2)[0], "COMPOSE_PROJECT_NAME=")
	if !found || project == "" {
		t.Fatal("source fixture has no Compose project name")
	}
	format1Volume := project + "_backup-data"
	migratedVolume := project + "_migrated-backup-data"

	// v0.5.0 Store must reject the untranslated Format-1 backup cut directly.
	assertRestoreRejectsVolume(t, ctx, compose, restoreEnv, format1Volume, "unsupported or incomplete cluster backup manifest")
	t.Log("v0.5.0 Store rejected untranslated v0.4.0 format-1 backup cut before translation")

	if out, err := exec.CommandContext(ctx, "docker", "volume", "create", "--label", "com.docker.compose.project="+project, migratedVolume).CombinedOutput(); err != nil {
		t.Fatalf("create migrated backup volume: %v\n%s", err, out)
	}
	migratedCapture := translateFormat1BackupCut(t, ctx, destStoreImage, format1Volume, migratedVolume)
	verifyRejectedBackup(t, ctx, compose, restoreEnv, migratedVolume, helperImage)

	var restoreNetwork string
	restored := runRestoreAndVerify(t, ctx, compose, restoreEnv, migratedVolume, helperImage, 4,
		primary.Target.ClusterIncarnation, get.GetReadView(), scan.GetNextPageToken(), get.GetRecord().GetRevision(), cutoffAge,
		func(firstVerifyOutput, network string) {
			restoreNetwork = network
			verifyPublishedCut(t, ctx, helperImage, format1Volume, sourceCapture, migratedVolume, migratedCapture, firstVerifyOutput)
		})

	lowRec := transactionGet(t, ctx, restored, "default", []byte{0x49, 'c'})
	highRec := transactionGet(t, ctx, restored, "default", []byte{0xa5, 'c'})
	if lowRec == nil || highRec == nil ||
		string(lowRec.Value) != "legacy 2PC lower" || string(highRec.Value) != "legacy 2PC upper" ||
		len(lowRec.Revision) == 0 || !bytes.Equal(lowRec.Revision, highRec.Revision) {
		t.Fatalf("migrated 2PC records lost values or atomic revision: low=%v high=%v", lowRec, highRec)
	}
	verifyMigrationReadback(t, ctx, compose, restoreEnv, restoreNetwork, helperImage, smokeBinary)
}

func translateFormat1BackupCut(t *testing.T, ctx context.Context, storeImage, format1Volume, migratedVolume string) string {
	t.Helper()
	baseArgs := append([]string{"run", "--rm", "--network", "none", "--entrypoint", "/usr/local/bin/hitch-migrate-backup"}, migrationProbeFlags()...)
	baseArgs = append(baseArgs, "--volume", format1Volume+":/source:ro", "--volume", migratedVolume+":/var/lib/hitch")

	// 1. CLI flags must be rejected per Startup configuration contract.
	if out, err := exec.CommandContext(ctx, "docker", append(append([]string{}, baseArgs...), storeImage, "--help")...).CombinedOutput(); err == nil ||
		!strings.Contains(string(out), "rejects command-line arguments") {
		t.Fatalf("hitch-migrate-backup accepted CLI arguments: %v\n%s", err, out)
	}

	// 2. Omitting needed source ID 17 under default reject policy must fail closed without publishing /var/lib/hitch/cut.
	incompleteEnv := []string{
		"--env", "HITCH_MIGRATE_SOURCE_DIR=/source/cut",
		"--env", "HITCH_MIGRATE_DEST_DIR=/var/lib/hitch/cut",
		"--env", "HITCH_MIGRATE_KEYSPACE_MAP=1=default,2=secondary,3=app-2,4=app,5=app/v2",
	}
	if out, err := exec.CommandContext(ctx, "docker", append(append(append([]string{}, baseArgs...), incompleteEnv...), storeImage)...).CombinedOutput(); err == nil ||
		!strings.Contains(string(out), "unmapped keyspace_id 17") {
		t.Fatalf("hitch-migrate-backup accepted incomplete mapping: %v\n%s", err, out)
	}

	// 3. Translate with out-of-order mappings (3=app-2, 4=app, 5=app/v2), prefix-adjacent Keyspaces,
	// a bare Keyspace split boundary ("app-2:"), and interior split boundaries ("default:80,default:9a").
	validEnv := []string{
		"--env", "HITCH_MIGRATE_SOURCE_DIR=/source/cut",
		"--env", "HITCH_MIGRATE_DEST_DIR=/var/lib/hitch/cut",
		"--env", "HITCH_MIGRATE_KEYSPACE_MAP=1=default,2=secondary,3=app-2,4=app,5=app/v2,17=empty-check",
		"--env", "HITCH_MIGRATE_SPLITS=app-2:,default:80,default:9a",
	}
	out, err := exec.CommandContext(ctx, "docker", append(append(append([]string{}, baseArgs...), validEnv...), storeImage)...).CombinedOutput()
	if err != nil {
		t.Fatalf("hitch-migrate-backup failed: %v\n%s", err, out)
	}
	migrated := strings.TrimSpace(string(out))
	t.Logf("offline format-1 -> format-2 translation: %s", migrated)
	if !strings.Contains(migrated, "to format 2 with 4 shards") || !strings.Contains(migrated, "logical_sha256=") {
		t.Fatalf("unexpected hitch-migrate-backup output: %s", migrated)
	}
	if evidence := os.Getenv("HITCH_MIGRATION_EVIDENCE"); evidence != "" {
		idOut, err := exec.CommandContext(ctx, "docker", "image", "inspect", "-f", "{{.Id}}", storeImage).Output()
		if err != nil {
			t.Fatalf("inspect migrator Store image: %v", err)
		}
		line := fmt.Sprintf("/hitch-migrate-backup %s %s\n", storeImage, strings.TrimSpace(string(idOut)))
		if err := os.WriteFile(filepath.Join(evidence, "migrator-image.txt"), []byte(line), 0o600); err != nil {
			t.Fatalf("record migrator image evidence: %v", err)
		}
	}
	return migrated
}

func v04Physical(id uint32, key []byte) []byte {
	out := make([]byte, 4+len(key))
	binary.BigEndian.PutUint32(out[:4], id)
	copy(out[4:], key)
	return out
}

func encodeV04WithKeyspaceID(id uint32, msg proto.Message) ([]byte, error) {
	rest, err := proto.Marshal(msg)
	if err != nil {
		return nil, err
	}
	var prefix []byte
	if id != 0 {
		prefix = protowire.AppendTag(prefix, 1, protowire.VarintType)
		prefix = protowire.AppendVarint(prefix, uint64(id))
	}
	return append(prefix, rest...), nil
}

type v04GatewayClient struct {
	httpClient *http.Client
	origin     string
}

func newV04GatewayClient(t *testing.T, env string) *v04GatewayClient {
	t.Helper()
	dir := filepath.Dir(env)
	credentials, err := identity.Load(identity.Files{
		CertFile: filepath.Join(dir, "client", "cert.pem"),
		KeyFile:  filepath.Join(dir, "client", "key.pem"),
		CAFile:   filepath.Join(dir, "ca.pem"),
	}, identity.Identity{Role: identity.ClientRole, ID: "test-client"})
	if err != nil {
		t.Fatal(err)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig = credentials.ClientTLS(identity.Identity{Role: identity.GatewayRole, ID: "gateway-1"})
	t.Cleanup(transport.CloseIdleConnections)
	return &v04GatewayClient{httpClient: &http.Client{Transport: transport}, origin: "https://localhost:18451"}
}

func (c *v04GatewayClient) unary(ctx context.Context, path string, reqBytes []byte, resp proto.Message) (int, string, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.origin+path, bytes.NewReader(reqBytes))
	if err != nil {
		return 0, "", err
	}
	httpReq.Header.Set("Content-Type", "application/proto")
	httpReq.Header.Set("Connect-Protocol-Version", "1")
	httpResp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return 0, "", err
	}
	defer httpResp.Body.Close()
	raw, err := io.ReadAll(httpResp.Body)
	if err != nil {
		return httpResp.StatusCode, "", err
	}
	if httpResp.StatusCode != http.StatusOK {
		return httpResp.StatusCode, string(raw), fmt.Errorf("HTTP %d: %s", httpResp.StatusCode, raw)
	}
	if err := proto.Unmarshal(raw, resp); err != nil {
		return httpResp.StatusCode, string(raw), err
	}
	return http.StatusOK, "", nil
}

func (c *v04GatewayClient) awaitReady(t *testing.T, ctx context.Context, key []byte) {
	t.Helper()
	reqBytes, err := encodeV04WithKeyspaceID(1, &kv.GetRequest{Key: key})
	if err != nil {
		t.Fatal(err)
	}
	for {
		callCtx, cancel := context.WithTimeout(ctx, time.Second)
		_, _, callErr := c.unary(callCtx, "/hitch.kv.v1.KVService/Get", reqBytes, new(kv.GetResponse))
		cancel()
		if callErr == nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("v0.4.0 Gateway unavailable: %v", callErr)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (c *v04GatewayClient) get(t *testing.T, ctx context.Context, id uint32, key []byte) *kv.GetResponse {
	t.Helper()
	reqBytes, err := encodeV04WithKeyspaceID(id, &kv.GetRequest{Key: key})
	if err != nil {
		t.Fatal(err)
	}
	out := new(kv.GetResponse)
	if _, _, err := c.unary(ctx, "/hitch.kv.v1.KVService/Get", reqBytes, out); err != nil {
		t.Fatalf("v0.4.0 Get(%d, %x): %v", id, key, err)
	}
	return out
}

func (c *v04GatewayClient) scan(t *testing.T, ctx context.Context, id uint32, limit uint32) *kv.ScanResponse {
	t.Helper()
	reqBytes, err := encodeV04WithKeyspaceID(id, &kv.ScanRequest{Limit: limit})
	if err != nil {
		t.Fatal(err)
	}
	out := new(kv.ScanResponse)
	if _, _, err := c.unary(ctx, "/hitch.kv.v1.KVService/Scan", reqBytes, out); err != nil {
		t.Fatalf("v0.4.0 Scan(%d): %v", id, err)
	}
	return out
}

func (c *v04GatewayClient) put(t *testing.T, ctx context.Context, id uint32, key []byte, value string) *kv.ApplyResponse {
	t.Helper()
	return c.apply(t, ctx, id, []*kv.Mutation{{Key: key, Operation: &kv.Mutation_PutValue{PutValue: []byte(value)}}})
}

func (c *v04GatewayClient) apply(t *testing.T, ctx context.Context, id uint32, mutations []*kv.Mutation) *kv.ApplyResponse {
	t.Helper()
	reqBytes, err := encodeV04WithKeyspaceID(id, &kv.ApplyRequest{Mutations: mutations})
	if err != nil {
		t.Fatal(err)
	}
	out := new(kv.ApplyResponse)
	if _, _, err := c.unary(ctx, "/hitch.kv.v1.KVService/Apply", reqBytes, out); err != nil || out.GetApplied() == nil {
		t.Fatalf("v0.4.0 Apply(%d): %v, %v", id, out, err)
	}
	return out
}

func writeV04MigrationTransaction(t *testing.T, ctx context.Context, f *fixture, public *v04GatewayClient) {
	t.Helper()
	low, high := []byte{0x49, 'c'}, []byte{0xa5, 'c'}
	if f.lookup(v04Physical(1, low), 0).Target.ShardId == f.lookup(v04Physical(1, high), 0).Target.ShardId {
		t.Fatal("source 2PC fixture does not span different shards")
	}
	reply := public.apply(t, ctx, 1, []*kv.Mutation{
		{Key: low, Operation: &kv.Mutation_PutValue{PutValue: []byte("legacy 2PC lower")}},
		{Key: high, Operation: &kv.Mutation_PutValue{PutValue: []byte("legacy 2PC upper")}},
	})
	revision := reply.GetApplied().GetRevision()
	if len(revision) == 0 {
		t.Fatalf("source Gateway cross-shard write returned empty revision: %v", reply)
	}
	lower, upper := public.get(t, ctx, 1, low).GetRecord(), public.get(t, ctx, 1, high).GetRecord()
	if !bytes.Equal(lower.GetRevision(), revision) || !bytes.Equal(upper.GetRevision(), revision) ||
		string(lower.GetValue()) != "legacy 2PC lower" || string(upper.GetValue()) != "legacy 2PC upper" {
		t.Fatalf("acknowledged source 2PC did not settle to both values: %v, %v", lower, upper)
	}
	t.Log("published v0.4.0 Gateway acknowledged 1PC writes and both members of a cross-shard 2PC")
}

type v04PreparedTxn struct {
	primaryKey []byte
	rawTxnRef  []byte
}

func v04StoreHTTPClient(t *testing.T, env string, storeID uint64, certFolder string, localIdentity identity.Identity) (*http.Client, string) {
	t.Helper()
	root := filepath.Dir(env)
	credentials, err := identity.Load(identity.Files{
		CertFile: filepath.Join(root, certFolder, "cert.pem"),
		KeyFile:  filepath.Join(root, certFolder, "key.pem"),
		CAFile:   filepath.Join(root, "ca.pem"),
	}, localIdentity)
	if err != nil {
		t.Fatal(err)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig = credentials.ClientTLS(identity.Store(storeID))
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{Transport: transport}, fmt.Sprintf("https://localhost:%d", 18440+storeID)
}

func v04PrepareAbandonedTransaction(
	t *testing.T,
	ctx context.Context,
	f *fixture,
	env, certFolder string,
	localIdentity identity.Identity,
	primary, secondary []byte,
	value string,
) v04PreparedTxn {
	t.Helper()
	primaryRoute := f.lookup(v04Physical(1, primary), 0)
	secondaryRoute := f.lookup(v04Physical(1, secondary), 0)
	rawRef, err := encodeV04WithKeyspaceID(1, &cluster.TxnRef{
		StartTs:            f.allocate(),
		PrimaryKey:         primary,
		ClusterIncarnation: primaryRoute.Target.ClusterIncarnation,
		CoordinatorId:      localIdentity.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, route := range []*cluster.ShardRoute{primaryRoute, secondaryRoute} {
		key := [][]byte{primary, secondary}[i]
		targetBytes, err := proto.Marshal(route.Target)
		if err != nil {
			t.Fatal(err)
		}
		tail := &cluster.PrewriteRequest{
			WriteSet: &cluster.TxnWriteSet{
				Mutations: []*kv.Mutation{{Key: key, Operation: &kv.Mutation_PutValue{PutValue: []byte(value)}}},
			},
		}
		if i == 0 {
			tail.Primary = &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{primary, secondary}}
		}
		tailBytes, err := proto.Marshal(tail)
		if err != nil {
			t.Fatal(err)
		}
		var wire []byte
		wire = protowire.AppendTag(wire, 1, protowire.BytesType)
		wire = protowire.AppendBytes(wire, targetBytes)
		wire = protowire.AppendTag(wire, 2, protowire.BytesType)
		wire = protowire.AppendBytes(wire, rawRef)
		wire = append(wire, tailBytes...)

		storeID := leaderStore(route)
		httpClient, origin := v04StoreHTTPClient(t, env, storeID, certFolder, localIdentity)
		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		req, err := http.NewRequestWithContext(callCtx, http.MethodPost, origin+"/hitch.cluster.v1.TransactionService/Prewrite", bytes.NewReader(wire))
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/proto")
		req.Header.Set("Connect-Protocol-Version", "1")
		resp, err := httpClient.Do(req)
		if err != nil {
			cancel()
			t.Fatalf("v0.4.0 Prewrite %x: %v", key, err)
		}
		respBytes, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		cancel()
		var prewriteResp cluster.PrewriteResponse
		if resp.StatusCode != http.StatusOK || proto.Unmarshal(respBytes, &prewriteResp) != nil || prewriteResp.GetPrepared() == nil {
			t.Fatalf("v0.4.0 Prewrite %x HTTP %d: %s (%v)", key, resp.StatusCode, respBytes, &prewriteResp)
		}
	}
	return v04PreparedTxn{primaryKey: primary, rawTxnRef: rawRef}
}

func v04GetPrimaryStatus(
	t *testing.T,
	ctx context.Context,
	env string,
	storeID uint64,
	certFolder string,
	localIdentity identity.Identity,
	target *cluster.ShardTarget,
	rawTxnRef []byte,
) *cluster.PrimaryStatus {
	t.Helper()
	targetBytes, err := proto.Marshal(target)
	if err != nil {
		t.Fatal(err)
	}
	var wire []byte
	wire = protowire.AppendTag(wire, 1, protowire.BytesType)
	wire = protowire.AppendBytes(wire, targetBytes)
	wire = protowire.AppendTag(wire, 2, protowire.BytesType)
	wire = protowire.AppendBytes(wire, rawTxnRef)

	httpClient, origin := v04StoreHTTPClient(t, env, storeID, certFolder, localIdentity)
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodPost, origin+"/hitch.cluster.v1.TransactionService/GetPrimaryStatus", bytes.NewReader(wire))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/proto")
	req.Header.Set("Connect-Protocol-Version", "1")
	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	respBytes, _ := io.ReadAll(resp.Body)
	var out cluster.GetPrimaryStatusResponse
	if resp.StatusCode != http.StatusOK || proto.Unmarshal(respBytes, &out) != nil {
		t.Fatalf("v0.4.0 GetPrimaryStatus HTTP %d: %s", resp.StatusCode, respBytes)
	}
	return out.GetStatus()
}

func v04StoreGet(
	t *testing.T,
	ctx context.Context,
	env string,
	storeID uint64,
	certFolder string,
	localIdentity identity.Identity,
	target *cluster.ShardTarget,
	keyspaceID uint32,
	key []byte,
) (int, string) {
	t.Helper()
	targetBytes, err := proto.Marshal(target)
	if err != nil {
		t.Fatal(err)
	}
	inner, err := encodeV04WithKeyspaceID(keyspaceID, &kv.GetRequest{Key: key})
	if err != nil {
		t.Fatal(err)
	}
	var wire []byte
	wire = protowire.AppendTag(wire, 1, protowire.BytesType)
	wire = protowire.AppendBytes(wire, targetBytes)
	wire = protowire.AppendTag(wire, 2, protowire.BytesType)
	wire = protowire.AppendBytes(wire, inner)

	httpClient, origin := v04StoreHTTPClient(t, env, storeID, certFolder, localIdentity)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+"/hitch.cluster.v1.StoreKVService/Get", bytes.NewReader(wire))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/proto")
	req.Header.Set("Connect-Protocol-Version", "1")
	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(raw)
}

func awaitMigrationDrain(t *testing.T, ctx context.Context, env string) {
	t.Helper()
	operator := loadOpsCredentials(t, filepath.Dir(env), "operator", identity.Identity{Role: identity.OperatorRole, ID: "test-operator"})
	deadline, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	stable := 0
	var pending []string
	for deadline.Err() == nil {
		pending = pending[:0]
		for id := uint64(1); id <= 3; id++ {
			sample := "\n" + scrape(deadline, t, operator.ClientTLS(identity.Store(id)), 18440+int(id))
			for _, expected := range []string{
				"hitch_store_raft_groups 4",
				"hitch_store_raft_groups_without_leader 0",
				"hitch_store_unresolved_intents 0",
				"hitch_store_raft_max_apply_lag_entries 0",
				"hitch_store_raft_max_replication_lag_entries 0",
			} {
				if !strings.Contains(sample, "\n"+expected+"\n") {
					pending = append(pending, fmt.Sprintf("Store %d: %s", id, expected))
				}
			}
		}
		if len(pending) == 0 {
			stable++
			if stable == 3 {
				t.Log("fenced source sustained three scrapes with four active groups, no unresolved intents and zero Raft lag on all Stores")
				return
			}
		} else {
			stable = 0
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("source Stores did not converge while fenced (stable samples %d, unmet metrics %v)", stable, pending)
}

func migrationProbeFlags() []string {
	return []string{"--pull", "never", "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
		"--user", "65532:65532"}
}

func readCutManifest(t *testing.T, ctx context.Context, image, volume string) backup.Manifest {
	t.Helper()
	cmd := exec.CommandContext(ctx, "docker", "run", "--rm", "--network", "none", "--pull", "never",
		"--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--user", "65532:65532",
		"--volume", volume+":/backup:ro", image, "cat", "/backup/cut/manifest.json")
	raw, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("read completed cut %s: %v\n%s", volume, err, raw)
	}
	var manifest backup.Manifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("decode completed cut %s: %v", volume, err)
	}
	return manifest
}

func verifyPublishedCut(t *testing.T, ctx context.Context, image, format1Volume, sourceCapture, migratedVolume, migratedCapture, live string) {
	t.Helper()
	sourceManifest := readCutManifest(t, ctx, image, format1Volume)
	wantFormat1 := []uint64{2, 0, 7}
	if sourceManifest.Format != 1 || len(sourceManifest.Shards) != len(wantFormat1) ||
		!strings.HasSuffix(strings.TrimSpace(sourceCapture), fmt.Sprintf("logical_sha256=%x", sourceManifest.LogicalHash)) {
		t.Fatalf("unexpected v0.4.0 format-1 cut manifest or digest: %+v (%s)", sourceManifest, sourceCapture)
	}
	for i, shard := range sourceManifest.Shards {
		if shard.Records != wantFormat1[i] {
			t.Fatalf("v0.4.0 format-1 shard %d records = %d, want %d", i, shard.Records, wantFormat1[i])
		}
	}

	migratedManifest := readCutManifest(t, ctx, image, migratedVolume)
	if err := checkPublishedCut(migratedManifest, []uint64{1, 4, 0, 4}, migratedCapture, live); err != nil {
		t.Fatal(err)
	}
}

func checkPublishedCut(manifest backup.Manifest, want []uint64, capture, live string) error {
	if manifest.Format != 2 || len(manifest.Shards) != len(want) ||
		!strings.HasSuffix(strings.TrimSpace(capture), fmt.Sprintf("logical_sha256=%x", manifest.LogicalHash)) {
		return fmt.Errorf("unexpected format, range count or digest in migrated format-2 cut: %s", capture)
	}
	live = "\n" + live
	for i, shard := range manifest.Shards {
		line := fmt.Sprintf("verified range %d records=%d sha256=%x", i, want[i], shard.LogicalHash)
		if shard.Records != want[i] || !strings.Contains(live, "\n"+line+"\n") {
			return fmt.Errorf("cut and live verifier did not both report %q:%s", line, live)
		}
	}
	return nil
}

func TestPublishedCutRequiresEveryLiveDigest(t *testing.T) {
	var manifest backup.Manifest
	manifest.Format = 2
	manifest.LogicalHash[0] = 0xff
	want := []uint64{1, 4, 0, 4}
	manifest.Shards = make([]backup.Shard, len(want))
	var report []string
	for i, count := range want {
		manifest.Shards[i].Records = count
		manifest.Shards[i].LogicalHash[0] = byte(i + 1)
		report = append(report, fmt.Sprintf("verified range %d records=%d sha256=%x\n", i, count, manifest.Shards[i].LogicalHash))
	}
	capture := fmt.Sprintf("Migrated backup cut integration-cut to format 2 with 4 shards and timestamp 16384; logical_sha256=%x\n", manifest.LogicalHash)
	summary := "Verified live restore cut=integration-cut ranges=4\n"
	full := strings.Join(report, "") + summary
	if err := checkPublishedCut(manifest, want, capture, full); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{
		report[0] + report[1] + report[3] + summary,
		report[0] + report[1] + report[2] + strings.Replace(report[3], "0400", "9900", 1) + summary,
	} {
		if err := checkPublishedCut(manifest, want, capture, invalid); err == nil {
			t.Fatalf("accepted a missing or changed range digest:\n%s", invalid)
		}
	}
}

func verifyMigrationReadback(t *testing.T, ctx context.Context, compose composeRunner, env, network, image, binary string) {
	t.Helper()
	for id := 1; id <= 3; id++ {
		container, err := compose(ctx, env, nil, "ps", "-q", fmt.Sprintf("store-%d", id))
		if err != nil || strings.TrimSpace(container) == "" {
			t.Fatalf("find restored Store %d: %v\n%s", id, err, container)
		}
		command := exec.CommandContext(ctx, "docker", "inspect", "-f", "{{range .Mounts}}{{println .Destination}}{{end}}", strings.TrimSpace(container))
		if mounts, err := command.CombinedOutput(); err != nil || bytes.Contains(mounts, []byte("/var/lib/hitch-backup")) {
			t.Fatalf("restored Store %d restart was not mount-free: %v\n%s", id, err, mounts)
		}
	}
	for _, origin := range []string{"", "https://gateway-1:8443"} {
		role := "coordinator"
		if origin != "" {
			role = "client"
		}
		args := append([]string{"run", "--rm", "--network", network}, migrationProbeFlags()...)
		command := exec.CommandContext(ctx, "docker", append(args,
			"--volume", binary+":/hitch-smoke:ro", "--volume", filepath.Join(filepath.Dir(env), role)+":/fixture/"+role+":ro",
			"--env", "HITCH_SMOKE_PKI_DIR=/fixture", "--env", "HITCH_SMOKE_PHASE=migration-read",
			"--env", "HITCH_SMOKE_ORIGIN="+origin, image, "/hitch-smoke")...)
		if out, err := command.CombinedOutput(); err != nil || !bytes.Contains(out, []byte("verified migration records")) {
			t.Fatalf("read migrated records from %q: %v\n%s", origin, err, out)
		}
	}
	t.Log("verified migration records via the published direct SDK and Gateway after restart")
}
