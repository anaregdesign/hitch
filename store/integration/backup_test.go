package integration

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func TestClusterBackupCompose(t *testing.T) {
	sourceEnv := os.Getenv("HITCH_COMPOSE_BACKUP_SOURCE_ENV")
	restoreEnv := os.Getenv("HITCH_COMPOSE_BACKUP_RESTORE_ENV")
	if sourceEnv == "" || restoreEnv == "" {
		t.Skip("set HITCH_COMPOSE_BACKUP_SOURCE_ENV and HITCH_COMPOSE_BACKUP_RESTORE_ENV to fresh fixtures with built images")
	}
	if sourceEnv == restoreEnv {
		t.Fatal("backup and restore require distinct fixtures")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	output, err := composeCommand(ctx, sourceEnv, nil, "up", "-d", "--no-build", "store-1", "store-2", "store-3", "gateway-1")
	if err != nil {
		t.Fatalf("start backup source: %v\n%s", err, output)
	}
	sourceIdentity := identity.Identity{Role: identity.CoordinatorRole, ID: coordinator}
	f := &fixture{t: t, env: sourceEnv, setup: make(map[uint64]endpoint)}
	var admins []endpoint
	for id := uint64(1); id <= 3; id++ {
		f.setup[id] = f.client(id, "coordinator", sourceIdentity)
		admins = append(admins, f.client(id, "operator", identity.Identity{Role: identity.OperatorRole, ID: "test-operator"}))
	}
	public := topologyGateway(t, sourceEnv)
	key, upper := restoreBinaryKey(), []byte{0xc2, 'b'}
	awaitGateway(t, ctx, public, key)
	backupPut(t, ctx, public, "default", key, "", nil)
	backupPut(t, ctx, public, "default", upper, "source upper shard", nil)
	backupPut(t, ctx, public, "secondary", key, "source namespace 2", nil)
	backupPut(t, ctx, public, "empty-check", key, "", nil)
	backupPut(t, ctx, public, "app", key, "prefix app", nil)
	backupPut(t, ctx, public, "app-2", key, "prefix app-2", nil)
	backupPut(t, ctx, public, "app/v2", key, "prefix app/v2", nil)
	lastAck := time.Now()
	get, err := public.Get(ctx, connect.NewRequest(&kv.GetRequest{Keyspace: "default", Key: key}))
	if err != nil || len(get.Msg.GetReadView()) == 0 || len(get.Msg.GetRecord().GetRevision()) == 0 {
		t.Fatalf("original read view and revision = %v, %v", get, err)
	}
	scan, err := public.Scan(ctx, connect.NewRequest(&kv.ScanRequest{Keyspace: "default", Limit: 1}))
	if err != nil || len(scan.Msg.GetNextPageToken()) == 0 {
		t.Fatalf("original scan cursor = %v, %v", scan, err)
	}
	afterSplit := []byte{0xa2, 'p'}
	abandoned := f.prepareTransactionFor(sourceIdentity.ID, []byte{0x51, 'p'}, afterSplit, "not committed before cut")
	split := txnPhysical([]byte{0x9a})
	parent := f.lookup(split, 0)
	id := operationID(t, parent.Target.ClusterIncarnation)
	submitChange(t, admins, &cluster.SubmitTopologyChangeRequest{Id: id,
		Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{Target: parent.Target, PhysicalSplitKey: split}},
	})
	stopRead := watchPublicValue(t, public, upper, "source upper shard")
	cutOptions := []string{"HITCH_COMPOSE_BACKUP_CUT_ID=integration-cut"}
	cut := func(args ...string) string {
		t.Helper()
		output, err := composeCommand(ctx, sourceEnv, cutOptions, append([]string{"-f", "../../deploy/compose/backup.yaml"}, args...)...)
		if err != nil {
			t.Fatalf("backup Compose %v: %v\n%s", args, err, output)
		}
		return output
	}
	cut("up", "-d", "--no-build", "store-1", "store-2", "store-3")
	stopRead()
	awaitChange(t, admins, id)
	for id := uint64(1); id <= 3; id++ {
		f.setup[id] = f.client(id, "store-1", identity.Store(1))
	}
	primary := f.lookup(txnPhysical(abandoned.ref.PrimaryKey), 0)
	for {
		status := f.status(primary, abandoned.ref)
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
	_, err = public.Get(fencedCtx, connect.NewRequest(&kv.GetRequest{Keyspace: "default", Key: key}))
	finish()
	if err == nil {
		t.Fatal("fenced Stores still accepted a Gateway read")
	}
	direct := f.client(leaderStore(primary), "coordinator", sourceIdentity)
	fencedCtx, finish = context.WithTimeout(ctx, 2*time.Second)
	_, err = direct.kv.Get(fencedCtx, connect.NewRequest(&cluster.GetRequest{
		Target:  primary.Target,
		Request: &kv.GetRequest{Keyspace: "default", Key: abandoned.ref.PrimaryKey},
	}))
	finish()
	if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "quiescing") {
		t.Fatalf("source coordinator during backup cut returned %v", err)
	}
	awaitMigrationDrain(t, ctx, sourceEnv)
	cut("stop", "gateway-1", "store-1", "store-2", "store-3")
	cutoffAge := time.Since(lastAck)
	limited := append([]string{}, cutOptions...)
	limited = append(limited, "HITCH_COMPOSE_BACKUP_SOURCES=/sources/1")
	output, err = composeCommand(ctx, sourceEnv, limited, "-f", "../../deploy/compose/backup.yaml", "run", "--rm", "cluster-backup")
	if err == nil || !strings.Contains(output, "at least two stopped Store directories are required") {
		t.Fatalf("capture with one Store = %v\n%s", err, output)
	}
	completed := strings.TrimSpace(cut("run", "--rm", "cluster-backup"))
	t.Logf("backup after a split and pending transaction recovery: %s", completed)
	if !strings.Contains(completed, "logical_sha256=") {
		t.Fatal("backup did not report its logical digest")
	}
	output, err = composeCommand(ctx, sourceEnv, cutOptions, "-f", "../../deploy/compose/backup.yaml", "run", "--rm", "cluster-backup")
	if err == nil || !strings.Contains(output, "create fresh backup destination") {
		t.Fatalf("recapture attempted to replace the completed backup: %v\n%s", err, output)
	}
	cut("--profile", "*", "down")
	project, found := strings.CutPrefix(strings.SplitN(string(readOpsFile(t, sourceEnv)), "\n", 2)[0], "COMPOSE_PROJECT_NAME=")
	if !found || project == "" {
		t.Fatal("source fixture has no Compose project name")
	}
	cutVolume := project + "_backup-data"
	verifyRejectedBackup(t, ctx, composeCommand, restoreEnv, cutVolume, "")
	runRestoreAndVerify(t, ctx, composeCommand, restoreEnv, cutVolume, "", 3,
		primary.Target.ClusterIncarnation, get.Msg.ReadView, scan.Msg.NextPageToken, get.Msg.Record.Revision, cutoffAge, nil)
}

func TestPublishedClusterMigrationCompose(t *testing.T) {
	wrapper := os.Getenv("HITCH_MIGRATION_COMPOSE")
	if wrapper == "" {
		t.Skip("run the published migration qualification harness")
	}
	testPublishedClusterMigrationCompose(t, wrapper)
}

type composeRunner func(context.Context, string, []string, ...string) (string, error)

func runRestoreAndVerify(
	t *testing.T,
	ctx context.Context,
	compose composeRunner,
	restoreEnv, cutVolume, helperImage string,
	expectedRanges int,
	originalIncarnation, oldReadView, oldPageToken, oldRevisionBytes []byte,
	cutoffAge time.Duration,
	afterFirstVerify func(firstVerifyOutput, network string),
) kvv1connect.KVServiceClient {
	t.Helper()
	key, upper := restoreBinaryKey(), []byte{0xc2, 'b'}
	restoreOpts := []string{"HITCH_COMPOSE_RESTORE_VOLUME=" + cutVolume}
	probeBinary := buildRestoreProbe(t, ctx)
	started := time.Now()
	restore := func(args ...string) (string, error) {
		return compose(ctx, restoreEnv, restoreOpts, append([]string{"-f", "../../deploy/compose/restore.yaml"}, args...)...)
	}
	mustRestore := func(args ...string) string {
		t.Helper()
		out, err := restore(args...)
		if err != nil {
			t.Fatalf("restore Compose %v: %v\n%s", args, err, out)
		}
		return out
	}
	mustRestore("up", "-d", "--no-build", "store-1", "store-2", "store-3")
	assertPublicPortsClosed(t)
	restoreProject, _, _ := strings.Cut(strings.TrimPrefix(string(readOpsFile(t, restoreEnv)), "COMPOSE_PROJECT_NAME="), "\n")
	network := restoreProject + "_default"
	command := exec.CommandContext(ctx, "docker", "network", "inspect", "-f", "{{.Internal}}", network)
	if out, err := command.CombinedOutput(); err != nil || strings.TrimSpace(string(out)) != "true" {
		t.Fatalf("restore network is not isolated: %s, %v", out, err)
	}
	first := mustRestore("run", "--rm", "restore-verify")
	t.Logf("before ingress: %s", first)
	wantRanges := fmt.Sprintf("ranges=%d", expectedRanges)
	if !strings.Contains(first, wantRanges) {
		t.Fatalf("expected verifier to check %s: %s", wantRanges, first)
	}
	if afterFirstVerify != nil {
		afterFirstVerify(first, network)
	}
	if out, err := restore("run", "--rm", "-e", "HITCH_CLUSTER_INCARNATION=fedcba9876543210fedcba9876543210", "restore-verify"); err == nil ||
		!strings.Contains(out, "incarnation does not match") {
		t.Fatalf("wrong restore incarnation was accepted: %v\n%s", err, out)
	}
	for _, mode := range []string{"extra", "missing", "changed"} {
		runRestoreProbe(t, ctx, restoreEnv, network, probeBinary, mode, helperImage)
		if out, err := restore("run", "--rm", "restore-verify"); err == nil || !strings.Contains(out, "digest mismatch") {
			t.Fatalf("%s live data was not rejected: %v\n%s", mode, err, out)
		}
		t.Logf("live verifier rejected %s data while ingress remained closed", mode)
		runRestoreProbe(t, ctx, restoreEnv, network, probeBinary, "undo-"+mode, helperImage)
	}
	t.Log(mustRestore("run", "--rm", "restore-verify"))
	assertPublicPortsClosed(t)
	runRestoreProbe(t, ctx, restoreEnv, network, probeBinary, "conditional", helperImage)
	verifiedAt := time.Since(started)
	assertPublicPortsClosed(t)
	mustRestore("down")
	// Reattach the retained, initialized Store volumes to the client network
	// only after live verification and the isolated write have both passed.
	output, err := compose(ctx, restoreEnv, nil, "up", "-d", "--no-build", "store-1", "store-2", "store-3", "gateway-1")
	if err != nil {
		t.Fatalf("open verified restore for clients: %v\n%s", err, output)
	}
	restored := topologyGateway(t, restoreEnv)
	awaitGateway(t, ctx, restored, key)
	readReady := time.Since(started)
	for space, value := range map[string]string{
		"default":     "isolated conditional probe",
		"secondary":   "source namespace 2",
		"empty-check": "",
		"app":         "prefix app",
		"app-2":       "prefix app-2",
		"app/v2":      "prefix app/v2",
	} {
		result, err := restored.Get(ctx, connect.NewRequest(&kv.GetRequest{Keyspace: space, Key: key}))
		if err != nil || result.Msg.GetRecord() == nil || string(result.Msg.Record.Value) != value {
			t.Fatalf("restored binary key in Keyspace %q = %v, %v", space, result, err)
		}
	}
	if upperRec := transactionGet(t, ctx, restored, "default", upper); upperRec == nil || string(upperRec.Value) != "source upper shard" {
		t.Fatalf("restored upper key = %v", upperRec)
	}
	for _, space := range []string{"app", "app-2", "app/v2"} {
		scanRes, err := restored.Scan(ctx, connect.NewRequest(&kv.ScanRequest{Keyspace: space, Limit: 8}))
		if err != nil || len(scanRes.Msg.GetRecords()) != 1 ||
			!bytes.Equal(scanRes.Msg.Records[0].Key, key) || string(scanRes.Msg.Records[0].Value) != "prefix "+space {
			t.Fatalf("restored prefix-adjacent scan in %q = %v, %v", space, scanRes, err)
		}
	}
	if _, err := restored.Get(ctx, connect.NewRequest(&kv.GetRequest{Keyspace: "default", Key: key, ReadView: oldReadView})); err == nil {
		t.Fatal("restore accepted a read view from the original incarnation")
	}
	if _, err := restored.Scan(ctx, connect.NewRequest(&kv.ScanRequest{Keyspace: "default", Limit: 1, PageToken: oldPageToken})); err == nil {
		t.Fatal("restore accepted a scan cursor from the original incarnation")
	}
	oldRevision := &kv.Check{Key: key, Condition: &kv.Check_Revision{Revision: oldRevisionBytes}}
	if result := backupPut(t, ctx, restored, "default", key, "invalid", oldRevision); result.GetConditionFailed() == nil {
		t.Fatal("restore accepted a revision from the original incarnation")
	}
	current := transactionGet(t, ctx, restored, "default", key)
	guard := &kv.Check{Key: key, Condition: &kv.Check_Revision{Revision: current.GetRevision()}}
	if result := backupPut(t, ctx, restored, "default", key, "written after restore", guard); result.GetApplied() == nil {
		t.Fatal("conditional write after restore did not apply")
	}
	restoredFixture := &fixture{t: t, env: restoreEnv, setup: make(map[uint64]endpoint)}
	for id := uint64(1); id <= 3; id++ {
		restoredFixture.setup[id] = restoredFixture.client(id, "coordinator", identity.Identity{Role: identity.CoordinatorRole, ID: coordinator})
	}
	restoredFixture.checkValue(restoredFixture.lookup(txnPhysical(key), 0), "default", key, "written after restore")
	peer := restoredFixture.client(1, "store-2", identity.Store(2))
	if _, err := peer.raft.SendMessages(ctx, connect.NewRequest(&cluster.SendMessagesRequest{
		SourceStoreId: 2, TargetStoreId: 1, ClusterIncarnation: originalIncarnation,
	})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("restored quorum accepted traffic from original incarnation: %v", err)
	}
	t.Logf("last acknowledged write age at shutdown=%s; restore to verified service (including negative drills)=%s; first public read=%s; old identity fence checked=%s",
		cutoffAge.Round(time.Millisecond), verifiedAt.Round(time.Millisecond), readReady.Round(time.Millisecond), time.Since(started).Round(time.Millisecond))
	if output, err := compose(ctx, restoreEnv, nil, "restart", "store-1", "store-2", "store-3"); err != nil {
		t.Fatalf("restart restored Stores without the artifact mount: %v\n%s", err, output)
	}
	if record := awaitGateway(t, ctx, restored, key).GetRecord(); string(record.GetValue()) != "written after restore" {
		t.Fatalf("restored cluster lost its latest write across restart: %v", record)
	}
	return restored
}

func assertPublicPortsClosed(t *testing.T) {
	t.Helper()
	assertFixturePortsClosed(t, 18441, 18442, 18443, 18444, 18451, 18452)
}

func assertFixturePortsClosed(t *testing.T, ports ...int) {
	t.Helper()
	for _, port := range ports {
		connection, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 250*time.Millisecond)
		if err == nil {
			connection.Close()
			t.Fatalf("ordinary clients could reach fixture port %d before verification", port)
		}
	}
}

func restoreBinaryKey() []byte { return []byte{0x48, 0x00, 0xff} }

func buildRestoreProbe(t *testing.T, ctx context.Context) string {
	t.Helper()
	command := exec.CommandContext(ctx, "docker", "version", "--format", "{{.Server.Arch}}")
	out, err := command.Output()
	if err != nil {
		t.Fatalf("discover fixture image architecture: %v", err)
	}
	probe := filepath.Join(t.TempDir(), "restore.test")
	command = exec.CommandContext(ctx, "go", "test", "-c", "-o", probe)
	command.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+strings.TrimSpace(string(out)))
	if out, err := command.CombinedOutput(); err != nil {
		t.Fatalf("build isolated restore probe: %v\n%s", err, out)
	}
	if err := os.Chmod(probe, 0o755); err != nil {
		t.Fatalf("make isolated restore probe executable: %v", err)
	}
	return probe
}

func runRestoreProbe(t *testing.T, ctx context.Context, env, network, binary, mode, helperImage string) {
	t.Helper()
	coordinatorDir := filepath.Join(filepath.Dir(env), "coordinator")
	args := []string{"run", "--rm", "--network", network}
	if helperImage == "" {
		helperImage = "golang:1.26.11-bookworm"
	} else {
		args = append(args, migrationProbeFlags()...)
	}
	// The coordinator's CA copy is readable by the probe UID even under umask 077.
	command := exec.CommandContext(ctx, "docker", append(args,
		"--volume", binary+":/restore.test:ro",
		"--volume", filepath.Join(coordinatorDir, "ca.pem")+":/fixture/ca.pem:ro",
		"--volume", coordinatorDir+":/fixture/coordinator:ro",
		"--env", "HITCH_RESTORE_PROBE_MODE="+mode, helperImage, "/restore.test", "-test.v", "-test.run=^TestRestoreIsolatedProbe$")...)
	if out, err := command.CombinedOutput(); err != nil || !strings.Contains(string(out), "completed isolated probe") {
		t.Fatalf("isolated probe %s: %v\n%s", mode, err, out)
	}
}

func TestRestoreIsolatedProbe(t *testing.T) {
	mode := os.Getenv("HITCH_RESTORE_PROBE_MODE")
	if mode == "" {
		t.Skip("started by TestClusterBackupCompose on the isolated restore network")
	}
	f := &fixture{t: t, env: "/fixture/.env", setup: make(map[uint64]endpoint)}
	for id := uint64(1); id <= 3; id++ {
		f.setup[id] = f.clientAt(id, fmt.Sprintf("https://store-%d:8443", id), "coordinator",
			identity.Identity{Role: identity.CoordinatorRole, ID: coordinator})
	}
	key, namespace := restoreBinaryKey(), "default"
	if mode == "extra" || mode == "undo-extra" {
		namespace = "probe-extra"
	}
	physical := mvcc.PhysicalPosition(namespace, key)
	route := f.lookup(physical, 0)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	current, err := f.setup[leaderStore(route)].kv.Get(ctx, connect.NewRequest(&cluster.GetRequest{
		Target: route.Target, Request: &kv.GetRequest{Keyspace: namespace, Key: key},
	}))
	if err != nil {
		t.Fatal(err)
	}
	record := current.Msg.GetResponse().GetRecord()
	guard := &kv.Check{Key: key}
	if record == nil {
		guard.Condition = &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}
	} else {
		guard.Condition = &kv.Check_Revision{Revision: record.Revision}
	}
	var value []byte
	switch mode {
	case "extra", "changed":
		value = []byte(mode)
	case "conditional":
		if record == nil || len(record.Value) != 0 {
			t.Fatalf("expected restored empty binary record, got %v", record)
		}
		assertInspectionRequiresOperator(t, ctx, leaderStore(route))
		value = []byte("isolated conditional probe")
	case "undo-extra", "missing", "undo-changed", "undo-missing":
	default:
		t.Fatalf("unknown isolated probe %q", mode)
	}
	write := f.onePhase(route, namespace, key, value, guard)
	if mode == "missing" || mode == "undo-extra" {
		write.Request.Mutations[0].Operation = &kv.Mutation_Delete{Delete: new(kv.Delete)}
	}
	if result, err := f.storeApply(route, write); err != nil || result.GetResponse().GetApplied() == nil {
		t.Fatalf("isolated conditional %s failed: %v, %v", mode, result, err)
	}
	t.Logf("completed isolated probe %s", mode)
}

func assertInspectionRequiresOperator(t *testing.T, ctx context.Context, store uint64) {
	t.Helper()
	credentials, err := identity.Load(identity.Files{
		CAFile: "/fixture/ca.pem", CertFile: "/fixture/coordinator/cert.pem", KeyFile: "/fixture/coordinator/key.pem",
	}, identity.Identity{Role: identity.CoordinatorRole, ID: coordinator})
	if err != nil {
		t.Fatal(err)
	}
	transport := credentials.ClientTransport(identity.Store(store))
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	for method, path := range map[string]string{http.MethodGet: backup.InspectionLayoutPath, http.MethodPost: backup.InspectionDigestPath} {
		request, err := http.NewRequestWithContext(ctx, method, fmt.Sprintf("https://store-%d:8443%s", store, path), nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusForbidden {
			t.Fatalf("operator inspection accepted coordinator TLS: %s", response.Status)
		}
	}
}

func verifyRejectedBackup(t *testing.T, ctx context.Context, compose composeRunner, restoreEnv, original, helperImage string) {
	t.Helper()
	dockerArgs := []string{"run", "--rm", "--network", "none"}
	if helperImage == "" {
		helperImage = "alpine:3.24"
	} else {
		dockerArgs = append(dockerArgs, "--pull", "never", "--read-only", "--cap-drop", "ALL",
			"--cap-add", "DAC_OVERRIDE", "--cap-add", "FOWNER", "--cap-add", "CHOWN", "--security-opt", "no-new-privileges")
	}
	varied := []struct{ detail, edit string }{
		{"unsupported or incomplete cluster backup manifest", `sed -i 's/"Format": 2/"Format": 49/' /invalid/cut/manifest.json`},
		{"unexpected size or file type", `printf x >> /invalid/cut/catalog.bin`},
	}
	for index, variant := range varied {
		invalid := fmt.Sprintf("%s-rejected-%d", original, index)
		defer func(vol string) {
			_ = exec.CommandContext(context.Background(), "docker", "volume", "rm", "-f", vol).Run()
		}(invalid)
		command := exec.CommandContext(ctx, "docker", append(dockerArgs,
			"--volume", original+":/original:ro", "--volume", invalid+":/invalid", helperImage, "sh", "-ec",
			"test ! -e /invalid/cut; cp -a /original/cut /invalid/cut; "+variant.edit)...)
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("prepare a damaged copy: %v\n%s", err, output)
		}
		assertRestoreRejectsVolume(t, ctx, compose, restoreEnv, invalid, variant.detail)
		t.Logf("rejected damaged backup copy: %s", variant.detail)
	}
}

func assertRestoreRejectsVolume(t *testing.T, ctx context.Context, compose composeRunner, restoreEnv, volume, detail string) {
	t.Helper()
	opts := []string{"HITCH_COMPOSE_RESTORE_VOLUME=" + volume}
	overlay := []string{"-f", "../../deploy/compose/restore.yaml"}
	if output, err := compose(ctx, restoreEnv, opts, append(overlay, "up", "-d", "--no-build", "store-1")...); err != nil {
		t.Fatalf("start Store against rejected cut: %v\n%s", err, output)
	}
	if _, err := compose(ctx, restoreEnv, opts, append(overlay, "wait", "store-1")...); err == nil {
		t.Fatal("Store exited successfully with a rejected cut")
	}
	logs, err := compose(ctx, restoreEnv, opts, append(overlay, "logs", "store-1")...)
	if err != nil || !strings.Contains(logs, detail) {
		t.Fatalf("expected restore failure %q, got %v\n%s", detail, err, logs)
	}
	if output, err := compose(ctx, restoreEnv, opts, append(overlay, "down")...); err != nil {
		t.Fatalf("remove rejected restore container: %v\n%s", err, output)
	}
}

func composeCommand(ctx context.Context, env string, options []string, args ...string) (string, error) {
	return runComposeCommand(ctx, "../../deploy/compose/hitch-compose.sh", env, options, args...)
}

func runComposeCommand(ctx context.Context, script, env string, options []string, args ...string) (string, error) {
	argv := append([]string{script, env}, args...)
	command := exec.CommandContext(ctx, "sh", argv...)
	command.Env = append(os.Environ(), options...)
	output, err := command.CombinedOutput()
	return string(output), err
}

func backupPut(t *testing.T, ctx context.Context, public kvv1connect.KVServiceClient, namespace string, key []byte, value string, check *kv.Check) *kv.ApplyResponse {
	t.Helper()
	request := &kv.ApplyRequest{Keyspace: namespace, Mutations: []*kv.Mutation{{Key: key, Operation: &kv.Mutation_PutValue{PutValue: []byte(value)}}}}
	if check != nil {
		request.Checks = []*kv.Check{check}
	}
	result, err := public.Apply(ctx, connect.NewRequest(request))
	if err != nil || (check == nil && result.Msg.GetApplied() == nil) {
		t.Fatalf("put backup fixture key %q:%x = %v, %v", namespace, key, result, err)
	}
	return result.Msg
}
