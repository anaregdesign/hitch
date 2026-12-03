package integration

import (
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
	f := &fixture{t: t, env: sourceEnv, setup: make(map[uint64]endpoint)}
	var admins []endpoint
	for id := uint64(1); id <= 3; id++ {
		f.setup[id] = f.client(id, "coordinator", identity.Identity{Role: identity.CoordinatorRole, ID: coordinator})
		admins = append(admins, f.client(id, "operator", identity.Identity{Role: identity.OperatorRole, ID: "test-operator"}))
	}
	public := topologyGateway(t, sourceEnv)
	key, upper := restoreBinaryKey(), []byte{0xc2, 'b'}
	awaitGateway(t, ctx, public, key)
	backupPut(t, ctx, public, 1, key, "", nil)
	backupPut(t, ctx, public, 1, upper, "source upper shard", nil)
	backupPut(t, ctx, public, 2, key, "source namespace 2", nil)
	backupPut(t, ctx, public, 17, key, "", nil)
	lastAck := time.Now()
	get, err := public.Get(ctx, connect.NewRequest(&kv.GetRequest{KeyspaceId: 1, Key: key}))
	if err != nil || len(get.Msg.GetReadView()) == 0 || len(get.Msg.GetRecord().GetRevision()) == 0 {
		t.Fatalf("original read view and revision = %v, %v", get, err)
	}
	scan, err := public.Scan(ctx, connect.NewRequest(&kv.ScanRequest{KeyspaceId: 1, Limit: 1}))
	if err != nil || len(scan.Msg.GetNextPageToken()) == 0 {
		t.Fatalf("original scan cursor = %v, %v", scan, err)
	}
	afterSplit := []byte{0xa2, 'p'}
	abandoned := f.prepareTransaction([]byte{0x51, 'p'}, afterSplit, "not committed before cut")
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
	_, err = public.Get(fencedCtx, connect.NewRequest(&kv.GetRequest{KeyspaceId: 1, Key: key}))
	finish()
	if err == nil {
		t.Fatal("fenced Stores still accepted a Gateway read")
	}
	direct := f.client(leaderStore(primary), "coordinator", identity.Identity{Role: identity.CoordinatorRole, ID: coordinator})
	fencedCtx, finish = context.WithTimeout(ctx, 2*time.Second)
	_, err = direct.kv.Get(fencedCtx, connect.NewRequest(&cluster.GetRequest{
		Target:  primary.Target,
		Request: &kv.GetRequest{KeyspaceId: 1, Key: abandoned.ref.PrimaryKey},
	}))
	finish()
	if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "quiescing") {
		t.Fatalf("direct coordinator during backup cut returned %v", err)
	}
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
	restoreOpts := []string{"HITCH_COMPOSE_RESTORE_VOLUME=" + project + "_backup-data"}
	verifyRejectedBackup(t, ctx, restoreEnv, project+"_backup-data")
	probeBinary := buildRestoreProbe(t, ctx)
	started := time.Now()
	restore := func(args ...string) (string, error) {
		return composeCommand(ctx, restoreEnv, restoreOpts, append([]string{"-f", "../../deploy/compose/restore.yaml"}, args...)...)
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
	if !strings.Contains(first, "ranges=3") {
		t.Fatalf("expected verifier to check all three restored ranges: %s", first)
	}
	if out, err := restore("run", "--rm", "-e", "HITCH_CLUSTER_INCARNATION=fedcba9876543210fedcba9876543210", "restore-verify"); err == nil ||
		!strings.Contains(out, "incarnation does not match") {
		t.Fatalf("wrong restore incarnation was accepted: %v\n%s", err, out)
	}
	for _, mode := range []string{"extra", "missing", "changed"} {
		runRestoreProbe(t, ctx, restoreEnv, network, probeBinary, mode)
		if out, err := restore("run", "--rm", "restore-verify"); err == nil || !strings.Contains(out, "digest mismatch") {
			t.Fatalf("%s live data was not rejected: %v\n%s", mode, err, out)
		}
		t.Logf("live verifier rejected %s data while ingress remained closed", mode)
		runRestoreProbe(t, ctx, restoreEnv, network, probeBinary, "undo-"+mode)
	}
	t.Log(mustRestore("run", "--rm", "restore-verify"))
	assertPublicPortsClosed(t)
	runRestoreProbe(t, ctx, restoreEnv, network, probeBinary, "conditional")
	verifiedAt := time.Since(started)
	assertPublicPortsClosed(t)
	mustRestore("down")
	// Reattach the retained, initialized Store volumes to the client network
	// only after live verification and the isolated write have both passed.
	output, err = composeCommand(ctx, restoreEnv, nil, "up", "-d", "--no-build", "store-1", "store-2", "store-3", "gateway-1")
	if err != nil {
		t.Fatalf("open verified restore for clients: %v\n%s", err, output)
	}
	restored := topologyGateway(t, restoreEnv)
	awaitGateway(t, ctx, restored, key)
	readReady := time.Since(started)
	for id, value := range map[uint32]string{1: "isolated conditional probe", 2: "source namespace 2", 17: ""} {
		result, err := restored.Get(ctx, connect.NewRequest(&kv.GetRequest{KeyspaceId: id, Key: key}))
		if err != nil || result.Msg.GetRecord() == nil || string(result.Msg.Record.Value) != value {
			t.Fatalf("restored binary key in Keyspace %d = %v, %v", id, result, err)
		}
	}
	if _, err := restored.Get(ctx, connect.NewRequest(&kv.GetRequest{KeyspaceId: 1, Key: key, ReadView: get.Msg.ReadView})); err == nil {
		t.Fatal("restore accepted a read view from the original incarnation")
	}
	if _, err := restored.Scan(ctx, connect.NewRequest(&kv.ScanRequest{KeyspaceId: 1, Limit: 1, PageToken: scan.Msg.NextPageToken})); err == nil {
		t.Fatal("restore accepted a scan cursor from the original incarnation")
	}
	oldRevision := &kv.Check{Key: key, Condition: &kv.Check_Revision{Revision: get.Msg.Record.Revision}}
	if result := backupPut(t, ctx, restored, 1, key, "invalid", oldRevision); result.GetConditionFailed() == nil {
		t.Fatal("restore accepted a revision from the original incarnation")
	}
	current := transactionGet(t, ctx, restored, 1, key)
	guard := &kv.Check{Key: key, Condition: &kv.Check_Revision{Revision: current.GetRevision()}}
	if result := backupPut(t, ctx, restored, 1, key, "written after restore", guard); result.GetApplied() == nil {
		t.Fatal("conditional write after restore did not apply")
	}
	restoredFixture := &fixture{t: t, env: restoreEnv, setup: make(map[uint64]endpoint)}
	for id := uint64(1); id <= 3; id++ {
		restoredFixture.setup[id] = restoredFixture.client(id, "coordinator", identity.Identity{Role: identity.CoordinatorRole, ID: coordinator})
	}
	restoredFixture.checkValue(restoredFixture.lookup(txnPhysical(key), 0), 1, key, "written after restore")
	peer := restoredFixture.client(1, "store-2", identity.Store(2))
	if _, err := peer.raft.SendMessages(ctx, connect.NewRequest(&cluster.SendMessagesRequest{
		SourceStoreId: 2, TargetStoreId: 1, ClusterIncarnation: primary.Target.ClusterIncarnation,
	})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("restored quorum accepted traffic from original incarnation: %v", err)
	}
	t.Logf("last acknowledged write age at shutdown=%s; restore to verified service (including negative drills)=%s; first public read=%s; old identity fence checked=%s",
		cutoffAge.Round(time.Millisecond), verifiedAt.Round(time.Millisecond), readReady.Round(time.Millisecond), time.Since(started).Round(time.Millisecond))
	if output, err := composeCommand(ctx, restoreEnv, nil, "restart", "store-1", "store-2", "store-3"); err != nil {
		t.Fatalf("restart restored Stores without the artifact mount: %v\n%s", err, output)
	}
	if record := awaitGateway(t, ctx, restored, key).GetRecord(); string(record.GetValue()) != "written after restore" {
		t.Fatalf("restored cluster lost its latest write across restart: %v", record)
	}
}

func assertPublicPortsClosed(t *testing.T) {
	t.Helper()
	for _, port := range []int{18441, 18442, 18443, 18444, 18451, 18452} {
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
	return probe
}

func runRestoreProbe(t *testing.T, ctx context.Context, env, network, binary, mode string) {
	t.Helper()
	root := filepath.Dir(env)
	command := exec.CommandContext(ctx, "docker", "run", "--rm", "--network", network,
		"--volume", binary+":/restore.test:ro",
		"--volume", filepath.Join(root, "ca.pem")+":/fixture/ca.pem:ro",
		"--volume", filepath.Join(root, "coordinator")+":/fixture/coordinator:ro",
		"--env", "HITCH_RESTORE_PROBE_MODE="+mode, "golang:1.26.11-bookworm", "/restore.test", "-test.v", "-test.run=^TestRestoreIsolatedProbe$")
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
	key, namespace := restoreBinaryKey(), uint32(1)
	if mode == "extra" || mode == "undo-extra" {
		namespace = 271
	}
	physical := txnPhysical(key)
	physical[2], physical[3] = byte(namespace>>8), byte(namespace)
	route := f.lookup(physical, 0)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	current, err := f.setup[leaderStore(route)].kv.Get(ctx, connect.NewRequest(&cluster.GetRequest{
		Target: route.Target, Request: &kv.GetRequest{KeyspaceId: namespace, Key: key},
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

func verifyRejectedBackup(t *testing.T, ctx context.Context, restoreEnv, original string) {
	t.Helper()
	varied := []struct{ detail, edit string }{
		{"unsupported or incomplete cluster backup manifest", `sed -i 's/"Format": 1/"Format": 49/' /invalid/cut/manifest.json`},
		{"unexpected size or file type", `printf x >> /invalid/cut/catalog.bin`},
	}
	for index, variant := range varied {
		invalid := fmt.Sprintf("%s-rejected-%d", original, index)
		command := exec.CommandContext(ctx, "docker", "run", "--rm", "--network", "none",
			"--volume", original+":/original:ro", "--volume", invalid+":/invalid", "alpine:3.24", "sh", "-ec",
			"test ! -e /invalid/cut; cp -a /original/cut /invalid/cut; "+variant.edit)
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("prepare a damaged copy: %v\n%s", err, output)
		}
		opts := []string{"HITCH_COMPOSE_RESTORE_VOLUME=" + invalid}
		overlay := []string{"-f", "../../deploy/compose/restore.yaml"}
		if output, err := composeCommand(ctx, restoreEnv, opts, append(overlay, "up", "-d", "--no-build", "store-1")...); err != nil {
			t.Fatalf("start Store against damaged cut: %v\n%s", err, output)
		}
		if _, err := composeCommand(ctx, restoreEnv, opts, append(overlay, "wait", "store-1")...); err == nil {
			t.Fatal("Store exited successfully with a damaged cut")
		}
		logs, err := composeCommand(ctx, restoreEnv, opts, append(overlay, "logs", "store-1")...)
		if err != nil || !strings.Contains(logs, variant.detail) {
			t.Fatalf("expected restore failure %q, got %v\n%s", variant.detail, err, logs)
		}
		if output, err := composeCommand(ctx, restoreEnv, opts, append(overlay, "down")...); err != nil {
			t.Fatalf("remove rejected restore container: %v\n%s", err, output)
		}
		t.Logf("rejected damaged backup copy: %s", variant.detail)
	}
}

func composeCommand(ctx context.Context, env string, options []string, args ...string) (string, error) {
	argv := append([]string{"../../deploy/compose/hitch-compose.sh", env}, args...)
	command := exec.CommandContext(ctx, "sh", argv...)
	command.Env = append(os.Environ(), options...)
	output, err := command.CombinedOutput()
	return string(output), err
}

func backupPut(t *testing.T, ctx context.Context, public kvv1connect.KVServiceClient, namespace uint32, key []byte, value string, check *kv.Check) *kv.ApplyResponse {
	t.Helper()
	request := &kv.ApplyRequest{KeyspaceId: namespace, Mutations: []*kv.Mutation{{Key: key, Operation: &kv.Mutation_PutValue{PutValue: []byte(value)}}}}
	if check != nil {
		request.Checks = []*kv.Check{check}
	}
	result, err := public.Apply(ctx, connect.NewRequest(request))
	if err != nil || (check == nil && result.Msg.GetApplied() == nil) {
		t.Fatalf("put backup fixture key %d:%x = %v, %v", namespace, key, result, err)
	}
	return result.Msg
}
