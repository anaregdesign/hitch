package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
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
	key, upper := []byte{0x48, 'b'}, []byte{0xc2, 'b'}
	awaitGateway(t, ctx, public, key)
	backupPut(t, ctx, public, 1, key, "source namespace 1", nil)
	backupPut(t, ctx, public, 1, upper, "source upper shard", nil)
	backupPut(t, ctx, public, 2, key, "source namespace 2", nil)
	lastAck := time.Now()
	get, err := public.Get(ctx, connect.NewRequest(&kv.GetRequest{KeyspaceId: 1, Key: key}))
	if err != nil || len(get.Msg.GetReadView()) == 0 || len(get.Msg.GetRecord().GetRevision()) == 0 {
		t.Fatalf("original read view and revision = %v, %v", get, err)
	}
	scan, err := public.Scan(ctx, connect.NewRequest(&kv.ScanRequest{KeyspaceId: 1, Limit: 1}))
	if err != nil || len(scan.Msg.GetNextPageToken()) == 0 {
		t.Fatalf("original scan cursor = %v, %v", scan, err)
	}
	values := map[uint32]map[string]string{
		1: {string(key): "source namespace 1", string(upper): "source upper shard"},
		2: {string(key): "source namespace 2"},
	}
	afterSplit := []byte{0xa2, 'p'}
	abandoned := f.prepareTransaction([]byte{0x51, 'p'}, afterSplit, "not committed before cut")
	split := txnPhysical([]byte{0x9a})
	parent := f.lookup(split, 0)
	id := operationID(t, parent.Target.ClusterIncarnation)
	submitChange(t, admins, &cluster.SubmitTopologyChangeRequest{Id: id,
		Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{Target: parent.Target, PhysicalSplitKey: split}},
	})
	stopRead := watchPublicValue(t, public, key, values[1][string(key)])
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
	_, logicalHash, found := strings.Cut(completed, "logical_sha256=")
	if !found {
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
	started := time.Now()
	output, err = composeCommand(ctx, restoreEnv, restoreOpts, "-f", "../../deploy/compose/restore.yaml", "up", "-d", "--no-build", "store-1", "store-2", "store-3", "gateway-1")
	if err != nil {
		t.Fatalf("start restore: %v\n%s", err, output)
	}
	restored := topologyGateway(t, restoreEnv)
	awaitGateway(t, ctx, restored, key)
	readReady := time.Since(started)
	logical := sha256.New()
	for _, namespace := range []uint32{1, 2} {
		verifyBackupRecords(t, ctx, restored, namespace, values[namespace], logical)
	}
	if actual := fmt.Sprintf("%x", logical.Sum(nil)); actual != logicalHash {
		t.Fatalf("restored logical digest %s differs from the capture %s", actual, logicalHash)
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
	restoredFixture := &fixture{t: t, env: restoreEnv}
	peer := restoredFixture.client(1, "store-2", identity.Store(2))
	if _, err := peer.raft.SendMessages(ctx, connect.NewRequest(&cluster.SendMessagesRequest{
		SourceStoreId: 2, TargetStoreId: 1, ClusterIncarnation: primary.Target.ClusterIncarnation,
	})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("restored quorum accepted traffic from original incarnation: %v", err)
	}
	t.Logf("last acknowledged write age at shutdown=%s; restore first read=%s; verified conditional write and peer fence=%s",
		cutoffAge.Round(time.Millisecond), readReady.Round(time.Millisecond), time.Since(started).Round(time.Millisecond))
	if output, err := composeCommand(ctx, restoreEnv, nil, "up", "-d", "--no-build", "store-1", "store-2", "store-3"); err != nil {
		t.Fatalf("restart restored Stores without the artifact mount: %v\n%s", err, output)
	}
	if record := awaitGateway(t, ctx, restored, key).GetRecord(); string(record.GetValue()) != "written after restore" {
		t.Fatalf("restored cluster lost its latest write across restart: %v", record)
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

func verifyBackupRecords(t *testing.T, ctx context.Context, public kvv1connect.KVServiceClient, namespace uint32, expected map[string]string, logical hash.Hash) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var previous, cursor []byte
	seen := 0
	for {
		result, err := public.Scan(ctx, connect.NewRequest(&kv.ScanRequest{KeyspaceId: namespace, Limit: 1, PageToken: cursor}))
		// Each restored shard elects independently. Keep the cursor while
		// an earlier page is ready and the next shard is still electing.
		if connect.CodeOf(err) == connect.CodeUnavailable {
			select {
			case <-ctx.Done():
			case <-time.After(50 * time.Millisecond):
				continue
			}
		}
		if err != nil {
			t.Fatalf("scan restored Keyspace %d: %v", namespace, err)
		}
		for _, record := range result.Msg.Records {
			want, present := expected[string(record.Key)]
			if bytes.Compare(previous, record.Key) >= 0 || !present || string(record.Value) != want {
				t.Fatalf("unexpected restored record in Keyspace %d: %v", namespace, record)
			}
			previous = record.Key
			logical.Write(binary.BigEndian.AppendUint32(nil, uint32(4+len(record.Key))))
			logical.Write(binary.BigEndian.AppendUint32(nil, namespace))
			logical.Write(record.Key)
			logical.Write(binary.BigEndian.AppendUint32(nil, uint32(len(record.Value))))
			logical.Write(record.Value)
			seen++
		}
		cursor = result.Msg.NextPageToken
		if len(cursor) == 0 {
			break
		}
	}
	if seen != len(expected) {
		t.Fatalf("restored %d of %d records in Keyspace %d", seen, len(expected), namespace)
	}
}
