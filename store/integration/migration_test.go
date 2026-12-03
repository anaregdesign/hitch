package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/identity"
)

func writeMigrationTransaction(t *testing.T, ctx context.Context, f *fixture, public kvv1connect.KVServiceClient) {
	t.Helper()
	low, high := []byte{0x49, 'c'}, []byte{0xa5, 'c'}
	if f.lookup(txnPhysical(low), 0).Target.ShardId == f.lookup(txnPhysical(high), 0).Target.ShardId {
		t.Fatal("legacy 2PC fixture does not span different shards")
	}
	reply, err := public.Apply(ctx, connect.NewRequest(&kv.ApplyRequest{KeyspaceId: 1, Mutations: []*kv.Mutation{
		{Key: low, Operation: &kv.Mutation_PutValue{PutValue: []byte("legacy 2PC lower")}},
		{Key: high, Operation: &kv.Mutation_PutValue{PutValue: []byte("legacy 2PC upper")}},
	}}))
	if err != nil || len(reply.Msg.GetApplied().GetRevision()) == 0 {
		t.Fatalf("legacy Gateway cross-shard write: %v, %v", reply, err)
	}
	revision := reply.Msg.GetApplied().GetRevision()
	lower, upper := transactionGet(t, ctx, public, 1, low), transactionGet(t, ctx, public, 1, high)
	if !bytes.Equal(lower.GetRevision(), revision) || !bytes.Equal(upper.GetRevision(), revision) ||
		string(lower.GetValue()) != "legacy 2PC lower" || string(upper.GetValue()) != "legacy 2PC upper" {
		t.Fatalf("acknowledged legacy 2PC did not settle to both values: %v, %v", lower, upper)
	}
	t.Log("published Gateway acknowledged 1PC writes and both members of a cross-shard 2PC")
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

func verifyPublishedCut(t *testing.T, ctx context.Context, image, volume, capture, live string) {
	t.Helper()
	cmd := exec.CommandContext(ctx, "docker", "run", "--rm", "--network", "none", "--pull", "never",
		"--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--user", "65532:65532",
		"--volume", volume+":/backup:ro", image, "cat", "/backup/cut/manifest.json")
	raw, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("read completed cut: %v\n%s", err, raw)
	}
	var manifest backup.Manifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("decode completed cut: %v", err)
	}
	if err := checkPublishedCut(manifest, capture, live); err != nil {
		t.Fatal(err)
	}
}

func checkPublishedCut(manifest backup.Manifest, capture, live string) error {
	want := []uint64{2, 0, 4}
	if manifest.Format != 1 || len(manifest.Shards) != len(want) ||
		!strings.HasSuffix(strings.TrimSpace(capture), fmt.Sprintf("logical_sha256=%x", manifest.LogicalHash)) {
		return fmt.Errorf("unexpected format, range count or digest in completed cut: %s", capture)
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
	manifest.Format = 1
	manifest.LogicalHash[0] = 0xff
	manifest.Shards = make([]backup.Shard, 3)
	var report []string
	for i, count := range []uint64{2, 0, 4} {
		manifest.Shards[i].Records = count
		manifest.Shards[i].LogicalHash[0] = byte(i + 1)
		report = append(report, fmt.Sprintf("verified range %d records=%d sha256=%x\n", i, count, manifest.Shards[i].LogicalHash))
	}
	capture := fmt.Sprintf("Captured backup cut integration-cut with 3 shards and timestamp 1; logical_sha256=%x\n", manifest.LogicalHash)
	summary := "Verified live restore cut=integration-cut ranges=3\n"
	full := strings.Join(report, "") + summary
	if err := checkPublishedCut(manifest, capture, full); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{
		report[0] + report[2] + summary,
		report[0] + report[1] + strings.Replace(report[2], "0300", "9900", 1) + summary,
	} {
		if err := checkPublishedCut(manifest, capture, invalid); err == nil {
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
