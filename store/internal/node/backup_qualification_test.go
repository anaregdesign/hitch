package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func TestFormatOneCaptureQualification(t *testing.T) {
	size := os.Getenv("HITCH_TEST_CAPTURE_MIB_PER_SHARD")
	if size == "" {
		t.Skip("set HITCH_TEST_CAPTURE_MIB_PER_SHARD for the sealed three-Store capture fixture")
	}
	mib, err := strconv.Atoi(size)
	if err != nil || mib < 8 || mib > 64 {
		t.Fatal("HITCH_TEST_CAPTURE_MIB_PER_SHARD must be between 8 and 64")
	}
	f := newQualificationCluster(t, "off", false, "")
	input := t.TempDir()
	writeFormatOneCut(t, input, 2*mib, mvcc.MaxValueBytes)
	const cutID = "stage-a-sealed-cut"
	var dirs []string
	for _, p := range f.stores[1:4] {
		p.cfg.RestoreBackupDir = input
		f.start(p.ID)
		dirs = append(dirs, p.cfg.DataDir)
	}
	key := []byte("cut-proof")
	leader := f.leader(2)
	target := leader.node.localReplica(2).shardState.Target()
	request := f.onePhase(target, key, []byte("acknowledged before quiescence"))
	ack := f.apply(2, request)
	for _, p := range f.stores[1:4] {
		f.stop(p)
		p.cfg.RestoreBackupDir, p.cfg.BackupCutID = "", cutID
	}
	for _, p := range f.stores[1:4] {
		f.start(p.ID)
	}
	leader = f.leader(2)
	api := clusterv1connect.NewStoreKVServiceClient(f.client(leader, f.writer), leader.origin)
	read := &cluster.GetRequest{Target: target, Request: &kv.GetRequest{Keyspace: "default", Key: key}}
	isFenced := func(err error) bool {
		return connect.CodeOf(err) == connect.CodeUnavailable && strings.Contains(err.Error(), "quiescing")
	}
	if _, err := api.Get(f.ctx, connect.NewRequest(read)); !isFenced(err) {
		t.Fatalf("quiesced Store did not block a coordinator read: %v", err)
	}
	if _, err := api.Apply(f.ctx, connect.NewRequest(request)); !isFenced(err) {
		t.Fatalf("quiesced Store did not block a coordinator replay: %v", err)
	}
	catalogLeader := f.leader(catalogGroupID)
	if _, err := f.admin(catalogLeader, f.operator).SubmitTopologyChange(f.ctx, connect.NewRequest(&cluster.SubmitTopologyChangeRequest{
		Id: qualificationChangeID(target.ClusterIncarnation, 15),
		Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{
			Target: target, PhysicalSplitKey: mvcc.PhysicalPosition("default", key),
		}},
	})); !isFenced(err) {
		t.Fatalf("quiesced Catalog did not block a new operator change: %v", err)
	}
	placement := func(p *qualificationStore, caller *qualificationStore) clusterv1connect.PlacementServiceClient {
		return clusterv1connect.NewPlacementServiceClient(f.client(p, caller.credentials), p.origin)
	}
	if _, err := placement(catalogLeader, leader).AllocateTimestamp(f.ctx,
		connect.NewRequest(new(cluster.AllocateTimestampRequest))); err != nil {
		t.Fatalf("quiesced cluster blocked Store-role timestamp allocation for recovery: %v", err)
	}
	for _, group := range []uint64{1, 2, 3, 4} {
		current := f.leader(group).node.localReplica(group)
		if err := current.raft.QuorumReadBarrier(f.ctx); err != nil {
			t.Fatal(err)
		}
		f.wait(fmt.Sprintf("stopped-cut alignment for group %d", group), func() bool {
			for _, p := range f.stores[1:4] {
				r := p.node.localReplica(group)
				if r == nil || r.raft.Leader() != current.replicaID || r.raft.Applied() != current.raft.Applied() {
					return false
				}
			}
			return true
		})
	}
	var stopping sync.WaitGroup
	for _, p := range f.stores[1:4] {
		stopping.Go(func() { f.stop(p) })
	}
	stopping.Wait()
	t.Log("coordinator read/replay and operator change fenced; Store recovery allocator permitted; stopped quorum aligned")

	parent := t.TempDir()
	destination := filepath.Join(parent, "complete")
	var cut *backup.Manifest
	measureCutStage(t, "sealed_capture", parent, 0, func() error {
		var err error
		cut, err = backup.Capture(f.ctx, dirs, destination, cutID)
		return err
	})
	var total = cut.Catalog.Bytes
	for _, shard := range cut.Shards {
		total += shard.Image.Bytes
	}
	ackTs := binary.BigEndian.Uint64(ack[16:])
	if len(cut.Shards) != 3 || cut.Timestamp < ackTs {
		t.Fatalf("captured cut omitted a range or acknowledged write: total=%d timestamp=%d ack=%d", total, cut.Timestamp, ackTs)
	}
	measureCutStage(t, "cut_verification", parent, 0, func() error {
		_, err := backup.Load(f.ctx, destination)
		return err
	})
	t.Logf("format=%d ranges=%d cut_bytes=%d image_mib_per_range=%d sealed_timestamp=%d logical_sha256=%x",
		cut.Format, len(cut.Shards), total, mib, cut.Timestamp, cut.LogicalHash)

	if tight := os.Getenv("HITCH_TEST_LOW_SPACE_DIR"); tight != "" {
		negativeCutSpace(t, f, dirs, destination, tight, cutID)
	}
	partial := filepath.Join(parent, "partial")
	ctx, cancel := context.WithCancel(f.ctx)
	seen := make(chan bool, 1)
	go func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				seen <- false
				return
			case <-ticker.C:
				if info, err := os.Stat(filepath.Join(partial, cut.Shards[0].Image.File)); err == nil &&
					info.Size() > 0 && uint64(info.Size()) < cut.Shards[0].Image.Bytes {
					seen <- true
					cancel()
					return
				}
			}
		}
	}()
	_, captureErr := backup.Capture(ctx, dirs, partial, cutID)
	cancel()
	if !<-seen || !errors.Is(captureErr, context.Canceled) {
		t.Fatalf("capture did not stop after partial shard output: %v", captureErr)
	}
	if _, err := backup.Load(f.ctx, partial); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("interrupted destination appeared complete: %v", err)
	}
	prior, err := backup.Load(f.ctx, destination)
	if err != nil || prior.Manifest.LogicalHash != cut.LogicalHash {
		t.Fatalf("interruption damaged the completed cut: %v", err)
	}
	retry, err := backup.Capture(f.ctx, dirs, partial, cutID)
	if err != nil || retry.LogicalHash != cut.LogicalHash {
		t.Fatalf("source could not reproduce its completed cut after interruption: %v", err)
	}
	t.Log("interrupted after partial shard output; incomplete cut rejected; stopped source and prior cut preserved on retry")

	restored := newQualificationCluster(t, "off", false, "")
	// A fixture budget for one generation, not an operator sizing rule.
	maxStageBytes := 2 * uint64(mib) << 20
	for _, p := range restored.stores[1:4] {
		p.cfg.RestoreBackupDir = destination
		measureCutStage(t, "bootstrap_import", p.cfg.DataDir, maxStageBytes, func() error {
			restored.start(p.ID)
			return nil
		})
	}
	p := restored.leader(catalogGroupID)
	live, err := backup.VerifyLive(restored.ctx, *cut, p.cfg.Incarnation, p.cfg.SeedStores,
		func(context.Context) (backup.LiveLayout, error) {
			var out backup.LiveLayout
			restored.call(restored.leader(catalogGroupID), restored.operator, "GET", backup.InspectionLayoutPath, nil, &out, 200)
			return out, nil
		},
		func(_ context.Context, route *cluster.ShardRoute) (mvcc.LogicalDigest, error) {
			var out mvcc.LogicalDigest
			restored.call(restored.leader(route.Target.ShardId), restored.operator, "POST", backup.InspectionDigestPath,
				backup.DigestRequest{Target: route.Target, Range: route.Range}, &out, 200)
			return out, nil
		})
	if err != nil || len(live.Digests) != 3 || bytes.Equal(live.Incarnation, target.ClusterIncarnation) {
		t.Fatalf("isolated restored ranges did not match in the new incarnation: %v, %v", live, err)
	}
	newOwner := restored.leader(2)
	current := newOwner.node.localReplica(2)
	api = clusterv1connect.NewStoreKVServiceClient(restored.client(newOwner, restored.writer), newOwner.origin)
	replay := proto.CloneOf(request)
	replay.Target = current.shardState.Target()
	if got, err := api.Apply(restored.ctx, connect.NewRequest(replay)); connect.CodeOf(err) != connect.CodeFailedPrecondition || got != nil {
		t.Fatalf("restored range accepted a predecessor's phase identity: %v, %v", got, err)
	}
	txnAPI := clusterv1connect.NewTransactionServiceClient(restored.client(newOwner, restored.writer), newOwner.origin)
	statusQuery := &cluster.GetPrimaryStatusRequest{Target: replay.Target, Transaction: replay.Transaction}
	if got, err := txnAPI.GetPrimaryStatus(restored.ctx, connect.NewRequest(statusQuery)); connect.CodeOf(err) != connect.CodeFailedPrecondition || got != nil {
		t.Fatalf("restored range returned a decision for a predecessor's phase identity: %v, %v", got, err)
	}
	read.Target = replay.Target
	got, err := api.Get(restored.ctx, connect.NewRequest(read))
	if err != nil || !bytes.Equal(got.Msg.GetResponse().GetRecord().GetValue(), request.Request.Mutations[0].GetPutValue()) ||
		bytes.Equal(got.Msg.GetResponse().GetRecord().GetRevision(), ack) ||
		current.shardState.PhaseFloor() != cut.Timestamp {
		t.Fatalf("restore did not rebind the acknowledged record and phase floor: %v, %v", got, err)
	}
	t.Log("all live digests matched before client use; predecessor replay refused without changing the restored value")
}

func measureCutStage(t *testing.T, stage, dir string, maxStageBytes uint64, run func() error) {
	t.Helper()
	runtime.GC()
	free := func() uint64 {
		t.Helper()
		var stats syscall.Statfs_t
		if err := syscall.Statfs(dir, &stats); err != nil {
			t.Fatal(err)
		}
		return uint64(stats.Bavail) * uint64(stats.Bsize)
	}
	before := free()
	done, samples := make(chan struct{}), make(chan restoreSample, 1)
	defer func() {
		if done != nil {
			close(done)
		}
	}()
	go sampleRestore(dir, done, samples)
	start := time.Now()
	err := run()
	elapsed := time.Since(start)
	close(done)
	done = nil
	sampled := <-samples
	if err != nil {
		t.Fatal(err)
	}
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		t.Fatal(err)
	}
	rss := uint64(usage.Maxrss)
	if runtime.GOOS != "darwin" {
		rss *= 1024
	}
	t.Logf("%s elapsed=%s sampled_heap_bytes=%d process_peak_rss_bytes=%d sampled_directory_bytes=%d sampled_pending_bytes=%d pending_generations=%d fs_free_before=%d fs_free_after=%d",
		stage, elapsed.Round(time.Millisecond), sampled.heap, rss, sampled.disk, sampled.pending,
		sampled.generations, before, free())
	if sampled.heap > 96<<20 || sampled.pending > maxStageBytes ||
		maxStageBytes != 0 && (sampled.generations != 1 || sampled.pending == 0) {
		t.Fatalf("%s exceeded sampled heap (96 MiB) or one-generation staging budget (%d bytes): %+v", stage, maxStageBytes, sampled)
	}
}

func negativeCutSpace(t *testing.T, f *qualificationCluster, sources []string, original, tight, cutID string) {
	t.Helper()
	dir, err := os.MkdirTemp(tight, "hitch-cut-space-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	}()
	refused := filepath.Join(dir, "no-room")
	if _, err := backup.Capture(f.ctx, sources, refused, cutID); !errors.Is(err, checkpoint.ErrSpace) {
		t.Fatalf("capture accepted a low-space destination: %v", err)
	} else {
		t.Logf("capture low disk: %v", err)
	}
	if _, err := backup.Load(f.ctx, refused); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("low-space capture left a usable artifact: %v", err)
	}
	cfg := testBootstrapConfig(t, map[string]string{"HITCH_STORE_RESTORE_BACKUP_DIR": original})
	cfg.DataDir = filepath.Join(dir, "restore")
	if err := os.Mkdir(cfg.DataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	instance, err := OpenContext(f.ctx, cfg, offlineRestoreCredentials(t))
	if instance != nil {
		_ = instance.Close()
	}
	if instance != nil || !errors.Is(err, checkpoint.ErrSpace) {
		t.Fatalf("restore accepted a low-space generation: %v", err)
	}
	for _, name := range []string{initializedName, "catalog", "raft-1", "raft-2"} {
		if _, err := os.Stat(filepath.Join(cfg.DataDir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("low-space restore initialized %s: %v", name, err)
		}
	}
	t.Logf("import low disk before initialization: %v", err)
}
