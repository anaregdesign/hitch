package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
)

func TestLargeCheckpointCompose(t *testing.T) {
	env := os.Getenv("HITCH_COMPOSE_LARGE_CHECKPOINT_ENV")
	if env == "" {
		t.Skip("set HITCH_COMPOSE_LARGE_CHECKPOINT_ENV to a disposable four-Store fixture with ample disk")
	}
	mode := os.Getenv("HITCH_COMPOSE_LARGE_CHECKPOINT_CASE")
	if mode != "catchup" && mode != "split" {
		t.Fatal("set HITCH_COMPOSE_LARGE_CHECKPOINT_CASE to catchup or split")
	}
	const minimum = 5 * (1 << 28) // 1.25 GiB encoded checkpoint or seed.
	const valueSize, rows, batch = 512 << 10, 2716, 7
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	f := &fixture{t: t, env: env, setup: make(map[uint64]endpoint)}
	operatorID := identity.Identity{Role: identity.OperatorRole, ID: "test-operator"}
	operator := loadOpsCredentials(t, filepath.Dir(env), "operator", operatorID)
	var admins []endpoint
	for id := uint64(1); id <= 4; id++ {
		f.setup[id] = f.client(id, "coordinator", identity.Identity{Role: identity.CoordinatorRole, ID: coordinator})
		if id <= 3 {
			admins = append(admins, f.client(id, "operator", operatorID))
		}
	}
	scrape := func(id uint64) (string, error) {
		call, done := context.WithTimeout(ctx, 2*time.Second)
		defer done()
		return fetchMetrics(call, operator.ClientTLS(identity.Store(id)), 18440+int(id))
	}
	logStore := func(label string, id uint64, sample string) {
		t.Logf("%s store=%d heap_objects_bytes=%d tarp_index_keys=%d tarp_cache_bytes=%d apply_lag=%d replication_lag=%d",
			label, id, metricValue(sample, "hitch_store_go_heap_objects_bytes"), metricValue(sample, "hitch_store_tarp_index_keys"),
			metricValue(sample, "hitch_store_tarp_value_cache_bytes"), metricValue(sample, "hitch_store_raft_max_apply_lag_entries"),
			metricValue(sample, "hitch_store_raft_max_replication_lag_entries"))
	}
	awaitSize := func(id uint64, phase string) uint64 {
		t.Helper()
		stopBy := time.Now().Add(125 * time.Second)
		var last error
		var maxHeap, maxLag uint64
		for ctx.Err() == nil && time.Now().Before(stopBy) {
			sample, err := scrape(id)
			last = err
			if err == nil {
				maxHeap = max(maxHeap, metricValue(sample, "hitch_store_go_heap_objects_bytes"))
				maxLag = max(maxLag, metricValue(sample, "hitch_store_raft_max_apply_lag_entries"))
				if size := metricValue(sample, fmt.Sprintf("hitch_store_snapshot_size_bytes{group=\"data\",phase=%q}", phase)); size >= minimum {
					t.Logf("store=%d phase=%s encoded_bytes=%d sampled_peak_heap=%d sampled_peak_apply_lag=%d",
						id, phase, size, maxHeap, maxLag)
					logStore("after_"+phase, id, sample)
					return size
				}
			}
			time.Sleep(250 * time.Millisecond)
		}
		t.Fatalf("Store %d did not observe a %s of at least %d bytes: %v", id, phase, minimum, last)
		return 0
	}
	keyAt := func(i int) []byte { return binary.BigEndian.AppendUint32([]byte{0xa0}, uint32(i)) }
	valueAt := func(i int) []byte {
		hash := sha256.Sum256(keyAt(i))
		return bytes.Repeat(hash[:], valueSize/len(hash))
	}
	first := txnPhysical(keyAt(0))
	parent := f.lookup(first, 0)
	// A two-voter quorum keeps the split case within a disposable host's
	// disk budget. The catch-up case restarts Store 3 after creating the gap.
	f.compose("stop", "store-3")
	parent = f.lookup(first, 3)
	revisions := make([][]byte, rows)
	var writeLatency []time.Duration
	fillStarted := time.Now()
	for i := 0; i < rows; i += batch {
		key := keyAt(i)
		request := f.onePhase(parent, 1, key, valueAt(i), &kv.Check{
			Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT},
		})
		for j := i + 1; j < i+batch; j++ {
			request.Request.Mutations = append(request.Request.Mutations, &kv.Mutation{
				Key: keyAt(j), Operation: &kv.Mutation_PutValue{PutValue: valueAt(j)},
			})
		}
		var revision []byte
		began := time.Now()
		parent, revision = applyLargeControl(t, ctx, f, parent, request)
		writeLatency = append(writeLatency, time.Since(began))
		for j := i; j < i+batch; j++ {
			revisions[j] = revision
		}
		time.Sleep(25 * time.Millisecond)
		if i%350 == 0 {
			t.Logf("written_keys=%d elapsed=%s", i+batch, time.Since(fillStarted))
			id := leaderStore(parent)
			if sample, err := scrape(id); err == nil {
				logStore("foreground_fill", id, sample)
			} else {
				t.Logf("metrics unavailable on Store %d during fill: %v", id, err)
			}
		}
	}
	t.Logf("acknowledged_keys=%d logical_bytes=%d elapsed=%s", rows, uint64(rows)*valueSize, time.Since(fillStarted))
	for _, window := range []struct {
		label string
		times []time.Duration
	}{{"first_50", writeLatency[:50]}, {"last_50", writeLatency[len(writeLatency)-50:]}} {
		slices.Sort(window.times)
		p := func(percent int) time.Duration { return window.times[(len(window.times)*percent+99)/100-1] }
		t.Logf("write_client_window=%s count=%d p50=%s p95=%s p99=%s", window.label, len(window.times), p(50), p(95), p(99))
	}
	// This committed receipt is outside the measured interval but within the
	// child. Verify exact replay after the receiver becomes the acting leader.
	replayKey := []byte{0xa0, 0xff}
	replay := f.onePhase(parent, 1, replayKey, []byte("receipt"), nil)
	parent, replayRevision := applyLargeControl(t, ctx, f, parent, replay)
	phaseStarted := time.Now()
	var current *cluster.ShardRoute
	switch mode {
	case "catchup":
		awaitSize(leaderStore(parent), "capture")
		f.compose("start", "store-3")
		awaitSize(3, "install")
		t.Logf("lagging_voter_restored_elapsed=%s", time.Since(phaseStarted))
		// Stop the original leader; any serving quorum must include the
		// restored voter. Then replace it with a pristine Store 4 learner.
		victim := leaderStore(f.lookup(first, 0))
		if victim == 3 {
			victim = 1 // The recovered Store already leads; make it necessary for quorum.
		}
		f.compose("stop", fmt.Sprintf("store-%d", victim))
		current = f.lookup(first, victim)
		assertLargeReceipt(t, f, current, replay, replayRevision)
		f.compose("start", fmt.Sprintf("store-%d", victim))
		f.compose("up", "-d", "--no-build", "store-4")
		register := operationID(t, current.Target.ClusterIncarnation)
		submitChange(t, admins, &cluster.SubmitTopologyChangeRequest{Id: register,
			Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{RegisterStore: &cluster.StoreEndpoint{StoreId: 4, Origin: "https://store-4:8443"}},
		})
		awaitChange(t, admins, register)
		current = f.lookup(first, 0)
		move := operationID(t, current.Target.ClusterIncarnation)
		phaseStarted = time.Now()
		submitChange(t, admins, &cluster.SubmitTopologyChangeRequest{Id: move,
			Change: &cluster.SubmitTopologyChangeRequest_MoveReplica{MoveReplica: &cluster.MoveReplica{
				Target: current.Target, SourceReplicaId: current.LeaderReplicaId, DestinationStoreId: 4,
			}},
		})
		awaitChangeWithin(t, admins, move, 150*time.Second)
		awaitSize(4, "install")
		current = f.lookup(first, 0)
		if len(current.Replicas) != 3 || leaderStore(current) != 4 {
			t.Fatalf("replacement is not serving as a voter/leader: %v", current)
		}
	case "split":
		id := operationID(t, parent.Target.ClusterIncarnation)
		submitChange(t, admins, &cluster.SubmitTopologyChangeRequest{Id: id,
			Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{
				Target: parent.Target, PhysicalSplitKey: first,
			}},
		})
		awaitChangeWithin(t, admins, id, 150*time.Second)
		current = f.lookup(first, 0)
		if parent.Target.ShardId == current.Target.ShardId || !bytes.Equal(current.Range.Start, first) {
			t.Fatalf("large split did not publish the exact boundary: %v", current)
		}
		awaitSize(leaderStore(current), "seed")
	}
	t.Logf("%s topology elapsed=%s", mode, time.Since(phaseStarted))
	assertLargeReceipt(t, f, current, replay, replayRevision)
	// Compare every ordered key, value and exact pre-fault revision.
	scan := &cluster.ScanRequest{Target: current.Target, KeyspaceId: 1, Limit: batch,
		PhysicalRange: &cluster.PhysicalKeyRange{Start: first, End: txnPhysical(keyAt(rows))},
	}
	var checked int
	var digest = sha256.New()
	for {
		call, done := context.WithTimeout(ctx, 10*time.Second)
		response, err := f.setup[leaderStore(current)].kv.Scan(call, connect.NewRequest(scan))
		done()
		if err != nil || len(response.Msg.Records) == 0 {
			t.Fatalf("ordered recovery scan after %d records: %v", checked, err)
		}
		for _, record := range response.Msg.Records {
			if checked >= rows || !bytes.Equal(record.Key, keyAt(checked)) ||
				!bytes.Equal(record.Revision, revisions[checked]) || !bytes.Equal(record.Value, valueAt(checked)) {
				t.Fatalf("recovered row %d has a changed key, value or revision: key=%x", checked, record.Key)
			}
			_, _ = digest.Write(record.Key)
			_, _ = digest.Write(record.Value)
			_, _ = digest.Write(record.Revision)
			checked++
		}
		if !response.Msg.HasMore {
			break
		}
		scan.PhysicalAfterKey = txnPhysical(keyAt(checked - 1))
		scan.PhysicalRange.Start = scan.PhysicalAfterKey
	}
	if checked != rows {
		t.Fatalf("verified %d records, want %d", checked, rows)
	}
	t.Logf("ordered_records=%d digest=%x exact_revisions=true", checked, digest.Sum(nil))
}

func applyLargeControl(t *testing.T, ctx context.Context, f *fixture, route *cluster.ShardRoute, request *cluster.ApplyRequest) (*cluster.ShardRoute, []byte) {
	t.Helper()
	until := time.Now().Add(25 * time.Second)
	var last error
	for ctx.Err() == nil && time.Now().Before(until) {
		response, err := f.storeApply(route, request)
		if err == nil {
			if revision := response.GetResponse().GetApplied().GetRevision(); len(revision) != 0 {
				return route, revision
			}
			if response.GetRetry() == nil {
				t.Fatalf("large write at %x did not apply: %v", request.Transaction.PrimaryKey, response)
			}
			// A persisted retry decision proves the old identity had no effect.
			request.Transaction.StartTs, request.ProposedCommitTs = f.allocate(), f.allocate()
			continue
		}
		last = err
		switch connect.CodeOf(err) {
		case connect.CodeFailedPrecondition, connect.CodeUnavailable, connect.CodeDeadlineExceeded, connect.CodeAborted:
			// The same attempt identity reconciles an ambiguous transport failure.
			route = f.lookup(txnPhysical(request.Transaction.PrimaryKey), 0)
			request.Target = route.Target
		default:
			t.Fatalf("large write at %x: %v", request.Transaction.PrimaryKey, err)
		}
	}
	t.Fatalf("large write at %x could not reconcile: %v", request.Transaction.PrimaryKey, last)
	return nil, nil
}

func assertLargeReceipt(t *testing.T, f *fixture, route *cluster.ShardRoute, original *cluster.ApplyRequest, revision []byte) {
	t.Helper()
	// Querying the durable primary result avoids dispatching a new attempt.
	result := f.status(route, original.Transaction).GetOnePhaseResult()
	if !bytes.Equal(result.GetApplied().GetRevision(), revision) {
		t.Fatalf("primary result lost its exact committed revision: %v", result)
	}
}
