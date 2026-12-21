package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"github.com/anaregdesign/hitch/sdk"
)

type registerOp struct {
	tierAttempt
	Value string `json:"value"`
}

type registerBatch struct {
	Key []byte       `json:"key"`
	Ops []registerOp `json:"operations"`
	End string       `json:"final_value"`
}

// Each batch has a fresh register. After resolving all possible writes from
// receipts, search exact real-time topological orders, not just a TS sort.
func registerLinearizable(ops []registerOp, final string) bool {
	if len(ops) > 63 {
		return false
	}
	type state struct {
		done  uint64
		value string
	}
	predecessors := make([]uint64, len(ops))
	for i, op := range ops {
		if op.End < op.Start {
			return false
		}
		for j, other := range ops {
			if i != j && other.End < op.Start {
				predecessors[i] |= 1 << j
			}
		}
	}
	visited := make(map[state]bool)
	full := (uint64(1) << len(ops)) - 1
	var visit func(state) bool
	visit = func(s state) bool {
		if s.done == full {
			return s.value == final
		}
		if visited[s] {
			return false
		}
		visited[s] = true
		for i, op := range ops {
			bit := uint64(1) << i
			if s.done&bit != 0 || predecessors[i]&^s.done != 0 {
				continue
			}
			next := state{done: s.done | bit, value: s.value}
			if op.Operation == "1pc" {
				next.value = op.Value
			} else if op.Value != s.value {
				continue
			}
			if visit(next) {
				return true
			}
		}
		return false
	}
	return visit(state{})
}

func TestRegisterHistoryChecker(t *testing.T) {
	write := registerOp{tierAttempt: tierAttempt{Operation: "1pc", Start: 1, End: 4}, Value: "w"}
	read := registerOp{tierAttempt: tierAttempt{Operation: "get", Start: 2, End: 5}}
	if !registerLinearizable([]registerOp{write, read}, "w") {
		t.Fatal("overlapping read may precede the write")
	}
	read.Start = 5
	if registerLinearizable([]registerOp{write, read}, "w") {
		t.Fatal("read after completed write cannot see the initial value")
	}
	read.Start, read.Value = 2, "unwritten"
	if registerLinearizable([]registerOp{write, read}, "w") {
		t.Fatal("no linearization may invent an observed value")
	}
}

type tierPairRead struct {
	Key      []byte `json:"key"`
	Start    int64  `json:"start_ns"`
	End      int64  `json:"end_ns"`
	Value    []byte `json:"value,omitempty"`
	Revision []byte `json:"revision,omitempty"`
	View     []byte `json:"read_view,omitempty"`
	Outcome  string `json:"outcome"`
}

func TestTier2History(t *testing.T) {
	tierRun(t, "gate1-history", func(ctx context.Context, t *testing.T, dir string, evidence map[string]any) {
		f := newTierFixture(ctx, t, dir, true, true, false, false)
		f.checkPairRoutes(ctx)
		first, last := []byte{0xd0, 'n'}, []byte{0xd0, 'z'}
		for _, key := range [][]byte{first, last} {
			put(t, ctx, f.direct, key, key)
		}
		left, right := []byte{0x24, 's'}, []byte{0xe1, 's'}
		epoch := time.Now()
		pairWrite := func(space kvKeyspace, n int) tierAttempt {
			entry := f.pair("snapshot", n, true)
			request := entry.request()
			request.Mutations = append(request.Mutations, tierMutation(left, entry.value), tierMutation(right, entry.value))
			return tierAttemptOne(ctx, epoch, space, "SDK", "2pc", nil, &entry, request)
		}
		writes := []tierAttempt{pairWrite(f.direct, 0)}
		if writes[0].Outcome != "ACK" {
			t.Fatalf("initialize invariant pair: %+v", writes[0])
		}
		route := f.shardRoute(ctx, right)
		f.change(ctx, route, &cluster.SubmitTopologyChangeRequest{Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{
			RegisterStore: &cluster.StoreEndpoint{StoreId: 4, Origin: f.storeOrigin(4)},
		}})

		var histories []registerBatch
		var views [][3]tierPairRead
		var skewRounds []tierWriteSkewRound
		var workers sync.WaitGroup
		stop := make(chan struct{})
		done := func() bool {
			select {
			case <-stop:
				return true
			default:
				return ctx.Err() != nil
			}
		}
		workers.Go(func() {
			for i := uint16(1); i <= 110 && !done(); i++ {
				histories = append(histories, f.historyBatch(ctx, epoch, first, last, i))
				tierSleep(ctx, 90*time.Millisecond)
			}
		})
		workers.Go(func() {
			for n := 1; n <= 160 && !done(); n++ {
				space := f.direct
				if n%2 != 0 {
					space = f.gateway
				}
				writes = append(writes, pairWrite(space, n))
				tierSleep(ctx, 110*time.Millisecond)
			}
		})
		workers.Go(func() {
			for i := 0; i < 200 && !done(); i++ {
				space := f.gateway
				if i%2 != 0 {
					space = f.direct
				}
				views = append(views, [3]tierPairRead{observePair(ctx, epoch, space, left),
					observePair(ctx, epoch, space, right), observePair(ctx, epoch, space, left)})
				tierSleep(ctx, 60*time.Millisecond)
			}
		})
		workers.Go(func() {
			for seq := uint16(1); seq <= 90 && !done(); seq++ {
				if round, ok := f.writeSkewRound(ctx, epoch, seq); ok || round.Init.Operation != "" {
					skewRounds = append(skewRounds, round)
				}
				tierSleep(ctx, 120*time.Millisecond)
			}
		})
		defer func() {
			if stop != nil {
				close(stop)
				workers.Wait()
			}
		}()

		type window struct {
			Name      string `json:"name"`
			Start     int64  `json:"start_ns"`
			End       int64  `json:"end_ns"`
			Overlap   int    `json:"overlapping_operations"`
			OldLeader uint64 `json:"old_leader,omitempty"`
			NewLeader uint64 `json:"new_leader,omitempty"`
		}
		var windows []window
		tierSleep(ctx, 550*time.Millisecond)
		old := f.leader(ctx, route, right, 0)
		start := time.Since(epoch).Nanoseconds()
		if err := f.stores[old].stop(syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
		replacement := f.leader(ctx, route, right, old)
		if err := f.stores[old].start(ctx); err != nil {
			t.Fatal(err)
		}
		f.waitStoreReady(ctx, f.stores[old])
		windows = append(windows, window{Name: "leader-kill", Start: start, End: time.Since(epoch).Nanoseconds(),
			OldLeader: old, NewLeader: replacement})

		old = f.leader(ctx, route, right, 0)
		cut := &tierLinkFault{store: old}
		start = time.Since(epoch).Nanoseconds()
		f.links.Store(cut)
		replacement = f.leader(ctx, route, right, old)
		f.links.Store(nil)
		f.waitStoreReady(ctx, f.stores[old])
		windows = append(windows, window{Name: "leader-isolation", Start: start, End: time.Since(epoch).Nanoseconds(),
			OldLeader: old, NewLeader: replacement})
		if cut.out.Load() == 0 || cut.in.Load() == 0 {
			t.Error("did not exercise both directions of the fixture Raft partition")
		}

		start = time.Since(epoch).Nanoseconds()
		_, child := f.split(ctx, []byte{0xc0})
		windows = append(windows, window{Name: "split", Start: start, End: time.Since(epoch).Nanoseconds()})
		old = f.leader(ctx, child, right, 0)
		var source uint64
		for _, replica := range child.Replicas {
			if replica.GetStore().GetStoreId() == old {
				source = replica.ReplicaId
			}
		}
		if source == 0 {
			t.Fatal("serving leader not present in child membership")
		}
		start = time.Since(epoch).Nanoseconds()
		f.change(ctx, child, &cluster.SubmitTopologyChangeRequest{Change: &cluster.SubmitTopologyChangeRequest_MoveReplica{
			MoveReplica: &cluster.MoveReplica{Target: child.Target, SourceReplicaId: source, DestinationStoreId: 4},
		}})
		_, moved := f.lookupPlacement(ctx, right, false)
		var hasDestination bool
		for _, replica := range moved.Replicas {
			hasDestination = hasDestination || replica.GetStore().GetStoreId() == 4
			if replica.ReplicaId == source || replica.Learner {
				t.Fatalf("retired voter or learner still present: %s", shardDescription(moved))
			}
		}
		if !hasDestination || len(moved.Replicas) != 3 ||
			moved.Target.MembershipVersion != child.Target.MembershipVersion+3 {
			t.Fatalf("MoveReplica did not publish a replacement voter: %s", shardDescription(moved))
		}
		windows = append(windows, window{Name: "move-replica", Start: start, End: time.Since(epoch).Nanoseconds()})
		evidence["membership"] = map[string]any{"child_shard": moved.Target.ShardId, "retired_replica": source,
			"destination_store": 4, "membership_version": moved.Target.MembershipVersion}

		mergeKeyPre := []byte{0x40, 'm', 1}
		mergeKeyPost := []byte{0x40, 'm', 2}
		put(t, ctx, f.direct, mergeKeyPre, []byte("before-split"))
		start = time.Since(epoch).Nanoseconds()
		leftHalf, rightHalf := f.split(ctx, []byte{0x30})
		windows = append(windows, window{Name: "split-lower", Start: start, End: time.Since(epoch).Nanoseconds()})
		put(t, ctx, f.gateway, mergeKeyPost, []byte("on-merge-source"))
		// Populate both Direct and Gateway route caches for rightHalf before fencing/merging it.
		if got, err := f.direct.Get(ctx, &kv.GetRequest{Key: mergeKeyPost}); err != nil || !bytes.Equal(got.GetRecord().GetValue(), []byte("on-merge-source")) {
			t.Fatalf("Direct pre-merge read on rightHalf failed: %v, %v", got, err)
		}
		start = time.Since(epoch).Nanoseconds()
		merged := f.merge(ctx, leftHalf, rightHalf)
		windows = append(windows, window{Name: "merge", Start: start, End: time.Since(epoch).Nanoseconds()})
		for _, check := range []struct {
			key  []byte
			want []byte
		}{
			{mergeKeyPre, []byte("before-split")},
			{mergeKeyPost, []byte("on-merge-source")},
		} {
			for _, space := range []kvKeyspace{f.direct, f.gateway} {
				got, err := space.Get(ctx, &kv.GetRequest{Key: check.key})
				if err != nil || !bytes.Equal(got.GetRecord().GetValue(), check.want) {
					t.Fatalf("post-merge read of %x failed: got=%v err=%v", check.key, got.GetRecord(), err)
				}
			}
		}
		evidence["merge"] = map[string]any{
			"left_shard":         leftHalf.Target.ShardId,
			"retired_right":      rightHalf.Target.ShardId,
			"merged_range_epoch": merged.Target.RangeEpoch,
		}

		tierSleep(ctx, 400*time.Millisecond)
		close(stop)
		workers.Wait()
		stop = nil
		evidence["register_batches"], evidence["pair_snapshot_reads"], evidence["fault_windows"] = histories, views, windows
		for at := range windows {
			for _, batch := range histories {
				for _, op := range batch.Ops {
					if op.Start < windows[at].End && op.End > windows[at].Start {
						windows[at].Overlap++
					}
				}
			}
			for _, a := range writes {
				if a.Start < windows[at].End && a.End > windows[at].Start {
					windows[at].Overlap++
				}
			}
			for _, sr := range skewRounds {
				if sr.Init.Start < windows[at].End && sr.Init.End > windows[at].Start {
					windows[at].Overlap++
				}
				for _, c := range sr.Contenders {
					if c.Operation != "" && c.Start < windows[at].End && c.End > windows[at].Start {
						windows[at].Overlap++
					}
				}
			}
			if windows[at].Overlap == 0 {
				t.Errorf("no recorded operation overlapped %s", windows[at].Name)
			}
		}
		for i := range histories {
			f.checkRegisterBatch(ctx, &histories[i])
		}
		f.verifyWriteSkewRounds(ctx, skewRounds, evidence)
		bgWrites := len(writes)
		lost, partial, unresolved := f.verifyPairs(ctx, writes[:bgWrites])
		waitPairReady, cancelPairReady := context.WithTimeout(ctx, 8*time.Second)
		if err := tierPoll(waitPairReady, func() (bool, error) {
			if observePair(waitPairReady, epoch, f.direct, left).Outcome != "ACK" ||
				observePair(waitPairReady, epoch, f.direct, right).Outcome != "ACK" {
				return false, nil
			}
			for _, origin := range f.origins {
				gw := f.keyspace(origin)
				if observePair(waitPairReady, epoch, gw, left).Outcome != "ACK" ||
					observePair(waitPairReady, epoch, gw, right).Outcome != "ACK" {
					return false, nil
				}
			}
			return true, nil
		}); err != nil {
			cancelPairReady()
			t.Fatalf("invariant pair keys did not settle after nemesis: %v", err)
		}
		cancelPairReady()
		// The public API has no cross-shard Read View token. The three
		// timed reads and the actual cross-shard revision guard are
		// complementary oracles, not a multi-shard scan snapshot.
		f.guardSnapshotPair(ctx, left, right, epoch, &writes, pairWrite, evidence)
		f.checkUncommittedPair(ctx, epoch, evidence)
		writes = append(writes, f.proveLostResponses(ctx, epoch)...)
		postLost, postPartial, postUnresolved := f.verifyPairs(ctx, writes[bgWrites:])
		lost += postLost
		partial += postPartial
		unresolved += postUnresolved
		evidence["pair_writes"], evidence["pair_counts"] = writes, tierCountsFor(len(writes), writes)
		evidence["lost_ack_reads"], evidence["partial_pair_reads"], evidence["unresolved"] = lost, partial, unresolved
		checkPairViews(t, views, writes, evidence)
	})
}

func (f *tierFixture) historyBatch(ctx context.Context, epoch time.Time, first, last []byte, id uint16) registerBatch {
	batch := registerBatch{Key: binary.BigEndian.AppendUint16([]byte{0xd0, 'r'}, id), Ops: make([]registerOp, 7)}
	var clients sync.WaitGroup
	for i, kind := range []string{"1pc", "get", "batch_get", "scan", "1pc", "get", "scan"} {
		clients.Go(func() {
			space, path := f.direct, "Direct"
			if i%2 != 0 {
				space, path = f.gateway, "Gateway"
			}
			if kind == "1pc" {
				value := fmt.Sprintf("register-%d-%d", id, i)
				receipt := append(binary.BigEndian.AppendUint16([]byte{0xd0, 'a'}, id), byte(i))
				entry := receiptWrite{key: receipt, receipt: receipt, value: []byte(value)}
				request := &kv.ApplyRequest{
					Checks:    []*kv.Check{{Key: receipt, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}}},
					Mutations: []*kv.Mutation{tierMutation(batch.Key, entry.value), tierMutation(receipt, entry.value)},
				}
				batch.Ops[i] = registerOp{tierAttemptOne(ctx, epoch, space, path, kind, nil, &entry, request), value}
				return
			}
			hop, cancel := context.WithTimeout(ctx, tierDeadline)
			defer cancel()
			op := registerOp{tierAttempt: tierAttempt{Path: path, Operation: kind, Start: time.Since(epoch).Nanoseconds()}}
			var record *kv.Record
			var err error
			switch kind {
			case "get":
				reply, gotErr := space.Get(hop, &kv.GetRequest{Key: batch.Key})
				err, record = gotErr, reply.GetRecord()
			case "batch_get":
				reply, gotErr := space.BatchGet(hop, &kv.BatchGetRequest{Keys: [][]byte{batch.Key, first, batch.Key}})
				err = gotErr
				if err == nil {
					r := reply.GetResults()
					if len(r) != 3 || !bytes.Equal(r[1].GetRecord().GetKey(), first) ||
						!bytes.Equal(r[0].GetRecord().GetValue(), r[2].GetRecord().GetValue()) ||
						!bytes.Equal(r[0].GetRecord().GetRevision(), r[2].GetRecord().GetRevision()) {
						err = errors.New("invalid ordered BatchGet snapshot")
					} else {
						record = r[0].GetRecord()
					}
				}
			case "scan":
				reply, gotErr := space.Scan(hop, &kv.ScanRequest{Range: &kv.KeyRange{Start: first, End: append(bytes.Clone(last), 0)}, Limit: 128})
				err = gotErr
				if err == nil {
					items := reply.GetRecords()
					if len(items) < 2 || !bytes.Equal(items[0].GetKey(), first) ||
						!bytes.Equal(items[len(items)-1].GetKey(), last) || len(reply.GetNextPageToken()) != 0 {
						err = errors.New("scan omitted invariant endpoints or returned an unexpected page")
					}
					for j, item := range items {
						if j != 0 && bytes.Compare(items[j-1].GetKey(), item.GetKey()) >= 0 {
							err = errors.New("scan is not strictly increasing")
						}
						if bytes.Equal(item.GetKey(), batch.Key) {
							record = item
						}
					}
				}
			}
			op.End = time.Since(epoch).Nanoseconds()
			if err == nil {
				op.Outcome, op.Value, op.Revision = "ACK", string(record.GetValue()), record.GetRevision()
			} else {
				op.Outcome, op.Error = tierRPCOutcome(err), err.Error()
			}
			batch.Ops[i] = op
		})
	}
	clients.Wait()
	return batch
}

func (f *tierFixture) checkRegisterBatch(ctx context.Context, batch *registerBatch) {
	f.t.Helper()
	var usable []registerOp
	for index := range batch.Ops {
		op := &batch.Ops[index]
		if op.Outcome == "unexpected" {
			f.t.Errorf("unexpected %s while checking register %x: %s", op.Operation, batch.Key, op.Error)
		}
		if op.write == nil {
			if op.Outcome == "ACK" {
				usable = append(usable, *op)
			}
			continue
		}
		expected := op.Revision
		if op.Outcome == "unknown" || op.Outcome == "unavailable" {
			d, rev, err := f.settle(ctx, op.write.receipt, op.Outcome)
			if err != nil {
				f.t.Error(err)
				continue
			}
			op.Settled, op.SettledRevision, expected = d, rev, rev
		}
		record, err := f.direct.Get(ctx, &kv.GetRequest{Key: op.write.receipt})
		if err != nil || (record.GetRecord() != nil) != (len(expected) > 0) ||
			(len(expected) != 0 && (!bytes.Equal(record.GetRecord().GetRevision(), expected) || string(record.GetRecord().GetValue()) != op.Value)) {
			f.t.Errorf("register receipt changed or lost: %x: %v, %v", op.write.receipt, record, err)
		}
		if len(expected) != 0 {
			confirmed := *op
			if op.Outcome != "ACK" {
				// A transport error is not a KV completion. Place the
				// resolved write anywhere before the final durable read.
				confirmed.End = math.MaxInt64
			}
			usable = append(usable, confirmed)
		}
	}
	read, err := f.direct.Get(ctx, &kv.GetRequest{Key: batch.Key})
	viaGateway, gatewayErr := f.gateway.Get(ctx, &kv.GetRequest{Key: batch.Key})
	batch.End = string(read.GetRecord().GetValue())
	if err != nil || gatewayErr != nil || !bytes.Equal(read.GetRecord().GetRevision(), viaGateway.GetRecord().GetRevision()) ||
		batch.End != string(viaGateway.GetRecord().GetValue()) || !registerLinearizable(usable, batch.End) {
		f.t.Errorf("no valid linearization for register %x (final %q over %d completed operations)", batch.Key, batch.End, len(usable))
	}
}

func observePair(ctx context.Context, epoch time.Time, space kvKeyspace, key []byte) tierPairRead {
	r := tierPairRead{Key: key, Start: time.Since(epoch).Nanoseconds()}
	hop, cancel := context.WithTimeout(ctx, tierDeadline)
	reply, err := space.Get(hop, &kv.GetRequest{Key: key})
	cancel()
	r.End = time.Since(epoch).Nanoseconds()
	if err == nil {
		r.Outcome, r.Value, r.Revision, r.View = "ACK", reply.GetRecord().GetValue(), reply.GetRecord().GetRevision(), reply.GetReadView()
	} else {
		r.Outcome = tierRPCOutcome(err)
	}
	return r
}

func checkPairViews(t *testing.T, views [][3]tierPairRead, writes []tierAttempt, evidence map[string]any) {
	t.Helper()
	byRevision := make(map[string]tierAttempt)
	for _, a := range writes {
		if a.write != nil && bytes.HasPrefix(a.write.value, []byte("release/tier2/snapshot/")) {
			revision := a.Revision
			if a.Settled == "committed" {
				revision = a.SettledRevision
			}
			if a.Outcome == "ACK" || a.Settled == "committed" {
				byRevision[string(revision)] = a
			}
		}
	}
	var dirty, skewed, complete int
	seenViews := make(map[string]string)
	seenCommits := make(map[string]uint64)
	for _, triplet := range views {
		var order [3]uint64
		for i, read := range triplet {
			if read.Outcome != "ACK" {
				continue
			}
			write, ok := byRevision[string(read.Revision)]
			if len(read.Revision) != 24 || !ok || !bytes.Equal(write.write.value, read.Value) || write.Start > read.End {
				dirty++
				continue
			}
			order[i] = binary.BigEndian.Uint64(read.Revision[16:])
			if seenCommits[string(read.Key)] > order[i] {
				skewed++
			}
			seenCommits[string(read.Key)] = order[i]
			if len(read.View) != 0 {
				scope := string(read.Key) + "/" + string(read.View)
				if previous, exists := seenViews[scope]; exists && previous != string(read.Revision) {
					skewed++
				}
				seenViews[scope] = string(read.Revision)
			}
		}
		if order[0] != 0 && order[1] != 0 && order[2] != 0 {
			complete++
			if order[0] > order[1] || order[1] > order[2] {
				skewed++
			}
		}
	}
	evidence["snapshot_checks"] = map[string]int{"complete_cross_shard_brackets": complete,
		"dirty_or_unproven_values": dirty, "skew_or_read_view_regressions": skewed}
	if dirty != 0 || skewed != 0 || complete == 0 {
		t.Errorf("pair snapshot history: %d complete brackets, %d unproven/dirty, %d skewed", complete, dirty, skewed)
	}
}

func (f *tierFixture) guardSnapshotPair(ctx context.Context, left, right []byte, epoch time.Time, writes *[]tierAttempt,
	pairWrite func(kvKeyspace, int) tierAttempt, evidence map[string]any) {
	f.t.Helper()
	var previous tierPairRead
	var a tierAttempt
	for seq := 999; seq < 1003; seq++ {
		previous = observePair(ctx, epoch, f.direct, left)
		a = pairWrite(f.gateway, seq)
		*writes = append(*writes, a)
		if a.Outcome == "ACK" {
			break
		}
		if a.Outcome == "unknown" || a.Outcome == "unavailable" {
			if _, _, err := f.settle(ctx, a.write.key, a.Outcome); err != nil {
				f.t.Fatalf("settle guard pair write %d (%s): %v", seq, a.Error, err)
			}
		}
		_ = observePair(ctx, epoch, f.direct, left)
		_ = observePair(ctx, epoch, f.gateway, right)
	}
	latestA, latestB := observePair(ctx, epoch, f.direct, left), observePair(ctx, epoch, f.gateway, right)
	if a.Outcome != "ACK" || previous.Outcome != "ACK" || bytes.Equal(previous.Revision, latestB.Revision) ||
		!bytes.Equal(a.Revision, latestA.Revision) || !bytes.Equal(a.Revision, latestB.Revision) {
		f.t.Fatalf("cannot establish distinct old/new cross-shard revisions for guard: write %+v previous %v current %v/%v", a, previous, latestA, latestB)
	}
	if len(previous.View) != 0 {
		_, err := f.direct.Get(ctx, &kv.GetRequest{Key: left, ReadView: previous.View})
		evidence["old_pair_view_invalidated"] = errors.Is(err, sdk.ErrReadViewChanged)
		if !errors.Is(err, sdk.ErrReadViewChanged) {
			f.t.Errorf("a changed pair validated its previous Read View: %v", err)
		}
	}
	for _, probe := range []struct {
		name string
		rev  []byte
		want string
	}{{"mixed", previous.Revision, "conflict"}, {"matching", latestA.Revision, "ACK"}} {
		entry := f.pair("snapshot-guard-"+probe.name, 0, true)
		req := entry.request()
		req.Checks = append(req.Checks,
			&kv.Check{Key: left, Condition: &kv.Check_Revision{Revision: probe.rev}},
			&kv.Check{Key: right, Condition: &kv.Check_Revision{Revision: latestB.Revision}})
		guard := tierAttemptOne(ctx, epoch, f.direct, "Direct", "2pc", nil, &entry, req)
		*writes = append(*writes, guard)
		evidence["snapshot_guard_"+probe.name] = guard
		if guard.Outcome != probe.want {
			f.t.Errorf("cross-shard %s revision pair: got %s, want %s", probe.name, guard.Outcome, probe.want)
		}
	}
}

func (f *tierFixture) checkUncommittedPair(ctx context.Context, epoch time.Time, evidence map[string]any) {
	f.t.Helper()
	left, right := []byte{0x23, 'd'}, []byte{0xe2, 'd'}
	ref := f.abandonIntent(ctx, left, right)
	var reads [2]tierPairRead
	var wg sync.WaitGroup
	for i, key := range [][]byte{left, right} {
		wg.Go(func() { reads[i] = observePair(ctx, epoch, f.direct, key) })
	}
	wg.Wait()
	evidence["reads_of_uncommitted_pair"] = reads
	for _, read := range reads {
		if len(read.Revision) != 0 || len(read.Value) != 0 || read.Outcome == "unexpected" {
			f.t.Errorf("a pending intent was observed or returned an unexpected error: %+v", read)
		}
	}
	var status *cluster.PrimaryStatus
	wait, cancel := context.WithTimeout(ctx, 8*time.Second)
	err := tierPoll(wait, func() (bool, error) {
		route, err := f.txnRoute(wait, ref)
		if err != nil {
			return false, nil
		}
		got, err := f.atPrimary(wait, ref, route, true)
		if err != nil || got.GetRolledBack() == nil {
			return false, nil
		}
		status = got
		return true, nil
	})
	cancel()
	if err != nil || status.GetRolledBack() == nil {
		f.t.Fatalf("could not fence the deliberately uncommitted pair: %v, %v", status, err)
	}
}

func (f *tierFixture) proveLostResponses(ctx context.Context, epoch time.Time) []tierAttempt {
	f.t.Helper()
	var attempts []tierAttempt
	for _, forward := range []bool{false, true} {
		drop := &responseDropGateway{upstream: rawClient(f.t, f.roots, f.client, f.origins[0]), commit: forward}
		_, handler := kvv1connect.NewKVServiceHandler(drop)
		server := httptest.NewUnstartedServer(handler)
		server.EnableHTTP2 = true
		server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert,
			ClientCAs: f.roots, Certificates: []tls.Certificate{loadCertificate(f.t, filepath.Join(f.pki, "gateway-1"))}}
		server.StartTLS()
		f.t.Cleanup(server.Close)
		space := f.keyspace(server.URL, f.origins[1])
		entry := f.pair(fmt.Sprintf("lost-response-forward=%t", forward), 0, true)
		a := tierAttemptOne(ctx, epoch, space, "Gateway", "2pc", nil, &entry, entry.request())
		attempts = append(attempts, a)
		if a.Outcome != "unknown" || drop.calls.Load() != 1 || (drop.forwards.Load() == 1) != forward {
			f.t.Errorf("response-loss probe forwarded=%t did not produce a single unknown: %+v", forward, a)
		}
	}
	return attempts
}

// A coordinator may disappear between the secondary and primary Prewrites.
// Exercise the same receipt gate as the Compose minority history, without
// relying on the timing of a Docker disconnect to strand an intent.
func TestTier2MinorityReceipt(t *testing.T) {
	tierRun(t, "minority-receipt", func(ctx context.Context, t *testing.T, dir string, evidence map[string]any) {
		f := newTierFixture(ctx, t, dir, true, false, false, false)
		f.checkPairRoutes(ctx)
		base := f.pair("minority", 1, true)
		reply, err := f.gateway.Apply(ctx, base.request())
		rev := reply.GetApplied().GetRevision()
		if err != nil || len(rev) == 0 {
			t.Fatalf("baseline Apply: %v %v", reply, err)
		}
		waitReceipt(t, ctx, f.gateway, base, rev)
		write := f.pair("minority", 2, true)
		_, route := f.placement(ctx, write.key)
		old := f.leader(ctx, route, base.key, 0)
		ref := f.leaveIntents(ctx, write.key, write.receipt, false)
		if f.retentionSample(ctx).Intents == 0 {
			t.Fatal("missing secondary intent")
		}
		cut := &tierLinkFault{store: old}
		f.links.Store(cut)
		defer f.links.Store(nil)
		evidence["old_leader"] = old
		evidence["new_leader"] = f.leader(ctx, route, base.key, old)
		start := time.Now()
		if err := f.waitConnectedIntents(ctx, fmt.Sprintf("store-%d", old)); err != nil {
			t.Fatal(err)
		}
		evidence["settlement_ms"] = time.Since(start).Milliseconds()
		f.links.Store(nil)
		status, err := f.primaryStatus(ctx, ref)
		if err != nil || status.GetRolledBack() == nil {
			t.Fatalf("expected durable rollback of abandoned transaction: %v %v", status, err)
		}
		for _, path := range []kvKeyspace{f.direct, f.gateway} {
			waitReceipt(t, ctx, path, base, rev)
			if verdict := waitReceipt(t, ctx, path, write, nil); verdict == "receipt confirmed" {
				t.Fatal("abandoned secondary became visible")
			}
		}
		evidence["decision"] = "rolled_back"
	})
}
