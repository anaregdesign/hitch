package integration

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

const tierDeadline = 2 * time.Second

type tierAttempt struct {
	Path            string `json:"path"`
	Operation       string `json:"operation"`
	Start           int64  `json:"start_ns"`
	End             int64  `json:"end_ns"`
	Outcome         string `json:"outcome"`
	Code            string `json:"rpc_code,omitempty"`
	Error           string `json:"error,omitempty"`
	Receipt         string `json:"receipt,omitempty"`
	Revision        []byte `json:"revision,omitempty"`
	Settled         string `json:"settled,omitempty"`
	SettledRevision []byte `json:"settled_revision,omitempty"`
	write           *receiptWrite
}

func tierApplyOutcome(reply *kv.ApplyResponse, err error) string {
	switch {
	case err == nil && len(reply.GetApplied().GetRevision()) > 0:
		return "ACK"
	case err == nil && reply.GetConditionFailed() != nil:
		return "conflict"
	case errors.Is(err, sdk.ErrUnknownCommit), tierRPCOutcome(err) == "timeout":
		return "unknown"
	default:
		return tierRPCOutcome(err)
	}
}

func tierRPCOutcome(err error) string {
	if err == nil {
		return "unexpected"
	}
	if errors.Is(err, sdk.ErrTransactionConflict) || errors.Is(err, sdk.ErrReadViewChanged) {
		return "conflict"
	}
	if errors.Is(err, context.DeadlineExceeded) || connect.CodeOf(err) == connect.CodeDeadlineExceeded {
		return "timeout"
	}
	switch connect.CodeOf(err) {
	case connect.CodeResourceExhausted:
		return "busy"
	case connect.CodeUnavailable:
		return "unavailable"
	case connect.CodeAborted:
		return "aborted"
	case connect.CodeCanceled:
		return "canceled"
	default:
		return "unexpected"
	}
}

func tierMutation(key, value []byte) *kv.Mutation {
	return &kv.Mutation{Key: key, Operation: &kv.Mutation_PutValue{PutValue: value}}
}

func tierAttemptOne(ctx context.Context, epoch time.Time, space kvKeyspace, path, kind string, readKey []byte,
	write *receiptWrite, request *kv.ApplyRequest) tierAttempt {
	result := tierAttempt{Path: path, Operation: kind, Start: time.Since(epoch).Nanoseconds(), write: write}
	hop, cancel := context.WithTimeout(ctx, tierDeadline)
	defer cancel()
	var err error
	switch kind {
	case "get":
		var reply *kv.GetResponse
		reply, err = space.Get(hop, &kv.GetRequest{Key: readKey})
		if err == nil && bytes.Equal(reply.GetRecord().GetValue(), readKey) {
			result.Outcome = "ACK"
		} else {
			result.Outcome = tierRPCOutcome(err)
		}
	case "scan":
		var reply *kv.ScanResponse
		reply, err = space.Scan(hop, &kv.ScanRequest{Range: &kv.KeyRange{Start: readKey, End: append(bytes.Clone(readKey), 0)}, Limit: 1})
		if err == nil && len(reply.GetRecords()) == 1 && bytes.Equal(reply.Records[0].Key, readKey) &&
			bytes.Equal(reply.Records[0].Value, readKey) {
			result.Outcome = "ACK"
		} else {
			result.Outcome = tierRPCOutcome(err)
		}
	default:
		var reply *kv.ApplyResponse
		reply, err = space.Apply(hop, request)
		result.Outcome = tierApplyOutcome(reply, err)
		result.Revision = reply.GetApplied().GetRevision()
		if write != nil {
			result.Receipt = fmt.Sprintf("%x", write.receipt)
		}
	}
	result.End = time.Since(epoch).Nanoseconds()
	if err != nil {
		result.Code = connect.CodeOf(err).String()
		result.Error = err.Error()
	}
	return result
}

type tierCounts struct {
	Offered   int            `json:"offered"`
	Attempted int            `json:"attempted"`
	Outcomes  map[string]int `json:"outcomes"`
	P95MS     float64        `json:"p95_ms"`
	MaxMS     float64        `json:"max_ms"`
}

func tierCountsFor(offered int, attempts []tierAttempt) tierCounts {
	s := tierCounts{Offered: offered, Attempted: len(attempts), Outcomes: make(map[string]int)}
	spans := make([]int64, 0, len(attempts))
	for _, a := range attempts {
		s.Outcomes[a.Outcome]++
		spans = append(spans, a.End-a.Start)
	}
	if len(spans) != 0 {
		slices.Sort(spans)
		s.P95MS = float64(spans[(95*len(spans)+99)/100-1]) / float64(time.Millisecond)
		s.MaxMS = float64(spans[len(spans)-1]) / float64(time.Millisecond)
	}
	return s
}

func (f *tierFixture) checkPairRoutes(ctx context.Context) {
	f.t.Helper()
	a := f.shardRoute(ctx, []byte{0x10}).Target
	b := f.shardRoute(ctx, []byte{0xf0}).Target
	if a.ShardId == b.ShardId {
		f.t.Fatal("fixture does not span two shards")
	}
}

func (f *tierFixture) primaryStatus(ctx context.Context, ref *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
	route, err := f.txnRoute(ctx, ref)
	if err != nil {
		return nil, err
	}
	return f.atPrimary(ctx, ref, route, false)
}

func (f *tierFixture) txnRoute(ctx context.Context, ref *cluster.TxnRef) (*cluster.ShardRoute, error) {
	pos := physicalKeyFor(ref.Keyspace, ref.PrimaryKey)
	var last error
	for id := uint64(1); id <= 3 && ctx.Err() == nil; id++ {
		client := clusterv1connect.NewPlacementServiceClient(f.coord, f.storeOrigin(id))
		hop, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		reply, err := client.LookupShard(hop, connect.NewRequest(&cluster.LookupShardRequest{PhysicalKey: pos}))
		cancel()
		if err == nil && reply.Msg.GetRoute().GetTarget().GetShardId() != 0 {
			return reply.Msg.Route, nil
		}
		last = err
	}
	return nil, fmt.Errorf("primary placement for transaction %d: %w", ref.StartTs, errors.Join(last, ctx.Err()))
}

func (f *tierFixture) atPrimary(ctx context.Context, ref *cluster.TxnRef, route *cluster.ShardRoute, fence bool) (*cluster.PrimaryStatus, error) {
	var last error
	for _, replica := range route.Replicas {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		origin := f.storeOrigin(replica.GetStore().GetStoreId())
		hop, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		var status *cluster.PrimaryStatus
		var err error
		if fence {
			httpClient := f.coordinators[ref.CoordinatorId]
			if httpClient == nil {
				cancel()
				return nil, fmt.Errorf("no fixture coordinator credential for %q", ref.CoordinatorId)
			}
			client := clusterv1connect.NewTransactionServiceClient(httpClient, origin)
			resp, gotErr := client.FinishPrimary(hop, connect.NewRequest(&cluster.FinishPrimaryRequest{
				Target: route.Target, Transaction: ref, Decision: &cluster.FinishPrimaryRequest_Rollback{
					Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR},
				},
			}))
			err = gotErr
			if err == nil {
				status = resp.Msg.Status
			}
		} else {
			client := clusterv1connect.NewTransactionServiceClient(f.peer, origin)
			resp, gotErr := client.GetPrimaryStatus(hop, connect.NewRequest(&cluster.GetPrimaryStatusRequest{Target: route.Target, Transaction: ref}))
			err = gotErr
			if err == nil {
				status = resp.Msg.Status
			}
		}
		cancel()
		if status != nil {
			return status, nil
		}
		last = err
	}
	return nil, fmt.Errorf("no authoritative primary status for %d: %v", ref.StartTs, last)
}

func (f *tierFixture) settle(ctx context.Context, key []byte, reply string) (string, []byte, error) {
	dispatched := make(map[attemptKey]*cluster.TxnRef)
	for _, event := range f.wire.forKey(key) {
		if event.Forwarded && event.Outcome != "route_rejected" && event.Outcome != "no_connection" &&
			(event.Procedure == clusterv1connect.StoreKVServiceApplyProcedure ||
				event.Procedure == clusterv1connect.TransactionServicePrewriteProcedure+"/primary" ||
				event.Procedure == clusterv1connect.TransactionServiceFinishPrimaryProcedure+"/commit") {
			dispatched[event.identity()] = event.ref
		}
	}
	if len(dispatched) == 0 {
		return "no dispatch", nil, nil
	}
	var committed []byte
	for _, ref := range dispatched {
		wait, cancel := context.WithTimeout(ctx, 8*time.Second)
		var last error
		err := tierPoll(wait, func() (bool, error) {
			route, err := f.txnRoute(wait, ref)
			last = err
			if err != nil {
				return false, nil
			}
			// Ordering a rollback after the workload certifies no effect
			// or returns the immutable, already durable commit.
			status, err := f.atPrimary(wait, ref, route, true)
			last = err
			if err != nil {
				return false, nil
			}
			switch primaryOutcome(status) {
			case "committed":
				if committed != nil {
					return false, errors.New("more than one committed identity for a receipt")
				}
				if status.GetCommitted() != nil {
					committed = binary.BigEndian.AppendUint64(bytes.Clone(ref.ClusterIncarnation), status.GetCommitted().CommitTs)
				} else {
					committed = status.GetOnePhaseResult().GetApplied().Revision
				}
				return true, nil
			case "condition_failed", "rolled_back":
				return true, nil
			default:
				return false, nil
			}
		})
		cancel()
		if err != nil {
			return "", nil, fmt.Errorf("%s attempt %d did not settle: %w", reply, ref.StartTs, errors.Join(err, last))
		}
	}
	if committed != nil {
		return "committed", committed, nil
	}
	return "no-effect decision", nil, nil
}

func (f *tierFixture) verifyPairs(ctx context.Context, attempts []tierAttempt) (lost, partial, unresolved int) {
	for i := range attempts {
		a := &attempts[i]
		if a.write == nil {
			continue
		}
		expected := a.Revision
		if a.Outcome == "unknown" || a.Outcome == "unavailable" {
			settled, revision, err := f.settle(ctx, a.write.key, a.Outcome)
			if err != nil {
				f.t.Error(err)
				unresolved++
				continue
			}
			a.Settled, a.SettledRevision, expected = settled, revision, revision
		}
		for _, space := range []kvKeyspace{f.direct, f.gateway} {
			result, err := a.write.verify(ctx, space, expected)
			if err != nil {
				f.t.Errorf("receipt %x: %v", a.write.receipt, err)
				if errors.Is(err, errReceiptInvariant) {
					partial++
					if a.Outcome == "ACK" {
						lost++
					}
				} else {
					unresolved++
				}
			} else if (len(expected) != 0) != (result == "receipt confirmed") {
				f.t.Errorf("%s settled as %q, receipt readback %q", a.Operation, a.Settled, result)
				unresolved++
			}
		}
	}
	return lost, partial, unresolved
}

func TestTier2RollingRestart(t *testing.T) {
	tierRun(t, "gate5-rolling-restart", func(ctx context.Context, t *testing.T, dir string, evidence map[string]any) {
		f := newTierFixture(ctx, t, dir, true, false, false, false)
		f.checkPairRoutes(ctx)
		readKey := []byte{0x10, 'r'}
		put(t, ctx, f.direct, readKey, readKey)
		client := keyspace(t, newGatewayClient(t, f.roots, f.client, f.origins[1], f.origins[0]), sdk.DefaultKeyspace)

		epoch := time.Now()
		var workers sync.WaitGroup
		var mu sync.Mutex
		var attempts []tierAttempt
		stop := make(chan struct{})
		for paths, lane := range []struct {
			name  string
			space kvKeyspace
		}{{"Direct", f.direct}, {"Gateway-1", f.gateway}, {"Gateway-2", client}} {
			for operations, kind := range []string{"get", "1pc", "2pc"} {
				workers.Go(func() {
					tierSleep(ctx, time.Duration(3*paths+operations)*65*time.Millisecond)
					for seq := 0; ; seq++ {
						select {
						case <-stop:
							return
						default:
						}
						var write *receiptWrite
						var request *kv.ApplyRequest
						if kind != "get" {
							entry := f.pair(lane.name+"-"+kind, seq, kind == "2pc")
							write, request = &entry, entry.request()
						}
						attempt := tierAttemptOne(ctx, epoch, lane.space, lane.name, kind, readKey, write, request)
						mu.Lock()
						attempts = append(attempts, attempt)
						mu.Unlock()
						if !tierSleep(ctx, 550*time.Millisecond) {
							return
						}
					}
				})
			}
		}
		defer func() {
			if stop != nil {
				close(stop)
				workers.Wait()
			}
		}()
		type roll struct {
			Process string                `json:"process"`
			Start   int64                 `json:"start_ns"`
			Down    int64                 `json:"stopped_ns"`
			End     int64                 `json:"end_ns"`
			During  map[string]tierCounts `json:"during"`
		}
		var rolls []roll
		tierSleep(ctx, 2*time.Second)
		mu.Lock()
		warm := make(map[string]int)
		for _, a := range attempts {
			if a.Outcome == "ACK" {
				warm[a.Path+"/"+a.Operation]++
			}
		}
		mu.Unlock()
		evidence["warm_acks"] = warm
		if len(warm) != 9 {
			t.Errorf("normal load must complete all protocols on all paths before rolling: %v", warm)
		}

		initialProto := f.clusterProtocol(ctx)
		if initialProto.GetActiveProtocolVersion() != 1 || len(initialProto.GetStores()) != 3 {
			t.Fatalf("unexpected initial cluster protocol state: %+v", initialProto)
		}
		for _, st := range initialProto.GetStores() {
			cap := st.GetCapabilities()
			if !st.GetReachable() || cap.GetMinProtocolVersion() != 1 || cap.GetMaxProtocolVersion() < 2 ||
				cap.GetMinStorageFormat() != 12 || cap.GetMaxStorageFormat() != 12 {
				t.Fatalf("unexpected Store capability status before rolling restart: %+v", st)
			}
		}
		if _, unsupportedErr := f.upgradeClusterProtocol(ctx, initialProto.GetClusterIncarnation(), 99); connect.CodeOf(unsupportedErr) != connect.CodeFailedPrecondition {
			t.Fatalf("UpgradeClusterProtocol(99) = %v, want CodeFailedPrecondition", unsupportedErr)
		}

		var upgradedProto *cluster.UpgradeClusterProtocolResponse
		var downgradeCode string
		for _, p := range []*tierProcess{f.stores[1], f.stores[2], f.stores[3], f.gateways[0], f.gateways[1]} {
			window := roll{Process: p.name, Start: time.Since(epoch).Nanoseconds()}
			if err := p.stop(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			window.Down = time.Since(epoch).Nanoseconds()
			tierSleep(ctx, 1800*time.Millisecond)
			if err := p.start(ctx); err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(p.name, "gateway-") {
				origin := f.origins[0]
				if p == f.gateways[1] {
					origin = f.origins[1]
				}
				waitGet(t, ctx, f.keyspace(origin), readKey)
			} else {
				f.waitStoreReady(ctx, p)
			}
			tierSleep(ctx, 600*time.Millisecond)
			window.End = time.Since(epoch).Nanoseconds()
			rolls = append(rolls, window)
			if p == f.stores[3] {
				var err error
				upgradedProto, err = f.upgradeClusterProtocol(ctx, initialProto.GetClusterIncarnation(), 2)
				if err != nil || upgradedProto.GetActiveProtocolVersion() != 2 {
					t.Fatalf("UpgradeClusterProtocol(2) after Store rolling restarts: %+v, %v", upgradedProto, err)
				}
				_, downErr := f.upgradeClusterProtocol(ctx, initialProto.GetClusterIncarnation(), 1)
				downgradeCode = connect.CodeOf(downErr).String()
				if connect.CodeOf(downErr) != connect.CodeFailedPrecondition {
					t.Fatalf("expected FailedPrecondition for protocol downgrade, got %v", downErr)
				}
			}
		}
		close(stop)
		workers.Wait()
		stop = nil
		finalProto := f.clusterProtocol(ctx)
		if finalProto.GetActiveProtocolVersion() != 2 || len(finalProto.GetStores()) != 3 {
			t.Fatalf("unexpected final cluster protocol state: %+v", finalProto)
		}
		for _, st := range finalProto.GetStores() {
			if !st.GetReachable() || st.GetCapabilities().GetMaxProtocolVersion() < 2 {
				t.Fatalf("Store not reachable on active_protocol_version=2 after rolling restart: %+v", st)
			}
		}
		evidence["protocol_gate"] = map[string]any{
			"initial_active_version": initialProto.GetActiveProtocolVersion(),
			"upgraded_version":       upgradedProto.GetActiveProtocolVersion(),
			"final_active_version":   finalProto.GetActiveProtocolVersion(),
			"downgrade_reject_code":  downgradeCode,
			"stores":                 len(finalProto.GetStores()),
		}
		evidence["attempts"] = attempts
		evidence["rolls"] = rolls
		evidence["counts"] = tierCountsFor(len(attempts), attempts)
		for at := range rolls {
			window := &rolls[at]
			window.During = make(map[string]tierCounts)
			for _, a := range attempts {
				if a.Start >= window.Down && a.End <= window.End {
					path := a.Path
					if path != "Direct" {
						path = "Gateway"
					}
					key := path + "/" + a.Operation
					s := window.During[key]
					if s.Outcomes == nil {
						s.Outcomes = make(map[string]int)
					}
					s.Offered++
					s.Attempted++
					s.Outcomes[a.Outcome]++
					window.During[key] = s
				}
			}
			for _, path := range []string{"Direct", "Gateway"} {
				for _, operation := range []string{"get", "1pc", "2pc"} {
					key := path + "/" + operation
					if window.During[key].Outcomes["ACK"] == 0 {
						t.Errorf("%s made no %s progress during %s restart", path, operation, window.Process)
					}
				}
			}
		}
		s := tierCountsFor(len(attempts), attempts)
		if s.MaxMS > (tierDeadline+250*time.Millisecond).Seconds()*1000 || s.Outcomes["unexpected"] != 0 {
			t.Errorf("unbounded or unexpected restart result: %+v", s)
		}
		requireContinuousAcks(t, attempts, rolls[len(rolls)-1].End)
		lost, partial, unresolved := f.verifyPairs(ctx, attempts)
		evidence["lost_ack_reads"], evidence["partial_pair_reads"], evidence["unresolved"] = lost, partial, unresolved
	})
}

func requireContinuousAcks(t *testing.T, attempts []tierAttempt, end int64) {
	t.Helper()
	for _, path := range []string{"Direct", "Gateway"} {
		for _, kind := range []string{"get", "1pc", "2pc"} {
			var ends []int64
			for _, a := range attempts {
				if a.Outcome == "ACK" && a.Operation == kind && (a.Path == "Direct") == (path == "Direct") {
					ends = append(ends, a.End)
				}
			}
			slices.Sort(ends)
			maxGap, previous := int64(0), int64(0)
			for _, next := range append(ends, end) {
				maxGap = max(maxGap, next-previous)
				previous = next
			}
			if time.Duration(maxGap) > 3*time.Second {
				t.Errorf("%s/%s made no successful progress for %v", path, kind, time.Duration(maxGap))
			}
		}
	}
}

type tierWriteSkewRound struct {
	Round      uint16         `json:"round"`
	KeyA       []byte         `json:"key_a"`
	KeyB       []byte         `json:"key_b"`
	Init       tierAttempt    `json:"init"`
	Contenders [2]tierAttempt `json:"contenders"`
}

func (f *tierFixture) writeSkewRound(ctx context.Context, epoch time.Time, seq uint16) (tierWriteSkewRound, bool) {
	// KeyA starts at 0x18 (inside [0x00, 0x30), the left merge target in Gate 1).
	// KeyB starts at 0xe8 (inside [0xc0, +inf), which Gate 1 splits and relocates across Stores).
	r := tierWriteSkewRound{
		Round: seq,
		KeyA:  []byte{0x18, 'w', byte(seq >> 8), byte(seq), 'a'},
		KeyB:  []byte{0xe8, 'w', byte(seq >> 8), byte(seq), 'b'},
	}
	receipt := []byte{0x18, 'w', byte(seq >> 8), byte(seq), 'i'}
	initWrite := receiptWrite{key: receipt, receipt: receipt, value: []byte("on")}
	initReq := &kv.ApplyRequest{
		Checks: []*kv.Check{
			sdk.CheckAbsent(r.KeyA),
			sdk.CheckAbsent(r.KeyB),
			sdk.CheckAbsent(receipt),
		},
		Mutations: []*kv.Mutation{
			tierMutation(r.KeyA, []byte("on")),
			tierMutation(r.KeyB, []byte("on")),
			tierMutation(receipt, []byte("on")),
		},
	}
	r.Init = tierAttemptOne(ctx, epoch, f.direct, "Direct", "2pc", nil, &initWrite, initReq)
	if r.Init.Outcome != "ACK" {
		return r, false
	}

	spaces := [2]struct {
		name    string
		space   kvKeyspace
		key     []byte
		receipt []byte
		val     []byte
	}{
		{"Direct", f.direct, r.KeyA, []byte{0x18, 'w', byte(seq >> 8), byte(seq), '0'}, []byte("off-A")},
		{"Gateway", f.gateway, r.KeyB, []byte{0xe8, 'w', byte(seq >> 8), byte(seq), '1'}, []byte("off-B")},
	}
	if seq%2 != 0 {
		spaces[0].name, spaces[0].space, spaces[1].name, spaces[1].space =
			spaces[1].name, spaces[1].space, spaces[0].name, spaces[0].space
	}

	var prepped [2]*kv.ApplyRequest
	var entries [2]receiptWrite
	var prepWG sync.WaitGroup
	for i := range 2 {
		prepWG.Go(func() {
			hop, cancel := context.WithTimeout(ctx, tierDeadline)
			defer cancel()
			gotA, errA := spaces[i].space.Get(hop, &kv.GetRequest{Key: r.KeyA})
			gotB, errB := spaces[i].space.Get(hop, &kv.GetRequest{Key: r.KeyB})
			if errA != nil || errB != nil ||
				!bytes.Equal(gotA.GetRecord().GetValue(), []byte("on")) ||
				!bytes.Equal(gotB.GetRecord().GetValue(), []byte("on")) {
				return
			}
			rs := sdk.NewReadSet()
			if err := errors.Join(rs.ObserveGet(r.KeyA, gotA), rs.ObserveGet(r.KeyB, gotB)); err != nil {
				return
			}
			req := rs.ApplyRequest(tierMutation(spaces[i].key, spaces[i].val), tierMutation(spaces[i].receipt, spaces[i].val))
			req.Checks = append(req.Checks, sdk.CheckAbsent(spaces[i].receipt))
			entries[i] = receiptWrite{key: spaces[i].receipt, receipt: spaces[i].receipt, value: spaces[i].val}
			prepped[i] = req
		})
	}
	prepWG.Wait()
	if prepped[0] == nil || prepped[1] == nil {
		return r, false
	}

	fire := make(chan struct{})
	var runWG sync.WaitGroup
	for i := range 2 {
		runWG.Go(func() {
			<-fire
			r.Contenders[i] = tierAttemptOne(ctx, epoch, spaces[i].space, spaces[i].name, "2pc", nil, &entries[i], prepped[i])
		})
	}
	close(fire)
	runWG.Wait()
	return r, true
}

func (f *tierFixture) verifyWriteSkewRounds(ctx context.Context, rounds []tierWriteSkewRound, evidence map[string]any) {
	f.t.Helper()
	var initialized, singleWinner, conflicts, violations int
	for i := range rounds {
		r := &rounds[i]
		if r.Init.Outcome == "unexpected" {
			f.t.Errorf("unexpected ReadSet init outcome in round %d: %+v", r.Round, r.Init)
		}
		if r.Init.Outcome != "ACK" {
			continue
		}
		initialized++
		for side := range 2 {
			c := &r.Contenders[side]
			if c.Operation == "" {
				continue
			}
			if c.Outcome == "unexpected" {
				f.t.Errorf("unexpected ReadSet contender outcome in round %d side %d: %+v", r.Round, side, *c)
			}
			if c.Outcome == "conflict" {
				conflicts++
			}
			if c.Outcome == "unknown" || c.Outcome == "unavailable" {
				if settled, rev, err := f.settle(ctx, c.write.key, c.Outcome); err != nil {
					f.t.Errorf("settle ReadSet contender round %d side %d: %v", r.Round, side, err)
				} else {
					c.Settled, c.SettledRevision = settled, rev
				}
			}
		}
		directA, errDA := f.direct.Get(ctx, &kv.GetRequest{Key: r.KeyA})
		directB, errDB := f.direct.Get(ctx, &kv.GetRequest{Key: r.KeyB})
		gwA, errGA := f.gateway.Get(ctx, &kv.GetRequest{Key: r.KeyA})
		gwB, errGB := f.gateway.Get(ctx, &kv.GetRequest{Key: r.KeyB})
		if err := errors.Join(errDA, errDB, errGA, errGB); err != nil {
			f.t.Errorf("read back ReadSet round %d: %v", r.Round, err)
			continue
		}
		valA := string(directA.GetRecord().GetValue())
		valB := string(directB.GetRecord().GetValue())
		if valA != string(gwA.GetRecord().GetValue()) || valB != string(gwB.GetRecord().GetValue()) ||
			!bytes.Equal(directA.GetRecord().GetRevision(), gwA.GetRecord().GetRevision()) ||
			!bytes.Equal(directB.GetRecord().GetRevision(), gwB.GetRecord().GetRevision()) {
			f.t.Errorf("Direct/Gateway divergence on ReadSet round %d: direct=(%q,%q) gateway=(%q,%q)",
				r.Round, valA, valB, gwA.GetRecord().GetValue(), gwB.GetRecord().GetValue())
			violations++
			continue
		}
		if valA != "on" && valB != "on" {
			f.t.Errorf("Write Skew violation on round %d: keyA=%q keyB=%q", r.Round, valA, valB)
			violations++
			continue
		}
		if (valA == "off-A") != (valB == "off-B") {
			singleWinner++
		}
	}
	evidence["read_set_write_skew"] = map[string]int{
		"rounds_attempted":      len(rounds),
		"rounds_initialized":    initialized,
		"single_winner_commits": singleWinner,
		"read_set_conflicts":    conflicts,
		"write_skew_violations": violations,
	}
	if violations != 0 || initialized == 0 || singleWinner == 0 || conflicts == 0 {
		f.t.Errorf("ReadSet Write-Skew qualification incomplete: initialized=%d single_winner=%d conflicts=%d violations=%d",
			initialized, singleWinner, conflicts, violations)
	}
}

func (f *tierFixture) merge(ctx context.Context, left, right *cluster.ShardRoute) *cluster.ShardRoute {
	f.t.Helper()
	f.change(ctx, left, &cluster.SubmitTopologyChangeRequest{
		Change: &cluster.SubmitTopologyChangeRequest_MergeShard{
			MergeShard: &cluster.MergeShard{
				LeftTarget:  left.Target,
				RightTarget: right.Target,
			},
		},
	})
	probe := left.Range.Start
	if len(probe) == 0 {
		probe = []byte{0x01}
	} else if idx := bytes.IndexByte(probe, 0); idx >= 0 && idx+1 < len(probe) {
		probe = bytes.Clone(probe[idx+1:])
	}
	_, merged := f.lookupPlacement(ctx, probe, false)
	if merged.Target.ShardId != left.Target.ShardId ||
		merged.Target.RangeEpoch <= max(left.Target.RangeEpoch, right.Target.RangeEpoch) ||
		!bytes.Equal(merged.Range.End, right.Range.End) {
		f.t.Fatalf("MergeShard did not publish merged left shard route: got %s", shardDescription(merged))
	}
	return merged
}

func (f *tierFixture) clusterProtocol(ctx context.Context) *cluster.GetClusterProtocolResponse {
	f.t.Helper()
	client := f.operatorHTTP()
	defer client.CloseIdleConnections()
	wait, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var got *cluster.GetClusterProtocolResponse
	var last error
	if err := tierPoll(wait, func() (bool, error) {
		for id := uint64(1); id <= 3; id++ {
			admin := clusterv1connect.NewTopologyAdminServiceClient(client, f.storeOrigin(id))
			hop, done := context.WithTimeout(wait, time.Second)
			resp, err := admin.GetClusterProtocol(hop, connect.NewRequest(new(cluster.GetClusterProtocolRequest)))
			done()
			if err == nil && len(resp.Msg.GetClusterIncarnation()) > 0 {
				got = resp.Msg
				return true, nil
			}
			last = err
		}
		return false, nil
	}); err != nil {
		f.t.Fatalf("GetClusterProtocol failed: %v (last=%v)", err, last)
	}
	return got
}

func (f *tierFixture) upgradeClusterProtocol(ctx context.Context, incarnation []byte, target uint32) (*cluster.UpgradeClusterProtocolResponse, error) {
	f.t.Helper()
	client := f.operatorHTTP()
	defer client.CloseIdleConnections()
	wait, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var resp *cluster.UpgradeClusterProtocolResponse
	var terminalErr error
	err := tierPoll(wait, func() (bool, error) {
		for id := uint64(1); id <= 3; id++ {
			admin := clusterv1connect.NewTopologyAdminServiceClient(client, f.storeOrigin(id))
			hop, done := context.WithTimeout(wait, time.Second)
			got, callErr := admin.UpgradeClusterProtocol(hop, connect.NewRequest(&cluster.UpgradeClusterProtocolRequest{
				ClusterIncarnation:    incarnation,
				TargetProtocolVersion: target,
			}))
			done()
			if callErr == nil {
				resp = got.Msg
				terminalErr = nil
				return true, nil
			}
			if code := connect.CodeOf(callErr); code != connect.CodeUnavailable && code != connect.CodeDeadlineExceeded {
				terminalErr = callErr
				return true, nil
			}
			terminalErr = callErr
		}
		return false, nil
	})
	if err != nil && terminalErr == nil {
		terminalErr = err
	}
	return resp, terminalErr
}
